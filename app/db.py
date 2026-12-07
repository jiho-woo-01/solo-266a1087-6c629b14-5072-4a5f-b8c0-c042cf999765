"""SQLite persistence for reports, clearances and service metadata."""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterator, Sequence

from .domain import ReportRecord, ReviewBasisRecord


def to_iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def from_iso(value: str) -> datetime:
    return datetime.fromisoformat(value)


@dataclass(frozen=True)
class ClearanceData:
    release_id: str
    credential: str
    issued_at: str
    window_start: int
    window_end: int
    window_minutes: int
    total_requests: int
    total_errors: int
    error_ratio: str
    max_error_ratio: str
    gateway_ids: tuple[str, ...]
    revisions: dict[str, dict[str, int]]


_SCHEMA = """
CREATE TABLE IF NOT EXISTS reports (
    gateway_id    TEXT    NOT NULL,
    minute_start  INTEGER NOT NULL,
    revision      INTEGER NOT NULL CHECK (revision >= 1),
    request_count INTEGER NOT NULL CHECK (request_count >= 0),
    error_count   INTEGER NOT NULL
                  CHECK (error_count >= 0 AND error_count <= request_count),
    received_at   TEXT    NOT NULL,
    PRIMARY KEY (gateway_id, minute_start)
);
CREATE INDEX IF NOT EXISTS idx_reports_minute_start ON reports (minute_start);

CREATE TABLE IF NOT EXISTS clearances (
    release_id       TEXT    PRIMARY KEY,
    credential       TEXT    NOT NULL UNIQUE,
    issued_at        TEXT    NOT NULL,
    window_start     INTEGER NOT NULL,
    window_end       INTEGER NOT NULL,
    window_minutes   INTEGER NOT NULL,
    total_requests   INTEGER NOT NULL,
    total_errors     INTEGER NOT NULL,
    error_ratio      TEXT    NOT NULL,
    max_error_ratio  TEXT    NOT NULL,
    gateway_ids      TEXT    NOT NULL,
    revisions        TEXT    NOT NULL
);

-- Per-credential re-review basis: one row per (credential, gateway, minute)
-- covered by the issuance window. Base columns are the grant-time snapshot;
-- rev columns track the newest accepted in-retention correction. Written in
-- the same transaction as the clearance (grant) and as each report correction
-- (ingest), so correction and review basis commit together.
CREATE TABLE IF NOT EXISTS review_basis (
    release_id     TEXT    NOT NULL,
    gateway_id     TEXT    NOT NULL,
    minute_start   INTEGER NOT NULL,
    base_revision  INTEGER NOT NULL CHECK (base_revision >= 1),
    base_requests  INTEGER NOT NULL CHECK (base_requests >= 0),
    base_errors    INTEGER NOT NULL
                   CHECK (base_errors >= 0 AND base_errors <= base_requests),
    rev_revision   INTEGER NOT NULL CHECK (rev_revision >= 1),
    rev_requests   INTEGER NOT NULL CHECK (rev_requests >= 0),
    rev_errors     INTEGER NOT NULL
                   CHECK (rev_errors >= 0 AND rev_errors <= rev_requests),
    updated_at     TEXT    NOT NULL,
    PRIMARY KEY (release_id, gateway_id, minute_start),
    FOREIGN KEY (release_id) REFERENCES clearances(release_id)
);
CREATE INDEX IF NOT EXISTS idx_review_basis_slot
    ON review_basis (gateway_id, minute_start);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class Database:
    """Thin SQLite wrapper.

    A connection is opened per operation so synchronous endpoints can run in
    FastAPI's thread pool. Writes use ``BEGIN IMMEDIATE`` so transactions are
    serialised across threads *and* across processes sharing the database file,
    which is what gives "first clearance wins" its atomicity.
    """

    def __init__(self, path: str, busy_timeout_ms: int = 5000) -> None:
        self.path = path
        self.busy_timeout_ms = busy_timeout_ms

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.path,
            timeout=self.busy_timeout_ms / 1000.0,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        connection.execute(f"PRAGMA busy_timeout = {int(self.busy_timeout_ms)}")
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA synchronous = NORMAL")
        return connection

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            yield connection
        finally:
            connection.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Exclusive write transaction, rolled back on any exception."""

        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            else:
                connection.execute("COMMIT")

    def initialize(self) -> None:
        if self.path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        with self._connection() as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.executescript(_SCHEMA)

    # -- metadata ---------------------------------------------------------
    def ensure_signing_key(self) -> str:
        """Return the persistent credential-signing key, creating it once.

        Persisting it keeps issued credentials verifiable across restarts.
        """

        with self.transaction() as connection:
            row = connection.execute(
                "SELECT value FROM meta WHERE key = 'credential_signing_key'"
            ).fetchone()
            if row is not None:
                return row["value"]
            key = os.urandom(32).hex()
            connection.execute(
                "INSERT INTO meta (key, value) VALUES ('credential_signing_key', ?)",
                (key,),
            )
            return key

    # -- reports ----------------------------------------------------------
    def record_report(
        self,
        *,
        gateway_id: str,
        minute_start: int,
        revision: int,
        request_count: int,
        error_count: int,
        received_at: datetime,
        connection: sqlite3.Connection | None = None,
    ) -> tuple[bool, int]:
        """Book a report if ``revision`` is strictly newer than what is stored.

        Returns ``(accepted, stored_revision)``. Equal/older revisions are
        ignored, keeping retries idempotent.
        """

        if connection is None:
            with self.transaction() as conn:
                return self.record_report(
                    gateway_id=gateway_id,
                    minute_start=minute_start,
                    revision=revision,
                    request_count=request_count,
                    error_count=error_count,
                    received_at=received_at,
                    connection=conn,
                )

        row = connection.execute(
            "SELECT revision FROM reports WHERE gateway_id = ? AND minute_start = ?",
            (gateway_id, minute_start),
        ).fetchone()
        if row is None:
            connection.execute(
                "INSERT INTO reports "
                "(gateway_id, minute_start, revision, request_count, error_count, received_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    gateway_id,
                    minute_start,
                    revision,
                    request_count,
                    error_count,
                    to_iso(received_at),
                ),
            )
            return True, revision
        if revision > row["revision"]:
            connection.execute(
                "UPDATE reports SET revision = ?, request_count = ?, error_count = ?, "
                "received_at = ? WHERE gateway_id = ? AND minute_start = ?",
                (
                    revision,
                    request_count,
                    error_count,
                    to_iso(received_at),
                    gateway_id,
                    minute_start,
                ),
            )
            return True, revision
        return False, row["revision"]

    def fetch_reports(
        self,
        minutes: Sequence[int],
        gateway_ids: Sequence[str],
        connection: sqlite3.Connection | None = None,
    ) -> list[ReportRecord]:
        if not minutes or not gateway_ids:
            return []
        minute_placeholders = ",".join("?" for _ in minutes)
        gateway_placeholders = ",".join("?" for _ in gateway_ids)
        sql = (
            "SELECT gateway_id, minute_start, revision, request_count, error_count, received_at "
            f"FROM reports WHERE minute_start IN ({minute_placeholders}) "
            f"AND gateway_id IN ({gateway_placeholders})"
        )
        params = [*minutes, *gateway_ids]
        if connection is None:
            with self._connection() as conn:
                rows = conn.execute(sql, params).fetchall()
        else:
            rows = connection.execute(sql, params).fetchall()
        return [
            ReportRecord(
                gateway_id=row["gateway_id"],
                minute_start=row["minute_start"],
                revision=row["revision"],
                request_count=row["request_count"],
                error_count=row["error_count"],
                received_at=from_iso(row["received_at"]),
            )
            for row in rows
        ]

    def prune_reports(
        self, older_than_minute_start: int, connection: sqlite3.Connection | None = None
    ) -> int:
        if connection is None:
            with self._connection() as connection:
                cursor = connection.execute(
                    "DELETE FROM reports WHERE minute_start < ?", (older_than_minute_start,)
                )
                return cursor.rowcount
        cursor = connection.execute(
            "DELETE FROM reports WHERE minute_start < ?", (older_than_minute_start,)
        )
        return cursor.rowcount

    # -- review basis ------------------------------------------------------
    def insert_review_basis(
        self, rows: Sequence[ReviewBasisRecord], connection: sqlite3.Connection
    ) -> None:
        connection.executemany(
            "INSERT INTO review_basis "
            "(release_id, gateway_id, minute_start, base_revision, base_requests, "
            "base_errors, rev_revision, rev_requests, rev_errors, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    row.release_id,
                    row.gateway_id,
                    row.minute_start,
                    row.base_revision,
                    row.base_requests,
                    row.base_errors,
                    row.rev_revision,
                    row.rev_requests,
                    row.rev_errors,
                    row.updated_at,
                )
                for row in rows
            ],
        )

    def adopt_review_basis(
        self,
        *,
        gateway_id: str,
        minute_start: int,
        revision: int,
        request_count: int,
        error_count: int,
        updated_at: str,
        connection: sqlite3.Connection,
    ) -> int:
        """Adopt a newly accepted correction into every credential covering the slot.

        Only rows whose adopted revision is still older than ``revision`` are
        touched, so a stale/duplicate write can never move a basis backwards.
        Returns the number of credential/slot rows updated (one report minute
        can belong to many credentials).
        """

        cursor = connection.execute(
            "UPDATE review_basis SET rev_revision = ?, rev_requests = ?, "
            "rev_errors = ?, updated_at = ? "
            "WHERE gateway_id = ? AND minute_start = ? AND rev_revision < ?",
            (
                revision,
                request_count,
                error_count,
                updated_at,
                gateway_id,
                minute_start,
                revision,
            ),
        )
        return cursor.rowcount

    @staticmethod
    def _row_to_review_basis(row: sqlite3.Row) -> ReviewBasisRecord:
        return ReviewBasisRecord(
            release_id=row["release_id"],
            gateway_id=row["gateway_id"],
            minute_start=row["minute_start"],
            base_revision=row["base_revision"],
            base_requests=row["base_requests"],
            base_errors=row["base_errors"],
            rev_revision=row["rev_revision"],
            rev_requests=row["rev_requests"],
            rev_errors=row["rev_errors"],
            updated_at=row["updated_at"],
        )

    def fetch_review_basis(
        self, release_id: str | None = None, connection: sqlite3.Connection | None = None
    ) -> list[ReviewBasisRecord]:
        sql = (
            "SELECT release_id, gateway_id, minute_start, base_revision, base_requests, "
            "base_errors, rev_revision, rev_requests, rev_errors, updated_at "
            "FROM review_basis"
        )
        params: list = []
        if release_id is not None:
            sql += " WHERE release_id = ?"
            params.append(release_id)
        sql += " ORDER BY release_id, minute_start, gateway_id"
        if connection is None:
            with self._connection() as conn:
                rows = conn.execute(sql, params).fetchall()
        else:
            rows = connection.execute(sql, params).fetchall()
        return [self._row_to_review_basis(row) for row in rows]

    def fetch_review_snapshot(self) -> tuple[list[dict], list[ReviewBasisRecord]]:
        """Read all clearances and basis rows in one consistent snapshot.

        A single deferred transaction gives the review list an all-or-nothing
        view of any correction that commits atomically across every credential
        sharing a report minute: the list can never mix pre- and
        post-correction basis rows for the same report.
        """

        with self._connection() as connection:
            connection.execute("BEGIN")
            clearance_rows = connection.execute(
                "SELECT * FROM clearances ORDER BY issued_at ASC, release_id ASC"
            ).fetchall()
            basis_rows = connection.execute(
                "SELECT release_id, gateway_id, minute_start, base_revision, base_requests, "
                "base_errors, rev_revision, rev_requests, rev_errors, updated_at "
                "FROM review_basis ORDER BY release_id, minute_start, gateway_id"
            ).fetchall()
            connection.execute("COMMIT")
            clearances = [self._row_to_clearance(row) for row in clearance_rows]
            basis = [self._row_to_review_basis(row) for row in basis_rows]
        return clearances, basis

    # -- clearances -------------------------------------------------------
    @staticmethod
    def _row_to_clearance(row: sqlite3.Row) -> dict:
        return {
            "release_id": row["release_id"],
            "credential": row["credential"],
            "issued_at": row["issued_at"],
            "window_start": row["window_start"],
            "window_end": row["window_end"],
            "window_minutes": row["window_minutes"],
            "total_requests": row["total_requests"],
            "total_errors": row["total_errors"],
            "error_ratio": row["error_ratio"],
            "max_error_ratio": row["max_error_ratio"],
            "gateway_ids": json.loads(row["gateway_ids"]),
            "revisions": json.loads(row["revisions"]),
        }

    @staticmethod
    def clearance_from_data(data: ClearanceData) -> dict:
        return {
            "release_id": data.release_id,
            "credential": data.credential,
            "issued_at": data.issued_at,
            "window_start": data.window_start,
            "window_end": data.window_end,
            "window_minutes": data.window_minutes,
            "total_requests": data.total_requests,
            "total_errors": data.total_errors,
            "error_ratio": data.error_ratio,
            "max_error_ratio": data.max_error_ratio,
            "gateway_ids": list(data.gateway_ids),
            "revisions": data.revisions,
        }

    def get_clearance(
        self, release_id: str, connection: sqlite3.Connection | None = None
    ) -> dict | None:
        if connection is None:
            with self._connection() as conn:
                return self.get_clearance(release_id, conn)
        row = connection.execute(
            "SELECT * FROM clearances WHERE release_id = ?", (release_id,)
        ).fetchone()
        return self._row_to_clearance(row) if row is not None else None

    def insert_clearance(self, data: ClearanceData, connection: sqlite3.Connection) -> None:
        connection.execute(
            "INSERT INTO clearances "
            "(release_id, credential, issued_at, window_start, window_end, "
            "window_minutes, total_requests, total_errors, error_ratio, "
            "max_error_ratio, gateway_ids, revisions) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                data.release_id,
                data.credential,
                data.issued_at,
                data.window_start,
                data.window_end,
                data.window_minutes,
                data.total_requests,
                data.total_errors,
                data.error_ratio,
                data.max_error_ratio,
                json.dumps(list(data.gateway_ids)),
                json.dumps(data.revisions, sort_keys=True),
            ),
        )

    def health(self) -> bool:
        try:
            with self._connection() as connection:
                connection.execute("SELECT 1").fetchone()
            return True
        except sqlite3.Error:
            return False
