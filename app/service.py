"""Clearance service: fixed window, bounded waiting, atomic grant, credentials."""

from __future__ import annotations

import hashlib
import hmac
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Callable, Sequence

from .config import Settings
from .db import ClearanceData, Database, to_iso
from .domain import (
    Evaluation,
    ReportRecord,
    ReviewBasisRecord,
    evaluate,
    iso_minute,
    last_complete_minutes,
    minute_start,
    utc_now,
)
from .review import (
    LegacyReview,
    ReviewItem,
    ReviewReport,
    build_legacy_review,
    build_review_item,
)


class UnknownGateway(ValueError):
    pass


class InvalidReport(ValueError):
    pass


@dataclass(frozen=True)
class ClearanceOutcome:
    release_id: str
    granted: bool
    clearance: dict | None
    evaluation: Evaluation
    outcome: str  # "granted" | "existing" | "denied" | "deferred" | "timeout"
    http_status: int
    detail: str
    max_error_ratio: Decimal


class ClearanceService:
    def __init__(
        self,
        settings: Settings,
        database: Database,
        *,
        clock: Callable[[], datetime] = utc_now,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.settings = settings
        self.db = database
        self.clock = clock
        self.monotonic = monotonic
        self.sleep = sleep
        self._signing_key = self.db.ensure_signing_key()

    # -- reports ---------------------------------------------------------
    def _now_iso(self) -> str:
        return self.clock().astimezone(timezone.utc).isoformat(timespec="microseconds")

    def _retention_cutoff(self) -> int:
        """Epoch seconds before which reports are older than retention."""

        return int(
            (self.clock() - timedelta(hours=self.settings.report_retention_hours)).timestamp()
        )

    def ingest(
        self,
        *,
        gateway_id: str,
        minute: datetime,
        revision: int,
        requests: int,
        errors: int,
        received_at: datetime | None = None,
    ) -> tuple[bool, int]:
        if gateway_id not in self.settings.gateway_ids:
            raise UnknownGateway(
                f"unknown gateway {gateway_id!r}; expected one of "
                f"{list(self.settings.gateway_ids)}"
            )
        if errors > requests:
            raise InvalidReport("errors (5xx count) cannot exceed requests")
        if minute.tzinfo is None:
            minute = minute.replace(tzinfo=timezone.utc)
        minute = minute.astimezone(timezone.utc)
        if minute.second or minute.microsecond:
            raise InvalidReport(
                "minute must be an exact UTC minute boundary (seconds must be 00)"
            )
        if minute.timestamp() > self.clock().timestamp():
            raise InvalidReport("minute must not be in the future")

        minute_epoch = int(minute.timestamp())
        received = received_at or self.clock()
        received_iso = to_iso(received)
        # A correction for a minute that has already aged past retention is an
        # "expired supplement": it is booked into reports (and immediately
        # pruned below) but must never move any credential's review basis.
        cutoff = self._retention_cutoff()
        within_retention = minute_epoch >= cutoff

        # Report upsert, retention cleanup and review-basis adoption commit as
        # one unit: a failure in any write rolls the correction back completely.
        with self.db.transaction() as connection:
            accepted, stored_revision = self.db.record_report(
                gateway_id=gateway_id,
                minute_start=minute_epoch,
                revision=revision,
                request_count=requests,
                error_count=errors,
                received_at=received,
                connection=connection,
            )
            if accepted:
                self.db.prune_reports(cutoff, connection=connection)
                if within_retention:
                    self.db.adopt_review_basis(
                        gateway_id=gateway_id,
                        minute_start=minute_epoch,
                        revision=revision,
                        request_count=requests,
                        error_count=errors,
                        updated_at=received_iso,
                        connection=connection,
                    )
        return accepted, stored_revision

    def prune_reports(
        self, *, before_minute: datetime | None = None
    ) -> tuple[int, str | None, str]:
        """Ops maintenance: prune reports, either by explicit minute or retention.

        Returns ``(deleted_count, cutoff_minute_iso, mode)``. The explicit
        ``before_minute`` deletes every report minute strictly older than that
        UTC boundary; with no argument the configured retention horizon is used.
        """

        if before_minute is not None:
            if before_minute.tzinfo is None:
                before_minute = before_minute.replace(tzinfo=timezone.utc)
            boundary = minute_start(before_minute.astimezone(timezone.utc))
            cutoff = boundary
            mode = "explicit"
            cutoff_label = iso_minute(cutoff)
        else:
            cutoff = self._retention_cutoff()
            mode = "retention"
            cutoff_label = None
        deleted = self.db.prune_reports(cutoff)
        return deleted, cutoff_label, mode

    # -- evaluation ------------------------------------------------------
    def evaluate_minutes(self, minutes: Sequence[int], connection=None) -> Evaluation:
        rows: list[ReportRecord] = self.db.fetch_reports(
            minutes, self.settings.gateway_ids, connection=connection
        )
        return evaluate(
            minutes=minutes,
            max_error_ratio=self.settings.max_error_ratio,
            gateway_ids=self.settings.gateway_ids,
            rows=rows,
        )

    def _sign(self, release_id: str, issued_at: str) -> str:
        payload = f"{release_id}|{issued_at}".encode()
        digest = hmac.new(self._signing_key.encode(), payload, hashlib.sha256).hexdigest()
        return f"rc1_{digest}"

    def _existing(self, release_id: str) -> ClearanceOutcome | None:
        """Return the stored decision for a release, if any."""

        stored = self.db.get_clearance(release_id)
        if stored is None:
            return None
        minutes = list(range(stored["window_start"], stored["window_end"] + 1, 60))
        return ClearanceOutcome(
            release_id=release_id,
            granted=True,
            clearance=stored,
            evaluation=self.evaluate_minutes(minutes),
            outcome="existing",
            http_status=200,
            detail=(
                "clearance already issued for this release; "
                "returning the original credential and revisions"
            ),
            max_error_ratio=self.settings.max_error_ratio,
        )

    def _not_granted(
        self,
        release_id: str,
        minutes: Sequence[int],
        evaluation: Evaluation,
        *,
        outcome: str,
        detail: str,
    ) -> ClearanceOutcome:
        """Build a refusal, but prefer an already-issued clearance if one appeared."""

        raced = self._existing(release_id)
        if raced is not None:
            return raced
        return ClearanceOutcome(
            release_id=release_id,
            granted=False,
            clearance=None,
            evaluation=evaluation,
            outcome=outcome,
            http_status=409,
            detail=detail,
            max_error_ratio=self.settings.max_error_ratio,
        )

    # -- clearance -------------------------------------------------------
    def request_clearance(
        self,
        *,
        release_id: str,
        wait_seconds: float = 0.0,
    ) -> ClearanceOutcome:
        existing = self._existing(release_id)
        if existing is not None:
            return existing

        capped_wait = min(max(wait_seconds, 0.0), self.settings.max_wait_seconds)
        # The window is fixed at arrival. Late reports fill these slots; waiting
        # cannot slide the window past minutes that never arrive.
        minutes = last_complete_minutes(self.clock(), self.settings.window_minutes)

        if capped_wait == 0:
            evaluation = self.evaluate_minutes(minutes)
            if evaluation.ok:
                return self._decision(release_id, minutes, evaluation)
            if evaluation.reason == "missing_reports":
                return self._not_granted(
                    release_id,
                    minutes,
                    evaluation,
                    outcome="deferred",
                    detail=(
                        "reports are missing; request again with wait_seconds to "
                        "wait for late reports"
                    ),
                )
            return self._not_granted(
                release_id,
                minutes,
                evaluation,
                outcome="denied",
                detail=evaluation.detail,
            )

        deadline = self.monotonic() + capped_wait
        while True:
            evaluation = self.evaluate_minutes(minutes)
            if evaluation.ok:
                granted = self._grant(release_id, minutes)
                if granted is not None:
                    return granted
                # A newer revision landed between check and grant; re-poll.
                continue

            if evaluation.reason != "missing_reports":
                return self._not_granted(
                    release_id,
                    minutes,
                    evaluation,
                    outcome="denied",
                    detail=evaluation.detail,
                )

            if self.monotonic() >= deadline:
                return self._not_granted(
                    release_id,
                    minutes,
                    evaluation,
                    outcome="timeout",
                    detail=(
                        "reports are still missing and the wait budget "
                        f"({capped_wait:.1f}s) was exhausted; retry later"
                    ),
                )
            self.sleep(min(deadline - self.monotonic(), self.settings.poll_interval_seconds))

    def _decision(
        self, release_id: str, minutes: Sequence[int], evaluation: Evaluation
    ) -> ClearanceOutcome:
        granted = self._grant(release_id, minutes)
        if granted is not None:
            return granted
        # Lost a race to a newer revision; re-evaluate this window.
        evaluation = self.evaluate_minutes(minutes)
        return self._not_granted(
            release_id,
            minutes,
            evaluation,
            outcome="denied",
            detail=evaluation.detail,
        )

    def _grant(self, release_id: str, minutes: Sequence[int]) -> ClearanceOutcome | None:
        """Evaluate and persist inside one write transaction.

        Returns ``None`` when the transaction-time evaluation no longer passes.
        Holding the write lock ensures the revisions signed into the credential
        are exactly the highest booked revisions at signing time.
        """

        with self.db.transaction() as connection:
            concurrent = self.db.get_clearance(release_id, connection)
            if concurrent is not None:
                return ClearanceOutcome(
                    release_id=release_id,
                    granted=True,
                    clearance=concurrent,
                    evaluation=self.evaluate_minutes(minutes, connection),
                    outcome="existing",
                    http_status=200,
                    detail="a concurrent request issued this clearance first; returning it",
                    max_error_ratio=self.settings.max_error_ratio,
                )

            evaluation = self.evaluate_minutes(minutes, connection)
            if not evaluation.ok:
                return None

            issued_at = (
                self.clock().astimezone(timezone.utc).isoformat(timespec="microseconds")
            )
            revisions: dict[str, dict[str, int]] = {
                gateway: {} for gateway in self.settings.gateway_ids
            }
            for gm in evaluation.gateway_minutes:
                revisions[gm.gateway_id][iso_minute(gm.minute_start)] = gm.revision
            data = ClearanceData(
                release_id=release_id,
                credential=self._sign(release_id, issued_at),
                issued_at=issued_at,
                window_start=minutes[0],
                window_end=minutes[-1],
                window_minutes=len(minutes),
                total_requests=evaluation.total_requests,
                total_errors=evaluation.total_errors,
                error_ratio=str(evaluation.error_ratio),
                max_error_ratio=str(self.settings.max_error_ratio),
                gateway_ids=tuple(self.settings.gateway_ids),
                revisions=revisions,
            )
            self.db.insert_clearance(data, connection)
            # Snapshot the exact counts/revisions the grant was evaluated on.
            # This row set is the per-credential re-review starting point and
            # is committed atomically with the credential itself.
            basis_rows = [
                ReviewBasisRecord(
                    release_id=release_id,
                    gateway_id=gm.gateway_id,
                    minute_start=gm.minute_start,
                    base_revision=gm.revision,
                    base_requests=gm.request_count,
                    base_errors=gm.error_count,
                    rev_revision=gm.revision,
                    rev_requests=gm.request_count,
                    rev_errors=gm.error_count,
                    updated_at=issued_at,
                )
                for gm in evaluation.gateway_minutes
            ]
            self.db.insert_review_basis(basis_rows, connection)
            return ClearanceOutcome(
                release_id=release_id,
                granted=True,
                clearance=self.db.clearance_from_data(data),
                evaluation=evaluation,
                outcome="granted",
                http_status=201,
                detail="all reports complete, requests observed and 5xx ratio within limit",
                max_error_ratio=self.settings.max_error_ratio,
            )

    # -- lookups ---------------------------------------------------------
    def lookup(self, release_id: str) -> ClearanceOutcome | None:
        stored = self.db.get_clearance(release_id)
        if stored is None:
            return None
        minutes = list(range(stored["window_start"], stored["window_end"] + 1, 60))
        return ClearanceOutcome(
            release_id=release_id,
            granted=True,
            clearance=stored,
            evaluation=self.evaluate_minutes(minutes),
            outcome="existing",
            http_status=200,
            detail="previously issued clearance loaded from storage",
            max_error_ratio=self.settings.max_error_ratio,
        )

    def get_clearance(self, release_id: str) -> dict | None:
        return self.db.get_clearance(release_id)

    def verify_credential(self, release_id: str, credential: str) -> bool:
        stored = self.db.get_clearance(release_id)
        if stored is None:
            return False
        expected = self._sign(release_id, stored["issued_at"])
        return hmac.compare_digest(expected, credential)

    # -- re-review -------------------------------------------------------
    def list_reviews(self) -> ReviewReport:
        """Build the whole re-review list from one consistent DB snapshot.

        Returns every basis-backed credential item (callers filter on
        ``rechecks``) plus credentials that predate the review basis and are
        therefore listed as missing review data.
        """

        clearances, basis_rows = self.db.fetch_review_snapshot()
        basis_by_release: dict[str, list[ReviewBasisRecord]] = {}
        for row in basis_rows:
            basis_by_release.setdefault(row.release_id, []).append(row)

        items: list[ReviewItem] = []
        missing: list[LegacyReview] = []
        for clearance in clearances:
            rows = basis_by_release.get(clearance["release_id"])
            if not rows:
                # Credential issued before the review feature existed: its
                # original clearance/credential still work, but no per-minute
                # counts were preserved, so it cannot be recomputed.
                missing.append(build_legacy_review(clearance))
            else:
                items.append(build_review_item(clearance, rows))
        return ReviewReport(
            generated_at=self._now_iso(),
            items=tuple(items),
            missing=tuple(missing),
        )

    def review_one(self, release_id: str) -> ReviewItem | LegacyReview | None:
        """Re-review a single release; ``None`` when no clearance exists."""

        stored = self.db.get_clearance(release_id)
        if stored is None:
            return None
        rows = self.db.fetch_review_basis(release_id)
        if not rows:
            return build_legacy_review(stored)
        return build_review_item(stored, rows)
