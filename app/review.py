"""Re-review of already-issued credentials.

An operator needs to find releases whose credentials were granted while the
gateway minute reports have since been corrected by higher revisions. The
recomputation deliberately uses the **window and error threshold recorded on
the clearance at issuance time**, not the current configuration and not a
sliding window.

Each credential has its own ``review_basis`` rows: the grant-time counts are
the starting point (``base_*``), and every later accepted, in-retention higher
revision for the same ``(gateway, minute)`` is adopted into ``rev_*``. The
review therefore works from the persisted basis even after the live reports
table has been pruned or the process restarted.

A credential is flagged when the recomputed window has zero total requests or
its combined 5xx ratio is strictly above the issuance-time limit (equality
still passes, matching the grant rule).
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Sequence

from .domain import ReviewBasisRecord


STATUS_OK = "ok"
STATUS_ZERO_REQUESTS = "zero_requests"
STATUS_RATIO_EXCEEDED = "error_ratio_exceeded"

REASON_BASIS_MISSING = "review_basis_unavailable"


@dataclass(frozen=True)
class ReviewChange:
    """One gateway/minute slot whose adopted revision moved past issuance."""

    gateway_id: str
    minute_start: int
    old_revision: int
    new_revision: int
    old_requests: int
    old_errors: int
    new_requests: int
    new_errors: int


@dataclass(frozen=True)
class ReviewItem:
    """Recomputation result for one basis-backed credential."""

    release_id: str
    credential: str
    issued_at: str
    window_start: int
    window_end: int
    window_minutes: int
    max_error_ratio: Decimal
    status: str
    flagged: bool
    issued_requests: int
    issued_errors: int
    issued_ratio: Decimal | None
    recomputed_requests: int
    recomputed_errors: int
    recomputed_ratio: Decimal | None
    changes: tuple[ReviewChange, ...]
    basis_slots: int
    expected_slots: int


@dataclass(frozen=True)
class LegacyReview:
    """A credential issued before the review basis existed."""

    release_id: str
    credential: str
    issued_at: str
    window_start: int
    window_end: int
    window_minutes: int
    max_error_ratio: Decimal
    total_requests: int
    total_errors: int
    error_ratio: Decimal | None
    reason: str = REASON_BASIS_MISSING


@dataclass(frozen=True)
class ReviewReport:
    generated_at: str
    items: tuple[ReviewItem, ...]
    missing: tuple[LegacyReview, ...]

    @property
    def rechecks(self) -> tuple[ReviewItem, ...]:
        """Basis-backed credentials that now need re-evaluation."""

        return tuple(item for item in self.items if item.flagged)


def _ratio(total_errors: int, total_requests: int) -> Decimal | None:
    if total_requests == 0:
        return None
    return Decimal(total_errors) / Decimal(total_requests)


def build_legacy_review(clearance: dict) -> LegacyReview:
    return LegacyReview(
        release_id=clearance["release_id"],
        credential=clearance["credential"],
        issued_at=clearance["issued_at"],
        window_start=clearance["window_start"],
        window_end=clearance["window_end"],
        window_minutes=clearance["window_minutes"],
        max_error_ratio=Decimal(str(clearance["max_error_ratio"])),
        total_requests=clearance["total_requests"],
        total_errors=clearance["total_errors"],
        error_ratio=(
            Decimal(clearance["error_ratio"])
            if clearance.get("error_ratio") is not None
            else None
        ),
    )


def build_review_item(clearance: dict, basis: Sequence[ReviewBasisRecord]) -> ReviewItem:
    """Recompute one credential from its issuance window/threshold and basis."""

    basis = tuple(basis)
    expected_slots = int(clearance["window_minutes"]) * len(clearance["gateway_ids"])
    max_error_ratio = Decimal(str(clearance["max_error_ratio"]))

    issued_requests = int(clearance["total_requests"])
    issued_errors = int(clearance["total_errors"])
    issued_ratio = (
        Decimal(clearance["error_ratio"])
        if clearance.get("error_ratio") is not None
        else _ratio(issued_errors, issued_requests)
    )

    recomputed_requests = sum(row.rev_requests for row in basis)
    recomputed_errors = sum(row.rev_errors for row in basis)
    recomputed_ratio = _ratio(recomputed_errors, recomputed_requests)

    if recomputed_requests == 0:
        status = STATUS_ZERO_REQUESTS
    elif recomputed_ratio is not None and recomputed_ratio > max_error_ratio:
        status = STATUS_RATIO_EXCEEDED
    else:
        status = STATUS_OK

    changes = tuple(
        ReviewChange(
            gateway_id=row.gateway_id,
            minute_start=row.minute_start,
            old_revision=row.base_revision,
            new_revision=row.rev_revision,
            old_requests=row.base_requests,
            old_errors=row.base_errors,
            new_requests=row.rev_requests,
            new_errors=row.rev_errors,
        )
        for row in sorted(basis, key=lambda r: (r.minute_start, r.gateway_id))
        if row.rev_revision != row.base_revision
    )

    return ReviewItem(
        release_id=clearance["release_id"],
        credential=clearance["credential"],
        issued_at=clearance["issued_at"],
        window_start=clearance["window_start"],
        window_end=clearance["window_end"],
        window_minutes=int(clearance["window_minutes"]),
        max_error_ratio=max_error_ratio,
        status=status,
        flagged=status != STATUS_OK,
        issued_requests=issued_requests,
        issued_errors=issued_errors,
        issued_ratio=issued_ratio,
        recomputed_requests=recomputed_requests,
        recomputed_errors=recomputed_errors,
        recomputed_ratio=recomputed_ratio,
        changes=changes,
        basis_slots=len(basis),
        expected_slots=expected_slots,
    )
