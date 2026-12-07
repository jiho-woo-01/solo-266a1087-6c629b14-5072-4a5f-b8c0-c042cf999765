"""HTTP API for the release clearance service.

Endpoints
---------
POST /api/v1/reports                     ingest a per-gateway minute report
POST /api/v1/clearances                  apply for a release clearance
GET  /api/v1/clearances/{release_id}     fetch a decision (survives restarts)
POST /api/v1/credentials/verify          verify a credential
GET  /api/v1/reviews                     re-review list (corrected reports)
GET  /api/v1/reviews/{release_id}        re-review one release
POST /api/v1/maintenance/prune           prune minute reports (ops)
GET  /healthz                            liveness/readiness
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Request, Response, status
from pydantic import BaseModel, ConfigDict, Field, field_validator

from .domain import iso_minute
from .review import LegacyReview, ReviewItem
from .service import ClearanceOutcome, ClearanceService, InvalidReport, UnknownGateway

_RELEASE_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"
ReleaseId = Annotated[str, Path(pattern=_RELEASE_PATTERN)]

router = APIRouter(prefix="/api/v1")


# -- schemas --------------------------------------------------------------
class ReportIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    gateway_id: str = Field(min_length=1, max_length=64)
    minute: datetime = Field(description="UTC minute boundary, e.g. 2026-12-06T14:05:00Z")
    revision: int = Field(
        ge=1,
        description="Monotonic per-gateway revision; the highest revision per minute wins",
    )
    requests: int = Field(ge=0, description="Requests observed in that minute")
    errors: int = Field(
        ge=0, alias="errors5xx", description="5xx responses observed in that minute"
    )

    @field_validator("minute")
    @classmethod
    def _minute_has_tz(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("minute must include a timezone (prefer UTC, e.g. ...Z)")
        return value


class ReportAccepted(BaseModel):
    accepted: bool
    gateway_id: str
    minute: str
    stored_revision: int


class ClearanceIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    release_id: str = Field(min_length=1, max_length=128)
    wait_seconds: float = Field(
        default=0.0,
        ge=0.0,
        description="Wait budget for missing reports; capped server-side",
    )

    @field_validator("release_id")
    @classmethod
    def _release_pattern(cls, value: str) -> str:
        if not re.fullmatch(_RELEASE_PATTERN, value):
            raise ValueError("release_id contains unsupported characters")
        return value


class WindowOut(BaseModel):
    start: str
    end: str
    minutes: int


class GatewayRevisions(BaseModel):
    gateway_id: str
    revisions: dict[str, int]


class ClearanceOut(BaseModel):
    granted: bool
    outcome: str
    release_id: str
    credential: str | None = None
    issued_at: str | None = None
    window: WindowOut
    total_requests: int
    total_errors: int
    error_ratio: str | None
    max_error_ratio: str
    gateways: list[GatewayRevisions]
    missing_reports: list[str] = Field(default_factory=list)
    reason: str
    detail: str
    replayed: bool = False


class VerifyIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    release_id: str = Field(min_length=1, max_length=128)
    credential: str = Field(min_length=1, max_length=256)


class VerifyOut(BaseModel):
    release_id: str
    valid: bool


class HealthOut(BaseModel):
    status: str


# -- re-review schemas ----------------------------------------------------
class ReviewTotalsOut(BaseModel):
    total_requests: int
    total_errors: int
    error_ratio: str | None


class ReviewChangeOut(BaseModel):
    gateway_id: str
    minute: str
    old_revision: int
    new_revision: int
    old_requests: int
    old_errors: int
    new_requests: int
    new_errors: int


class ReviewItemOut(BaseModel):
    release_id: str
    credential: str
    issued_at: str
    window: WindowOut
    max_error_ratio: str
    status: str = Field(
        description="ok | zero_requests | error_ratio_exceeded (recomputed state)"
    )
    flagged: bool
    issued: ReviewTotalsOut
    recomputed: ReviewTotalsOut
    changes: list[ReviewChangeOut] = Field(
        description="Gateway/minute slots whose adopted revision moved past issuance"
    )
    basis_slots: int
    expected_slots: int


class MissingReviewOut(BaseModel):
    release_id: str
    credential: str
    issued_at: str
    window: WindowOut
    max_error_ratio: str
    total_requests: int
    total_errors: int
    error_ratio: str | None
    reason: str


class ReviewSummaryOut(BaseModel):
    credentials: int
    reviewed: int
    rechecks: int
    missing_review_data: int


class ReviewReportOut(BaseModel):
    generated_at: str
    rechecks: list[ReviewItemOut]
    missing_review_data: list[MissingReviewOut]
    summary: ReviewSummaryOut


class ReviewDetailOut(BaseModel):
    release_id: str
    review_data_available: bool
    item: ReviewItemOut | None = None
    missing: MissingReviewOut | None = None


class PruneIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    before_minute: datetime | None = Field(
        default=None,
        description=(
            "UTC minute boundary; delete reports with minute_start strictly before "
            "it. Omit to apply the configured REPORT_RETENTION_HOURS policy."
        ),
    )


class PruneOut(BaseModel):
    deleted: int
    mode: str
    before_minute: str | None = None


# -- dependencies ---------------------------------------------------------
def _service(request: Request) -> ClearanceService:
    return request.app.state.service


ServiceDep = Annotated[ClearanceService, Depends(_service)]


def _http_error(code: int, error: str, detail: str) -> HTTPException:
    return HTTPException(status_code=code, detail={"error": error, "detail": detail})


# -- serialisation --------------------------------------------------------
def _resolve_gateways(outcome: ClearanceOutcome) -> list[GatewayRevisions]:
    clearance = outcome.clearance
    if clearance is not None:
        return [
            GatewayRevisions(gateway_id=gateway, revisions=dict(values))
            for gateway, values in clearance["revisions"].items()
        ]
    observed: dict[str, dict[str, int]] = {}
    for gm in outcome.evaluation.gateway_minutes:
        observed.setdefault(gm.gateway_id, {})[iso_minute(gm.minute_start)] = gm.revision
    missing_by_gateway: dict[str, dict[str, int]] = {}
    for gateway, missing in outcome.evaluation.missing_by_gateway.items():
        for minute in missing:
            missing_by_gateway.setdefault(gateway, {})[iso_minute(minute)] = 0
    result = []
    for gateway in outcome.evaluation.missing_by_gateway.keys() | observed.keys():
        merged = dict(missing_by_gateway.get(gateway, {}))
        merged.update(observed.get(gateway, {}))
        result.append(GatewayRevisions(gateway_id=gateway, revisions=merged))
    return sorted(result, key=lambda g: g.gateway_id)


def _clearance_response(outcome: ClearanceOutcome) -> ClearanceOut:
    clearance = outcome.clearance
    evaluation = outcome.evaluation
    stored = clearance is not None
    window_start = clearance["window_start"] if stored else evaluation.minutes[0]
    window_end = clearance["window_end"] if stored else evaluation.minutes[-1]
    window_minutes = clearance["window_minutes"] if stored else len(evaluation.minutes)
    return ClearanceOut(
        granted=outcome.granted,
        outcome=outcome.outcome,
        release_id=clearance["release_id"] if stored else outcome.release_id,
        credential=clearance["credential"] if stored else None,
        issued_at=clearance["issued_at"] if stored else None,
        window=WindowOut(
            start=iso_minute(window_start),
            end=iso_minute(window_end),
            minutes=window_minutes,
        ),
        total_requests=(
            clearance["total_requests"] if stored else evaluation.total_requests
        ),
        total_errors=clearance["total_errors"] if stored else evaluation.total_errors,
        error_ratio=(
            clearance["error_ratio"]
            if stored
            else (str(evaluation.error_ratio) if evaluation.error_ratio is not None else None)
        ),
        max_error_ratio=str(outcome.max_error_ratio),
        gateways=_resolve_gateways(outcome),
        # A stored clearance was granted, so its original decision stands even
        # if reports have since aged out of retention.
        missing_reports=[] if stored else list(evaluation.missing_reports),
        reason="ok" if stored else evaluation.reason,
        detail=outcome.detail,
        replayed=outcome.outcome == "existing",
    )


# -- endpoints ------------------------------------------------------------
@router.post(
    "/reports",
    response_model=ReportAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Submit a gateway minute report",
)
def submit_report(payload: ReportIn, service: ServiceDep) -> ReportAccepted:
    try:
        accepted, stored_revision = service.ingest(
            gateway_id=payload.gateway_id,
            minute=payload.minute,
            revision=payload.revision,
            requests=payload.requests,
            errors=payload.errors,
        )
    except UnknownGateway as exc:
        raise _http_error(status.HTTP_404_NOT_FOUND, "unknown_gateway", str(exc)) from exc
    except InvalidReport as exc:
        raise _http_error(
            status.HTTP_422_UNPROCESSABLE_ENTITY, "invalid_report", str(exc)
        ) from exc
    return ReportAccepted(
        accepted=accepted,
        gateway_id=payload.gateway_id,
        minute=iso_minute(int(payload.minute.timestamp()) // 60 * 60),
        stored_revision=stored_revision,
    )


@router.post(
    "/clearances",
    response_model=ClearanceOut,
    summary="Apply for a release clearance",
    responses={
        201: {"description": "Clearance granted now"},
        200: {"description": "Clearance already issued; original decision replayed"},
        409: {"description": "Denied: missing reports, no traffic, or 5xx ratio too high"},
    },
)
def apply_clearance(
    payload: ClearanceIn,
    service: ServiceDep,
    response: Response,
) -> ClearanceOut:
    outcome = service.request_clearance(
        release_id=payload.release_id, wait_seconds=payload.wait_seconds
    )
    response.status_code = outcome.http_status
    return _clearance_response(outcome)


@router.get(
    "/clearances/{release_id}",
    response_model=ClearanceOut,
    summary="Look up the clearance decision for a release",
    responses={404: {"description": "No clearance has been requested for this release"}},
)
def get_clearance(release_id: ReleaseId, service: ServiceDep) -> ClearanceOut:
    outcome = service.lookup(release_id)
    if outcome is None:
        raise _http_error(
            status.HTTP_404_NOT_FOUND,
            "clearance_not_found",
            f"no clearance was ever issued for release {release_id!r}",
        )
    return _clearance_response(outcome)


@router.post(
    "/credentials/verify",
    response_model=VerifyOut,
    summary="Verify that a credential was issued for a release",
)
def verify_credential(payload: VerifyIn, service: ServiceDep) -> VerifyOut:
    return VerifyOut(
        release_id=payload.release_id,
        valid=service.verify_credential(payload.release_id, payload.credential),
    )


# -- re-review ------------------------------------------------------------
def _totals_out(total_requests: int, total_errors: int, ratio) -> ReviewTotalsOut:
    return ReviewTotalsOut(
        total_requests=total_requests,
        total_errors=total_errors,
        error_ratio=str(ratio) if ratio is not None else None,
    )


def _review_item_out(item: ReviewItem) -> ReviewItemOut:
    return ReviewItemOut(
        release_id=item.release_id,
        credential=item.credential,
        issued_at=item.issued_at,
        window=WindowOut(
            start=iso_minute(item.window_start),
            end=iso_minute(item.window_end),
            minutes=item.window_minutes,
        ),
        max_error_ratio=str(item.max_error_ratio),
        status=item.status,
        flagged=item.flagged,
        issued=_totals_out(item.issued_requests, item.issued_errors, item.issued_ratio),
        recomputed=_totals_out(
            item.recomputed_requests, item.recomputed_errors, item.recomputed_ratio
        ),
        changes=[
            ReviewChangeOut(
                gateway_id=change.gateway_id,
                minute=iso_minute(change.minute_start),
                old_revision=change.old_revision,
                new_revision=change.new_revision,
                old_requests=change.old_requests,
                old_errors=change.old_errors,
                new_requests=change.new_requests,
                new_errors=change.new_errors,
            )
            for change in item.changes
        ],
        basis_slots=item.basis_slots,
        expected_slots=item.expected_slots,
    )


def _missing_review_out(missing: LegacyReview) -> MissingReviewOut:
    return MissingReviewOut(
        release_id=missing.release_id,
        credential=missing.credential,
        issued_at=missing.issued_at,
        window=WindowOut(
            start=iso_minute(missing.window_start),
            end=iso_minute(missing.window_end),
            minutes=missing.window_minutes,
        ),
        max_error_ratio=str(missing.max_error_ratio),
        total_requests=missing.total_requests,
        total_errors=missing.total_errors,
        error_ratio=str(missing.error_ratio) if missing.error_ratio is not None else None,
        reason=missing.reason,
    )


@router.get(
    "/reviews",
    response_model=ReviewReportOut,
    summary="List issued releases that need re-evaluation after report corrections",
    responses={200: {"description": "Re-review list (flagged releases + legacy entries)"}},
)
@router.get(
    "/reviews/rechecks",
    response_model=ReviewReportOut,
    summary="Alias of GET /api/v1/reviews",
    include_in_schema=False,
)
@router.get(
    "/rechecks",
    response_model=ReviewReportOut,
    summary="Alias of GET /api/v1/reviews",
    include_in_schema=False,
)
def list_reviews(service: ServiceDep) -> ReviewReportOut:
    report = service.list_reviews()
    rechecks = [_review_item_out(item) for item in report.rechecks]
    missing = [_missing_review_out(item) for item in report.missing]
    return ReviewReportOut(
        generated_at=report.generated_at,
        rechecks=rechecks,
        missing_review_data=missing,
        summary=ReviewSummaryOut(
            credentials=len(report.items) + len(report.missing),
            reviewed=len(report.items),
            rechecks=len(rechecks),
            missing_review_data=len(missing),
        ),
    )


@router.get(
    "/reviews/{release_id}",
    response_model=ReviewDetailOut,
    summary="Re-review one release using its issuance window and threshold",
    responses={404: {"description": "No clearance has been issued for this release"}},
)
def get_review(release_id: ReleaseId, service: ServiceDep) -> ReviewDetailOut:
    result = service.review_one(release_id)
    if result is None:
        raise _http_error(
            status.HTTP_404_NOT_FOUND,
            "clearance_not_found",
            f"no clearance was ever issued for release {release_id!r}",
        )
    if isinstance(result, LegacyReview):
        return ReviewDetailOut(
            release_id=release_id,
            review_data_available=False,
            missing=_missing_review_out(result),
        )
    return ReviewDetailOut(
        release_id=release_id,
        review_data_available=True,
        item=_review_item_out(result),
    )


@router.post(
    "/maintenance/prune",
    response_model=PruneOut,
    summary="Prune minute reports before a boundary or by retention policy",
)
def prune_reports(payload: PruneIn, service: ServiceDep) -> PruneOut:
    try:
        deleted, cutoff_label, mode = service.prune_reports(
            before_minute=payload.before_minute
        )
    except (ValueError, OverflowError) as exc:
        raise _http_error(
            status.HTTP_422_UNPROCESSABLE_ENTITY, "invalid_prune_window", str(exc)
        ) from exc
    return PruneOut(deleted=deleted, mode=mode, before_minute=cutoff_label)
