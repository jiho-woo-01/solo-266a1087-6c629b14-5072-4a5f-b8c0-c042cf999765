"""Tests for the re-review feature.

Covers the operator-facing contract:
* flagged releases after shared-minute corrections (one report -> many creds);
* zero-requests and ratio-exceeded recomputation against issuance window/threshold;
* per-credential basis snapshots survive report pruning and process restart;
* expired supplements and unaccepted revisions never change the result;
* correction + basis write is atomic;
* the whole list is a consistent snapshot under concurrent ingest/query;
* pre-feature credentials are listed as missing review data but still serve.
"""

from __future__ import annotations

import concurrent.futures
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.db import ClearanceData, Database
from app.domain import iso_minute, last_complete_minutes
from app.main import create_app
from app.review import LegacyReview, ReviewItem
from app.service import ClearanceService


def dt_from_epoch(epoch: int) -> datetime:
    return datetime.fromtimestamp(epoch, tz=timezone.utc)


def seed_window(
    service: ClearanceService,
    clock,
    *,
    requests: int = 1000,
    errors: int = 10,
    revision: int = 1,
    minutes: list[int] | None = None,
) -> list[int]:
    minutes = minutes or last_complete_minutes(clock.now(), service.settings.window_minutes)
    for gateway in service.settings.gateway_ids:
        for minute in minutes:
            service.ingest(
                gateway_id=gateway,
                minute=dt_from_epoch(minute),
                revision=revision,
                requests=requests,
                errors=errors,
            )
    return minutes


def insert_legacy_clearance(service: ClearanceService, release_id: str, minutes: list[int]) -> str:
    """Simulate a credential issued before the review-basis feature existed."""

    issued_at = "2026-12-01T00:00:00.000000+00:00"
    credential = service._sign(release_id, issued_at)
    data = ClearanceData(
        release_id=release_id,
        credential=credential,
        issued_at=issued_at,
        window_start=minutes[0],
        window_end=minutes[-1],
        window_minutes=len(minutes),
        total_requests=5000,
        total_errors=25,
        error_ratio="0.005",
        max_error_ratio=str(service.settings.max_error_ratio),
        gateway_ids=tuple(service.settings.gateway_ids),
        revisions={},
    )
    with service.db.transaction() as connection:
        service.db.insert_clearance(data, connection)
    return credential


# -- service-level contract -------------------------------------------------


def test_healthy_credentials_are_not_rechecks(service, clock):
    minutes = seed_window(service, clock, requests=1000, errors=10)
    granted = service.request_clearance(release_id="rel-ok")
    assert granted.granted

    report = service.list_reviews()
    assert report.missing == ()
    assert [item.release_id for item in report.items] == ["rel-ok"]
    assert report.rechecks == ()

    item = service.review_one("rel-ok")
    assert isinstance(item, ReviewItem)
    assert item.flagged is False and item.status == "ok"
    assert item.changes == ()
    assert item.issued_requests == 10000 and item.issued_errors == 100
    assert item.recomputed_requests == 10000 and item.recomputed_errors == 100
    assert item.max_error_ratio == Decimal("0.05")
    assert item.expected_slots == 10 and item.basis_slots == 10
    assert item.window_start == minutes[0] and item.window_end == minutes[-1]


def test_shared_minute_correction_flags_every_credential(service, clock):
    """One corrected report minute belongs to two issued credentials."""

    minutes = seed_window(service, clock, requests=1000, errors=10)
    first = service.request_clearance(release_id="rel-shared-1")
    second = service.request_clearance(release_id="rel-shared-2")
    assert first.granted and second.granted

    slot = minutes[2]
    accepted, stored_revision = service.ingest(
        gateway_id="gateway-a",
        minute=dt_from_epoch(slot),
        revision=2,
        requests=1000,
        errors=450,  # that slot: 4.5% alone; aggregate goes 100 -> 540 errors
    )
    assert (accepted, stored_revision) == (True, 2)

    report = service.list_reviews()
    assert [item.release_id for item in report.rechecks] == [
        "rel-shared-1",
        "rel-shared-2",
    ]

    for item in report.rechecks:
        # Recomputation uses the issuance-time window and threshold.
        assert item.window_start == minutes[0] and item.window_end == minutes[-1]
        assert item.max_error_ratio == Decimal("0.05")
        assert item.status == "error_ratio_exceeded"
        assert item.flagged is True
        # Issued totals are the signed-in credential's recorded totals.
        assert (item.issued_requests, item.issued_errors) == (10000, 100)
        assert item.issued_ratio == Decimal("0.01")
        # Recomputed totals adopt the higher revision for the shared slot.
        assert (item.recomputed_requests, item.recomputed_errors) == (10000, 540)
        assert item.recomputed_ratio == Decimal("0.054")
        assert len(item.changes) == 1
        change = item.changes[0]
        assert change.gateway_id == "gateway-a"
        assert change.minute_start == slot
        assert change.old_revision == 1 and change.new_revision == 2
        assert (change.old_requests, change.old_errors) == (1000, 10)
        assert (change.new_requests, change.new_errors) == (1000, 450)

    # The correction propagated to every credential's basis row.
    basis = service.db.fetch_review_basis("rel-shared-1")
    shared = [row for row in basis if row.minute_start == slot][0]
    assert shared.base_revision == 1 and shared.rev_revision == 2
    basis2 = service.db.fetch_review_basis("rel-shared-2")
    assert [row for row in basis2 if row.minute_start == slot][0].rev_revision == 2


def test_zero_requests_after_all_slots_corrected_to_zero(service, clock):
    seed_window(service, clock, requests=100, errors=0)
    service.request_clearance(release_id="rel-zero")

    minutes = last_complete_minutes(clock.now(), 5)
    for gateway in service.settings.gateway_ids:
        for minute in minutes:
            service.ingest(
                gateway_id=gateway,
                minute=dt_from_epoch(minute),
                revision=2,
                requests=0,
                errors=0,
            )

    report = service.list_reviews()
    assert len(report.rechecks) == 1
    item = report.rechecks[0]
    assert item.release_id == "rel-zero"
    assert item.status == "zero_requests"
    assert item.flagged is True
    assert item.recomputed_requests == 0 and item.recomputed_errors == 0
    assert item.recomputed_ratio is None
    assert item.issued_requests == 1000 and item.issued_errors == 0
    assert len(item.changes) == 10
    assert all(c.old_revision == 1 and c.new_revision == 2 for c in item.changes)


def test_stale_and_duplicate_revisions_do_not_change_review(service, clock):
    minutes = seed_window(service, clock, requests=100, errors=0)
    service.request_clearance(release_id="rel-stale")
    slot = minutes[1]

    # A newer revision is accepted and would move the basis...
    accepted, stored = service.ingest(
        gateway_id="gateway-b",
        minute=dt_from_epoch(slot),
        revision=2,
        requests=100,
        errors=51,  # aggregate 51/1000 = 5.1% > 5%
    )
    assert (accepted, stored) == (True, 2)
    # ...but an equal retry and an older revision are both unaccepted.
    accepted, stored = service.ingest(
        gateway_id="gateway-b",
        minute=dt_from_epoch(slot),
        revision=2,
        requests=1,
        errors=1,
    )
    assert accepted is False and stored == 2
    accepted, stored = service.ingest(
        gateway_id="gateway-b",
        minute=dt_from_epoch(slot),
        revision=1,
        requests=1,
        errors=1,
    )
    assert accepted is False and stored == 2

    item = service.review_one("rel-stale")
    assert isinstance(item, ReviewItem)
    # Only the accepted rev-2 correction is reflected (51 errors in one slot).
    assert item.status == "error_ratio_exceeded"
    assert item.recomputed_errors == 51
    assert len(item.changes) == 1
    assert item.changes[0].old_revision == 1 and item.changes[0].new_revision == 2
    assert item.changes[0].new_errors == 51


def test_failed_basis_write_rolls_back_report_correction(service, clock, monkeypatch):
    """Correction and review basis take effect together; failure keeps state."""

    minutes = seed_window(service, clock, requests=100, errors=0)
    service.request_clearance(release_id="rel-atomic")
    slot = minutes[0]

    def boom(*args, **kwargs):
        raise RuntimeError("simulated basis write failure")

    monkeypatch.setattr(service.db, "adopt_review_basis", boom)
    with pytest.raises(RuntimeError, match="simulated basis write failure"):
        service.ingest(
            gateway_id="gateway-a",
            minute=dt_from_epoch(slot),
            revision=2,
            requests=100,
            errors=50,
        )

    # The report upsert was rolled back as part of the same transaction.
    rows = service.db.fetch_reports([slot], ["gateway-a"])
    assert len(rows) == 1
    assert rows[0].revision == 1 and rows[0].request_count == 100 and rows[0].error_count == 0
    item = service.review_one("rel-atomic")
    assert isinstance(item, ReviewItem)
    assert item.status == "ok" and item.changes == ()


def test_review_survives_report_cleanup_restart_and_expired_supplement(clock, tmp_path):
    """The mandated cleanup + restart re-review scenario."""

    settings = Settings(
        database_path=str(tmp_path / "review-clean.db"),
        max_error_ratio=Decimal("0.05"),
        window_minutes=5,
        # 6 minutes of retention, just above the 5-minute window minimum.
        report_retention_hours=0.1,
        max_wait_seconds=60.0,
        poll_interval_seconds=0.25,
    )
    db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
    db.initialize()
    service = ClearanceService(
        settings, db, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
    )

    minutes = seed_window(service, clock, requests=100, errors=0)
    granted = service.request_clearance(release_id="rel-clean")
    assert granted.granted

    # A correction pushes the aggregate to 60/1000 = 6% > 5%.
    slot = minutes[2]
    assert service.ingest(
        gateway_id="gateway-a",
        minute=dt_from_epoch(slot),
        revision=2,
        requests=100,
        errors=60,
    )[0] is True

    # Advance past retention and trigger the normal post-ingest prune via a
    # report for the new current window; the issued window rows are cleaned.
    clock.advance(600)
    fresh_minute = last_complete_minutes(clock.now(), 1)[-1]
    service.ingest(
        gateway_id="gateway-a",
        minute=dt_from_epoch(fresh_minute),
        revision=1,
        requests=10,
        errors=0,
    )
    assert db.fetch_reports(minutes, settings.gateway_ids) == []

    report = service.list_reviews()
    assert [item.release_id for item in report.rechecks] == ["rel-clean"]
    item = report.rechecks[0]
    assert item.status == "error_ratio_exceeded"
    assert (item.recomputed_requests, item.recomputed_errors) == (1000, 60)
    assert item.changes[0].new_revision == 2
    assert iso_minute(item.changes[0].minute_start) == iso_minute(slot)

    # An expired late supplement (minute now outside retention) is booked and
    # pruned but must NOT change the review basis.
    service.ingest(
        gateway_id="gateway-a",
        minute=dt_from_epoch(slot),
        revision=3,
        requests=100,
        errors=100,
    )
    assert db.fetch_reports([slot], ["gateway-a"]) == []
    item = service.list_reviews().rechecks[0]
    assert item.recomputed_errors == 60
    assert [(c.old_revision, c.new_revision, c.new_errors) for c in item.changes] == [
        (1, 2, 60)
    ]

    # Simulate a full process restart: new connection/service on the same file.
    restarted_db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
    restarted_db.initialize()
    restarted = ClearanceService(
        settings,
        restarted_db,
        clock=clock.now,
        monotonic=clock.monotonic,
        sleep=clock.advance,
    )
    again = restarted.list_reviews()
    assert [(i.release_id, i.status, i.recomputed_errors) for i in again.rechecks] == [
        ("rel-clean", "error_ratio_exceeded", 60)
    ]
    # Original credential query/verification still works after restart.
    assert restarted.lookup("rel-clean") is not None
    assert restarted.verify_credential("rel-clean", granted.clearance["credential"])


def test_legacy_credential_without_basis_is_listed_missing_but_still_serves(service, clock):
    minutes = last_complete_minutes(clock.now(), 5)
    credential = insert_legacy_clearance(service, "rel-legacy", minutes)

    report = service.list_reviews()
    assert report.rechecks == ()
    assert len(report.missing) == 1
    legacy = report.missing[0]
    assert isinstance(legacy, LegacyReview)
    assert legacy.release_id == "rel-legacy"
    assert legacy.credential == credential
    assert legacy.reason == "review_basis_unavailable"
    assert (legacy.total_requests, legacy.total_errors) == (5000, 25)

    detail = service.review_one("rel-legacy")
    assert isinstance(detail, LegacyReview)

    # The original clearance and credential remain fully usable.
    lookup = service.lookup("rel-legacy")
    assert lookup is not None and lookup.granted
    assert service.verify_credential("rel-legacy", credential) is True
    assert service.verify_credential("rel-legacy", "rc1_deadbeef") is False


def test_concurrent_correction_and_list_see_atomic_states(service, clock):
    """Every snapshot must show one revision for a shared slot across creds."""

    minutes = seed_window(service, clock, requests=100, errors=0)
    slot = minutes[2]
    for index in range(4):
        assert service.request_clearance(release_id=f"cc-{index}").granted

    violations: list[dict] = []

    def reader() -> None:
        for _ in range(40):
            _, basis = service.db.fetch_review_snapshot()
            revisions = {
                row.release_id: row.rev_revision
                for row in basis
                if row.gateway_id == "gateway-a" and row.minute_start == slot
            }
            # The single correction updates all four credentials atomically.
            if len(revisions) == 4 and len(set(revisions.values())) != 1:
                violations.append(revisions)

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        readers = [pool.submit(reader) for _ in range(4)]
        for revision in range(2, 26):
            service.ingest(
                gateway_id="gateway-a",
                minute=dt_from_epoch(slot),
                revision=revision,
                requests=1000,
                errors=revision,
            )
        for future in readers:
            future.result()

    assert violations == [], f"mixed pre/post correction snapshot: {violations[:3]}"

    report = service.list_reviews()
    assert len(report.items) == 4
    for item in report.items:
        change = next(c for c in item.changes if c.minute_start == slot)
        assert change.old_revision == 1 and change.new_revision == 25
        assert change.new_requests == 1000 and change.new_errors == 25


# -- HTTP contract -----------------------------------------------------------


@pytest.fixture()
def review_api(tmp_path, clock, settings):
    db = Database(str(tmp_path / "review-api.db"), settings.sqlite_busy_timeout_ms)
    db.initialize()
    svc = ClearanceService(
        settings, db, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
    )
    app = create_app(settings, service=svc)
    with TestClient(app) as client:
        yield client, clock, svc


def _api_minute(clock, offset: int) -> str:
    boundary = clock.now().replace(second=0, microsecond=0) + timedelta(minutes=offset)
    return boundary.strftime("%Y-%m-%dT%H:%M:00Z")


def _api_seed(client, clock, *, errors: int = 10, requests: int = 1000) -> list[str]:
    slots = [_api_minute(clock, offset) for offset in range(-5, 0)]
    for gateway in ("gateway-a", "gateway-b"):
        for slot in slots:
            response = client.post(
                "/api/v1/reports",
                json={
                    "gateway_id": gateway,
                    "minute": slot,
                    "revision": 1,
                    "requests": requests,
                    "errors5xx": errors,
                },
            )
            assert response.status_code == 202, response.text
    return slots


def test_get_reviews_endpoint_payload_and_alias(review_api):
    client, clock, _ = review_api
    slots = _api_seed(client, clock)
    assert client.post(
        "/api/v1/clearances", json={"release_id": "api-shared-1"}
    ).status_code == 201
    assert client.post(
        "/api/v1/clearances", json={"release_id": "api-shared-2"}
    ).status_code == 201

    correction = client.post(
        "/api/v1/reports",
        json={
            "gateway_id": "gateway-a",
            "minute": slots[2],
            "revision": 2,
            "requests": 1000,
            "errors5xx": 450,
        },
    )
    assert correction.status_code == 202

    response = client.get("/api/v1/reviews")
    assert response.status_code == 200
    body = response.json()
    assert body["generated_at"]
    assert body["summary"] == {
        "credentials": 2,
        "reviewed": 2,
        "rechecks": 2,
        "missing_review_data": 0,
    }
    assert [item["release_id"] for item in body["rechecks"]] == [
        "api-shared-1",
        "api-shared-2",
    ]
    item = body["rechecks"][0]
    assert item["flagged"] is True
    assert item["status"] == "error_ratio_exceeded"
    assert item["window"] == {
        "start": slots[0],
        "end": slots[-1],
        "minutes": 5,
    }
    assert item["max_error_ratio"] == "0.05"
    assert item["issued"] == {
        "total_requests": 10000,
        "total_errors": 100,
        "error_ratio": "0.01",
    }
    assert item["recomputed"] == {
        "total_requests": 10000,
        "total_errors": 540,
        "error_ratio": "0.054",
    }
    assert item["basis_slots"] == 10 and item["expected_slots"] == 10
    assert item["changes"] == [
        {
            "gateway_id": "gateway-a",
            "minute": slots[2],
            "old_revision": 1,
            "new_revision": 2,
            "old_requests": 1000,
            "old_errors": 10,
            "new_requests": 1000,
            "new_errors": 450,
        }
    ]

    # Compatibility aliases expose the same list.
    alias = client.get("/api/v1/reviews/rechecks")
    assert alias.status_code == 200
    assert [i["release_id"] for i in alias.json()["rechecks"]] == [
        "api-shared-1",
        "api-shared-2",
    ]
    top_alias = client.get("/api/v1/rechecks")
    assert top_alias.status_code == 200
    assert [i["release_id"] for i in top_alias.json()["rechecks"]] == [
        "api-shared-1",
        "api-shared-2",
    ]


def test_review_detail_endpoint(review_api):
    client, clock, _ = review_api
    slots = _api_seed(client, clock)
    client.post("/api/v1/clearances", json={"release_id": "api-detail-ok"})
    detail = client.get("/api/v1/reviews/api-detail-ok")
    assert detail.status_code == 200
    payload = detail.json()
    assert payload["review_data_available"] is True
    assert payload["item"]["release_id"] == "api-detail-ok"
    assert payload["item"]["status"] == "ok"
    assert payload["item"]["flagged"] is False

    client.post(
        "/api/v1/reports",
        json={
            "gateway_id": "gateway-b",
            "minute": slots[-1],
            "revision": 2,
            "requests": 1000,
            "errors5xx": 600,
        },
    )
    flagged = client.get("/api/v1/reviews/api-detail-ok")
    assert flagged.status_code == 200
    item = flagged.json()["item"]
    assert item["status"] == "error_ratio_exceeded"
    assert item["recomputed"]["total_errors"] == 100 - 10 + 600

    missing = client.get("/api/v1/reviews/does-not-exist")
    assert missing.status_code == 404
    assert missing.json()["detail"]["error"] == "clearance_not_found"


def test_reviews_endpoint_empty(review_api):
    client, _, _ = review_api
    response = client.get("/api/v1/reviews")
    assert response.status_code == 200
    body = response.json()
    assert body["rechecks"] == []
    assert body["missing_review_data"] == []
    assert body["summary"] == {
        "credentials": 0,
        "reviewed": 0,
        "rechecks": 0,
        "missing_review_data": 0,
    }


def test_reviews_api_lists_legacy_and_keeps_credential_working(review_api):
    client, clock, svc = review_api
    minutes = last_complete_minutes(clock.now(), 5)
    credential = insert_legacy_clearance(svc, "api-legacy", minutes)

    response = client.get("/api/v1/reviews")
    assert response.status_code == 200
    body = response.json()
    assert body["rechecks"] == []
    assert len(body["missing_review_data"]) == 1
    legacy = body["missing_review_data"][0]
    assert legacy["release_id"] == "api-legacy"
    assert legacy["credential"] == credential
    assert legacy["reason"] == "review_basis_unavailable"
    assert legacy["window"]["minutes"] == 5
    assert body["summary"]["missing_review_data"] == 1

    detail = client.get("/api/v1/reviews/api-legacy")
    assert detail.status_code == 200
    assert detail.json()["review_data_available"] is False
    assert detail.json()["missing"]["release_id"] == "api-legacy"

    # Original query and verification paths are unchanged.
    lookup = client.get("/api/v1/clearances/api-legacy")
    assert lookup.status_code == 200 and lookup.json()["credential"] == credential
    verify = client.post(
        "/api/v1/credentials/verify",
        json={"release_id": "api-legacy", "credential": credential},
    )
    assert verify.status_code == 200 and verify.json()["valid"] is True


def test_maintenance_prune_then_review_still_flags(review_api):
    client, clock, _ = review_api
    slots = _api_seed(client, clock)
    assert client.post(
        "/api/v1/clearances", json={"release_id": "api-prune"}
    ).status_code == 201
    client.post(
        "/api/v1/reports",
        json={
            "gateway_id": "gateway-a",
            "minute": slots[2],
            "revision": 2,
            "requests": 1000,
            "errors5xx": 450,
        },
    )

    # Explicit cleanup of every complete minute in the current window.
    current_boundary = clock.now().replace(second=0, microsecond=0).strftime(
        "%Y-%m-%dT%H:%M:00Z"
    )
    prune = client.post(
        "/api/v1/maintenance/prune", json={"before_minute": current_boundary}
    )
    assert prune.status_code == 200
    assert prune.json()["deleted"] == 10
    assert prune.json()["mode"] == "explicit"

    review = client.get("/api/v1/reviews")
    body = review.json()
    assert [i["release_id"] for i in body["rechecks"]] == ["api-prune"]
    item = body["rechecks"][0]
    assert item["status"] == "error_ratio_exceeded"
    assert item["recomputed"]["total_errors"] == 540
    assert item["changes"][0]["new_revision"] == 2

    # Retention-policy prune with no body still works and reports zero now.
    retention_prune = client.post("/api/v1/maintenance/prune", json={})
    assert retention_prune.status_code == 200
    assert retention_prune.json()["mode"] == "retention"
    assert retention_prune.json()["deleted"] == 0

    # Invalid boundary payload is rejected.
    bad = client.post("/api/v1/maintenance/prune", json={"before_minute": "nope"})
    assert bad.status_code == 422
