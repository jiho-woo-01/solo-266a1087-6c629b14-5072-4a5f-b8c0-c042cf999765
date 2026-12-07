#!/usr/bin/env python3
"""Runnable end-to-end example for the release re-review API.

Walks the operator scenario from the feature request against a live service:

1. Seed five complete minutes of healthy reports for both gateways and grant
   **two** releases that share the same report minutes.
2. Correct one shared minute with a higher revision whose 5xx count pushes the
   combined ratio over the issuance-time 5% limit.
3. Call ``GET /api/v1/reviews`` and show both releases listed with their
   issuance vs recomputed totals and the changed gateway/minute/revisions.
4. Prune the minute reports through the maintenance endpoint and call the
   review API again: the findings survive report cleanup because each
   credential keeps its own review basis.
5. Correct every window slot to zero traffic with newer revisions and show
   the same releases now flagged as ``zero_requests``.
6. Verify the original credentials still validate.

Usage:
    python examples/review_demo.py [BASE_URL]

Defaults to http://127.0.0.1:8000, matching `docker compose up`.
The script uses run-unique revisions so it can be re-run against a persistent
database; release ids are unique per run as well.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

BASE_URL = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
GATEWAYS = ("gateway-a", "gateway-b")

# Run-unique revision base: every report in this run uses base + phase offset,
# so a re-run within the same minute still books strictly newer revisions.
REV_BASE = int(time.time()) % 1_000_000_000 + 10_000
REV_SEED = REV_BASE
REV_HOT = REV_BASE + 1
REV_ZERO = REV_BASE + 2

RUN_TAG = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
RELEASES = (f"review-demo-{RUN_TAG}-a", f"review-demo-{RUN_TAG}-b")

failures: list[str] = []


def check(condition: bool, message: str) -> None:
    print(f"  [{'PASS' if condition else 'FAIL'}] {message}")
    if not condition:
        failures.append(message)


def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        f"{BASE_URL}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def minute_str(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:00Z")


def print_review_list(body: dict, title: str) -> None:
    print(f"\n--- {title} ---")
    print(
        "summary:",
        json.dumps(body.get("summary", {}), sort_keys=True),
    )
    for item in body.get("rechecks", []):
        print(
            f"  recheck {item['release_id']}: status={item['status']} "
            f"issued={item['issued']['total_errors']}/{item['issued']['total_requests']} "
            f"({item['issued']['error_ratio']}) -> "
            f"recomputed={item['recomputed']['total_errors']}/"
            f"{item['recomputed']['total_requests']} ({item['recomputed']['error_ratio']})"
        )
        for change in item["changes"]:
            print(
                f"    change {change['gateway_id']} @ {change['minute']}: "
                f"rev {change['old_revision']} -> {change['new_revision']} "
                f"counts {change['old_errors']}/{change['old_requests']} -> "
                f"{change['new_errors']}/{change['new_requests']} (5xx/req)"
            )
    for legacy in body.get("missing_review_data", []):
        print(f"  missing-review-data: {legacy['release_id']} ({legacy['reason']})")


def main() -> int:
    current = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    window = [current - timedelta(minutes=offset) for offset in range(5, 0, -1)]
    slots = [minute_str(dt) for dt in window]
    middle_slot = slots[2]

    print(f"# re-review demo against {BASE_URL}")
    print(f"# run tag {RUN_TAG}; revisions seed/hot/zero = {REV_SEED}/{REV_HOT}/{REV_ZERO}")
    print(f"# issuance window: {slots[0]} .. {slots[-1]}")

    status, health = call("GET", "/healthz")
    print(f"GET /healthz -> {status} {health}")
    if status != 200:
        print("Service is not healthy; start it with `docker compose up --build`.")
        return 1

    # 1. Healthy baseline reports: 1000 requests / 10 5xx per gateway-minute,
    #    i.e. 10000 requests / 100 5xx combined = 1% (limit 5%).
    for gateway in GATEWAYS:
        for slot in slots:
            status, body = call(
                "POST",
                "/api/v1/reports",
                {
                    "gateway_id": gateway,
                    "minute": slot,
                    "revision": REV_SEED,
                    "requests": 1000,
                    "errors5xx": 10,
                },
            )
            if status != 202 or not body.get("accepted"):
                print(f"seed report {gateway} {slot} -> {status} {body}")

    # 2. Grant two releases on the SAME shared window.
    credentials: dict[str, str] = {}
    for release_id in RELEASES:
        status, body = call("POST", "/api/v1/clearances", {"release_id": release_id})
        print(f"POST /clearances {release_id} -> {status} outcome={body.get('outcome')}")
        check(status == 201 and body.get("granted"), f"{release_id} granted")
        credentials[release_id] = body.get("credential", "")

    for release_id, credential in credentials.items():
        status, body = call(
            "POST",
            "/api/v1/credentials/verify",
            {"release_id": release_id, "credential": credential},
        )
        check(status == 200 and body.get("valid") is True, f"credential of {release_id} verifies")

    # 3. Correct one shared minute: gateway-a @ middle slot now has 450 5xx
    #    instead of 10. Combined totals become 10000 requests / 540 5xx = 5.4%.
    status, body = call(
        "POST",
        "/api/v1/reports",
        {
            "gateway_id": "gateway-a",
            "minute": middle_slot,
            "revision": REV_HOT,
            "requests": 1000,
            "errors5xx": 450,
        },
    )
    print(f"\ncorrection {middle_slot} rev {REV_HOT} -> {status} {body}")
    check(status == 202 and body.get("accepted") is True, "hot correction accepted")

    status, review = call("GET", "/api/v1/reviews")
    print_review_list(review, "GET /api/v1/reviews after the hot correction")
    check(status == 200, "review list returns 200")
    recheck_ids = {item["release_id"] for item in review.get("rechecks", [])}
    check(set(RELEASES) <= recheck_ids, "both shared-window releases are listed for re-review")
    for item in review.get("rechecks", []):
        if item["release_id"] in RELEASES:
            check(item["status"] == "error_ratio_exceeded", f"{item['release_id']}: ratio exceeded")
            check(item["recomputed"]["total_errors"] == 540, f"{item['release_id']}: recomputed 540 5xx")
            changes = [c for c in item["changes"] if c["minute"] == middle_slot]
            check(len(changes) == 1 and changes[0]["new_revision"] == REV_HOT,
                  f"{item['release_id']}: one changed slot with new revision {REV_HOT}")

    # 4. Clean all reports strictly before the current in-progress minute,
    #    which removes every row of the demo window (10 gateway/minute rows).
    status, pruned = call(
        "POST", "/api/v1/maintenance/prune", {"before_minute": minute_str(current)}
    )
    print(f"\nPOST /maintenance/prune before={minute_str(current)} -> {status} {pruned}")
    check(status == 200 and pruned.get("deleted") == 10, "all 10 window report rows pruned")

    status, review_after_prune = call("GET", "/api/v1/reviews")
    print_review_list(review_after_prune, "GET /api/v1/reviews after report cleanup")
    still_flagged = {item["release_id"] for item in review_after_prune.get("rechecks", [])}
    check(set(RELEASES) <= still_flagged, "findings survive report cleanup (basis snapshot)")
    for item in review_after_prune.get("rechecks", []):
        if item["release_id"] in RELEASES:
            check(item["recomputed"]["total_errors"] == 540,
                  f"{item['release_id']}: cleanup did not change recomputed totals")

    # 5. Correct every slot to zero traffic with newer revisions. The basis
    #    adopts them (minutes are still inside retention) and both releases
    #    move to the zero-requests condition.
    for gateway in GATEWAYS:
        for slot in slots:
            status, body = call(
                "POST",
                "/api/v1/reports",
                {
                    "gateway_id": gateway,
                    "minute": slot,
                    "revision": REV_ZERO,
                    "requests": 0,
                    "errors5xx": 0,
                },
            )
            if status != 202 or not body.get("accepted"):
                print(f"zero correction {gateway} {slot} -> {status} {body}")

    status, zero_review = call("GET", "/api/v1/reviews")
    print_review_list(zero_review, "GET /api/v1/reviews after zero-traffic corrections")
    for item in zero_review.get("rechecks", []):
        if item["release_id"] in RELEASES:
            check(item["status"] == "zero_requests", f"{item['release_id']}: zero requests flagged")
            check(item["recomputed"]["total_requests"] == 0,
                  f"{item['release_id']}: recomputed total requests is zero")
            check(len(item["changes"]) == 10,
                  f"{item['release_id']}: all 10 slots show revision changes")

    print(f"\nmissing_review_data entries: {len(zero_review.get('missing_review_data', []))}")
    if failures:
        print(f"\nDEMO FAILED: {len(failures)} check(s) failed:")
        for message in failures:
            print(f"  - {message}")
        return 1
    print("\nDEMO OK: shared-minute correction, cleanup survival and zero-traffic "
          "re-review all behaved as specified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
