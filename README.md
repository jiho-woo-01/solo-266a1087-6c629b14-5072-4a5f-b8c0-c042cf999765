# Release Clearance Service

FastAPI + SQLite service that gates releases: two gateways report per-minute
request and 5xx counts, and CI can only get a release credential once the last
**five complete minutes** are fully reported, contain traffic, and the
**combined** 5xx ratio across both gateways is within the configured limit.

## Rules implemented

- **Window** — on every application the service fixes the five most recent
  *complete* minutes (the current, partial minute is never counted). Late
  reports fill those same slots; waiting cannot slide the window.
- **Completeness** — every `(gateway, minute)` pair in the window must have a
  report, otherwise the application is refused (`missing_reports`).
- **Traffic** — the window must contain at least one request overall
  (`no_requests`).
- **Error budget** — `sum(5xx) / sum(requests)` across **both gateways**
  (aggregate, not per-gateway) must not exceed `MAX_ERROR_RATIO`
  (`error_ratio_exceeded`). Equality passes.
- **Revisions** — reports carry a monotonic `revision`; for each
  `(gateway, minute)` only a strictly higher revision replaces the stored one.
  The credential records exactly the highest revision per gateway/minute
  (sampled inside the same transaction that writes the credential).
- **Waiting** — `wait_seconds` lets CI wait for late reports. A zero wait
  returns immediately with `deferred`; the wait is capped at `MAX_WAIT_SECONDS`
  and ends as `timeout` when the budget is exhausted.
- **Idempotency** — one clearance per `release_id`, first grant wins atomically
  (SQLite `BEGIN IMMEDIATE`), including concurrent applications and multiple
  processes. Retries/replays receive the original credential (`outcome:
  existing`).
- **Persistence** — clearances (credential, window, totals and revisions) live
  in SQLite and are queryable by release id after a restart. The HMAC signing
  key is also stored, so credentials issued before a restart still verify.
- **Credential** — `rc1_<HMAC-SHA256(release_id|issued_at)>`; verify with
  `POST /api/v1/credentials/verify`.
- **Re-review basis** — every new credential additionally snapshots each
  `(gateway, minute)` of its issuance window (counts *and* revision) in the
  `review_basis` table, in the same transaction as the credential. A later
  accepted, in-retention higher revision updates that basis for **every**
  credential covering the shared minute, atomically with the report write.
  Re-review therefore works even after the live `reports` rows are pruned or
  the process restarts. Expired supplements (minutes past
  `REPORT_RETENTION_HOURS`) and unaccepted (equal/older) revisions never move
  the basis. Credentials issued before this feature have no basis and are
  reported separately as missing review data; their credentials still query
  and verify exactly as before.

## Run with Docker Compose

```bash
docker compose up --build -d
# API docs:   http://localhost:8000/docs
# health:     http://localhost:8000/healthz
```

The database lives in the `clearance-data` volume, so restarts keep decisions.

Configuration (environment variables, all optional):

| Variable | Default | Meaning |
|---|---|---|
| `CLEARANCE_DB_PATH` | `data/clearance.db` | SQLite file |
| `GATEWAY_IDS` | `gateway-a,gateway-b` | exactly two unique gateway ids |
| `WINDOW_MINUTES` | `5` | complete minutes evaluated |
| `MAX_ERROR_RATIO` | `0.05` | combined 5xx limit (`0.05` or `5%`) |
| `MAX_WAIT_SECONDS` | `90` | cap for `wait_seconds` |
| `POLL_INTERVAL_SECONDS` | `0.5` | re-check interval while waiting |
| `REPORT_RETENTION_HOURS` | `24` | prune reports older than this |
| `SQLITE_BUSY_TIMEOUT_MS` | `5000` | SQLite lock timeout |

## API examples

Submit a report for each gateway for each of the last five minutes. `minute`
must be an exact UTC minute boundary in the past:

```bash
curl -X POST http://localhost:8000/api/v1/reports \
  -H 'Content-Type: application/json' \
  -d '{"gateway_id":"gateway-a","minute":"2026-12-06T15:19:00Z","revision":1,"requests":1000,"errors5xx":10}'

curl -X POST http://localhost:8000/api/v1/reports \
  -H 'Content-Type: application/json' \
  -d '{"gateway_id":"gateway-b","minute":"2026-12-06T15:19:00Z","revision":1,"requests":1000,"errors5xx":10}'
```

Apply for clearance, optionally waiting for late reports:

```bash
curl -X POST http://localhost:8000/api/v1/clearances \
  -H 'Content-Type: application/json' \
  -d '{"release_id":"rel-2026-12-06.1","wait_seconds":30}'
```

Granted (`201`, or `200` on replay):

```json
{
  "granted": true,
  "outcome": "granted",
  "release_id": "rel-2026-12-06.1",
  "credential": "rc1_...",
  "window": {"start": "2026-12-06T15:19:00Z", "end": "2026-12-06T15:23:00Z", "minutes": 5},
  "total_requests": 10000,
  "total_errors": 100,
  "error_ratio": "0.01",
  "max_error_ratio": "0.05",
  "gateways": [
    {"gateway_id": "gateway-a", "revisions": {"2026-12-06T15:19:00Z": 1, "...": 1}},
    {"gateway_id": "gateway-b", "revisions": {"2026-12-06T15:19:00Z": 1, "...": 1}}
  ],
  "missing_reports": [],
  "reason": "ok",
  "detail": "all reports complete, requests observed and 5xx ratio within limit",
  "replayed": false
}
```

Refused (`409`) with `outcome` `deferred` (zero wait), `timeout` (wait
exhausted) or `denied` (no traffic / ratio exceeded), plus `reason` and
`missing_reports`.

Look up a decision (works after restart):

```bash
curl http://localhost:8000/api/v1/clearances/rel-2026-12-06.1
```

Verify a credential:

```bash
curl -X POST http://localhost:8000/api/v1/credentials/verify \
  -H 'Content-Type: application/json' \
  -d '{"release_id":"rel-2026-12-06.1","credential":"rc1_..."}'
# {"release_id":"rel-2026-12-06.1","valid":true}
```

Full runnable walkthrough (reports, grant, replay, lookup, verify):

```bash
python examples/e2e_demo.py http://localhost:8000
```

## Re-review after minute-report corrections

After gateways correct minute reports with higher revisions, the on-call
operator uses the review API to find **already granted** releases that must be
re-evaluated. Recomputation always uses the window and `MAX_ERROR_RATIO`
threshold **recorded on the credential at issuance** — the window never slides
and a later configuration change does not rewrite history.

```bash
curl http://localhost:8000/api/v1/reviews
```

`rechecks` contains every basis-backed credential whose recomputed window has
**zero total requests** (`status: "zero_requests"`) or whose combined 5xx ratio
is strictly above the issuance-time limit (`status:
"error_ratio_exceeded"`, equality still passes). Each item carries the
issuance and recomputed request/5xx totals and every changed
`(gateway, minute)` with its old/new revision **and** counts:

```json
{
  "generated_at": "2026-12-07T04:32:40.123456+00:00",
  "rechecks": [
    {
      "release_id": "review-demo-...-a",
      "credential": "rc1_...",
      "issued_at": "2026-12-07T04:32:20.123456+00:00",
      "window": {"start": "2026-12-07T04:27:00Z", "end": "2026-12-07T04:31:00Z", "minutes": 5},
      "max_error_ratio": "0.05",
      "status": "error_ratio_exceeded",
      "flagged": true,
      "issued": {"total_requests": 10000, "total_errors": 100, "error_ratio": "0.01"},
      "recomputed": {"total_requests": 10000, "total_errors": 540, "error_ratio": "0.054"},
      "changes": [
        {
          "gateway_id": "gateway-a",
          "minute": "2026-12-07T04:29:00Z",
          "old_revision": 1,
          "new_revision": 2,
          "old_requests": 1000, "old_errors": 10,
          "new_requests": 1000, "new_errors": 450
        }
      ],
      "basis_slots": 10,
      "expected_slots": 10
    }
  ],
  "missing_review_data": [
    {
      "release_id": "legacy-release",
      "credential": "rc1_...",
      "issued_at": "2026-12-01T09:00:00+00:00",
      "window": {"start": "2026-12-01T09:00:00Z", "end": "2026-12-01T09:04:00Z", "minutes": 5},
      "max_error_ratio": "0.05",
      "total_requests": 8000,
      "total_errors": 40,
      "error_ratio": "0.005",
      "reason": "review_basis_unavailable"
    }
  ],
  "summary": {"credentials": 3, "reviewed": 2, "rechecks": 2, "missing_review_data": 1}
}
```

Contract notes:

- **Per-credential basis** — a new credential starts from the counts of each
  window minute at issuance (`base_*`). Every later report with a strictly
  higher revision that is successfully booked **while the minute is still
  inside the retention horizon** is adopted (`rev_*`) into the basis of all
  credentials covering that minute. One corrected report minute can therefore
  update many credentials in one atomic transaction.
- **Cleanup and restart safe** — the review reads `review_basis`, not the
  prunable `reports` table. Deleting reports (retention prune or the
  maintenance endpoint below) and restarting the process do not change the
  list.
- **No effect from expired/stale data** — a late supplement for a minute older
  than the retention cutoff is booked and immediately pruned but never adopted
  into a basis; equal/older revisions are rejected by the report logic.
- **Atomicity and snapshot** — the report upsert, prune and all basis updates
  commit in one `BEGIN IMMEDIATE` transaction; any failure rolls the whole
  correction back. The list is built from one read transaction, so while a
  correction is being ingested the entire list reflects either the
  pre-commit or the post-commit state of that correction across all
  credentials.
- **Legacy credentials** — credentials issued before this feature was enabled
  have no basis rows and appear under `missing_review_data`; `GET
  /api/v1/clearances/{id}` and `POST /api/v1/credentials/verify` keep working
  for them unchanged.
- `GET /api/v1/reviews/{release_id}` returns the same recomputation for one
  release (`review_data_available: false` plus the legacy block for
  pre-feature credentials; `404` if no clearance exists).
- `GET /api/v1/reviews/rechecks` is an alias of the list endpoint.

A runnable walkthrough that grants two releases on one shared window, applies
a shared hot correction, lists the findings, prunes the reports, re-lists,
and then zeroes all slots to show the `zero_requests` condition:

```bash
python examples/review_demo.py http://localhost:8000
```

Ops cleanup endpoint used by that demo (and available to operators):

```bash
# Delete every report minute strictly before the given UTC minute boundary.
curl -X POST http://localhost:8000/api/v1/maintenance/prune \
  -H 'Content-Type: application/json' \
  -d '{"before_minute": "2026-12-07T04:32:00Z"}'
# {"deleted": 10, "mode": "explicit", "before_minute": "2026-12-07T04:32:00Z"}

# Omit the body to prune with the configured REPORT_RETENTION_HOURS policy.
curl -X POST http://localhost:8000/api/v1/maintenance/prune \
  -H 'Content-Type: application/json' -d '{}'
```

## Local development

```bash
python3 -m pip install -r requirements-dev.txt
pytest -q
uvicorn app.main:app --reload
```

## Layout

```
app/config.py    environment settings and validation
app/domain.py    minute windows, revisions, evaluation rules, basis record
app/db.py        SQLite schema, atomic report/clearance/basis writes, signing key
app/review.py    issuance-window/threshold re-computation and change diffs
app/service.py   waiting, atomic first-grant, credential signing, review list
app/api.py       HTTP schemas and endpoints (reports, clearances, reviews, prune)
app/main.py      app factory and /healthz
tests/           domain, service, API and re-review tests (concurrency/restart/cleanup)
examples/        runnable end-to-end and re-review demos
```
