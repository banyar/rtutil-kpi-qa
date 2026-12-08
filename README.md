# rtutil-kpi-qa

Web UI (plus a small CLI) for QA-testing `rtutil kpi process` (rtutil-cli branch `kpi-dev-up`).
The KPI calculation in `internal/engine` is a DB-free port of rtutil's `CalculateKPI`. Against the
local RT DB it produced the same rows as rtutil itself, column for column (30/30 rows, 2026-11-30 15:10–15:17 Yangon).

Covers the "before QA" list in `RTUTIL_KPI_QA_PLAN.md` §2:

| # | Item | Where |
|---|---|---|
| 1 | Separate QA table | Writes are refused unless the table is `KPI_DEST_TABLE` or its name contains `QA`. |
| 2 | Ticket IDs | *Batch run → Ticket IDs*, *Ticket inspector*, CLI `--ticket-id` |
| 3 | Dry run + CSV/JSON | *Dry run* checkbox, Download CSV/JSON, CLI `--dry-run --format csv\|json` |
| 4 | Summary + exit code | `status=… tickets=… inserted=… duplicate=… failed=… exit=…`; 1062 counted as duplicate, other insert errors as failed |
| 5 | Crash safety | Per-ticket `recover`; places where prod would nil-deref are reported as **ProdPanic** warnings instead |
| 6 | Workers | Bounded pool (1–32), DB pool capped at 40 connections |
| 7 | Unit tests | `go test ./internal/engine` (Batch B cases, no DB) |

## Run

```bash
cp .env.example .env     # edit DB settings
make run                 # http://127.0.0.1:8787
```

CLI (same engine, exit code 1 on insert failures / ticket errors):

```bash
./kpi-qa run --ticket-id 2851502,2851503 --dry-run --format csv
./kpi-qa run --from "2026-11-30 15:00:00" --to "2026-11-30 15:59:59" --workers 8 --dest KPITracking_QA
```

## Config (.env)

| Var | Default | |
|---|---|---|
| `MYSQL_DB_HOST/PORT/USERNAME/PASSWORD/DATABASE` | 127.0.0.1 / 3306 / root / – / rt5 | RT database |
| `KPI_DB_*` | same as RT | KPI destination database |
| `KPI_DEST_TABLE` | `KPITrackingUpdate` | |
| `RT_REST_URL` | `http://127.0.0.1:8084` | RT used by the *Test tickets* tab; must be 127.0.0.1 / localhost |
| `RT_REST_TOKEN` | | RT auth token (RT → Settings → Auth Tokens); the tab is disabled without it |
| `KPI_CF_IDS` | resolved by name | the 5 attribute CFs (`Service Group`, `Root Cause`, …) |
| `KPI_LOOKUP_FIELDS` | CF IDs + `Status,Queue` | |
| `KPI_SHOW_CF` | all CF IDs | |
| `RT_TIMEZONE` | `Asia/Yangon` | from/to are entered in this zone |
| `KPI_WORKERS` | 4 | |
| `LISTEN` | `127.0.0.1:8787` | |

All three KPI settings can also be changed per session in the *KPI config* tab.

## Differences from rtutil (intentional)

- Transaction groups (2 s rule) are computed in Go, not with the MySQL `@g` variable (plan §4.6).
- `--lookup` is a whitelist, not SQL concatenation (A7). Bad from/to formats fail instead of running with zero time (A8).
- Disabled CFs in `customfieldlist` are loaded and flagged instead of silently dropped (§4.2).
- B12 (initial status always `new`) is **fixed by default**: the starting Status comes from the first
  Status transaction, as Queue already does. Untick *Fix initial status* in the KPI config tab, or set
  `KPI_FIX_INITIAL_STATUS=0`, to reproduce prod.
- Nothing else in the calculation was changed. B13 (disabled queue → empty name) is reproduced on purpose
  so QA can see it.
