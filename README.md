# SFG Automation (Rust)

A Rust port of `pre_data` (Python), built to use less memory. It does the same work and
gives the same results:

- **Same port and routes:** `8090`, with `GET /`, `GET /{table}?limit=&offset=`, `GET /load-splits`,
  `GET /ed-prod/sums`, and `GET|POST /api/scheduler/sfg-sync`, with the same `x-api-key` auth
  (503 if not set on the server, 401 for a bad key, 409 if a sync is already running).
- **Same sync:** the same endpoints are pulled in the same order into the same `sfg.*` tables,
  and `sfg.sync_log` and `sfg.json_cache` get the same rows. It writes the same `data/*.json`,
  `data/*.csv`, `tables_manifest.json`, `dashboard_data.json` and `dashboard.html`.
- **2-day history:** every data table has a `synced_at` column (one timestamp per sync run).
  A sync appends its rows with `COPY` and then deletes rows older than 2 days. Tables are not
  emptied any more. Columns are only ever added, never dropped.
- **`GET /{table}`** returns the latest sync's rows (each with its `synced_at`). Add
  `&time=2026-12-12T07:10` (no offset = IST) for the latest sync at or before that time,
  within the last 2 days; 404 if there is none. The Oracle queries emp_punch_hist and
  emp_allocation_hist are not synced, and their tables are dropped.
- **Same environment variables** (see `.env.example`): `DATABASE_URL`, `SFG_TOKEN`
  (or `super-auth-token` in `.env`), `SFG_SYNC_API_KEY`, `GOOGLE_SERVICE_ACCOUNT_EMAIL` and
  `GOOGLE_PRIVATE_KEY`.

## Why it uses less memory
- One process on one thread. Python started 12 interpreter processes for every sync.
- JSON is never held whole: responses stream to disk, files are parsed as a stream (one row in
  memory at a time), written row by row to CSV and streamed into Postgres `COPY`.
- After each step freed memory is returned to the OS (`malloc_trim`), so idle RSS drops back.
- `GET /{table}` streams rows from Postgres to the client instead of building the whole page
  in memory.

## Run
```bash
cargo build --release
./target/release/pre_rust          # API on 0.0.0.0:8090
./target/release/pre_rust sync     # one full sync, prints the result (like refresh.py)
./target/release/pre_rust build    # CSVs + manifest + dashboard from data/*.json only
```
Run it from the folder that holds `audit-report.csv` and `.env`.

## Docker
`docker compose up -d`. It uses the same container name (`sfg-automation`) and port, so
Ofelia's `sfg-sync.sh` and other services need no change. Memory limit: 128m (it was 2g).

## Known differences from Python
- In CSVs, columns that appear only in later rows now come in first-seen order. Python's
  order for them was random on each run.
- In `GET /sync_log`, `GET /json_cache` and the `synced_at` field, timestamps use Postgres's
  ISO format. `GET /` matches Python's format exactly.
- Data rows carry an extra `synced_at` field.
- FastAPI's `/docs`, `/redoc` and `/openapi.json` pages don't exist.
- Every HTTP pull uses a 120s read timeout. Python used 30, 60, 90 or 120s per script.
- No TLS to Postgres, which is fine on the docker network.
