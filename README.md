# Airflow ADBC vs traditional hooks — transfer benchmark

This repo times moving one million Postgres rows through Airflow three ways:
stock `GenericTransfer` (the built-in transfer operator), two local Arrow
helpers, and a native Postgres COPY→COPY reference. Same SQL, same row count,
same machine; medians over five measured runs after one warmup.

**ADBC** is Apache Arrow Database Connectivity — a columnar driver API that
moves data as Arrow batches instead of row tuples. Airflow’s stock path still
uses `GenericTransfer` → `get_records` → `insert_rows`; ADBC only helps when
the connection (and write path) actually uses Arrow.

**Headline (Airflow 3.4.1, arrow provider 0.2.0):** Arrow end-to-end — read and
write as Arrow batches (`CapabilityGenericTransfer`) — is **2.79×** faster than
the best stock `GenericTransfer`. That best stock baseline is now **ADBC**
(median 8.60 s), not libpq, because `AdbcHook.insert_rows` defaults to bulk
ingest (`adbc_ingest`) since
[apache/airflow#76363](https://github.com/apache/airflow/pull/76363). Arrow
end-to-end (3.09 s) is within noise of native COPY→COPY (3.12 s). Full tables:
[BENCHMARK.md](BENCHMARK.md).

![Transfer compare — all paths including ODBC](docs/images/transfer_compare.png)

![Transfer compare — ODBC omitted for scale](docs/images/transfer_compare_no_odbc.png)

### TL;DR

Postgres↔Postgres, N=1,000,000, median of n=5 (warmup excluded), one session
on a 4 vCPU / 16 GiB cloud VM (2026-12-30). After each run, row counts and a
payload checksum matched the source table.

| Path | Median (s) | Min–max (s) | What it does |
| --- | ---: | ---: | --- |
| stock GenericTransfer (ODBC) | 81.12 | 78.66–83.67 | rows out, rows in |
| stock GenericTransfer (libpq) | 18.87 | 17.87–20.48 | rows out, rows in |
| stock GenericTransfer (ADBC) | **8.60** | 7.95–8.76 | rows out, **bulk ingest** in (best stock) |
| Arrow write only (`AdbcArrowTransfer`) | 4.01 | 3.94–4.11 | local helper; write destination as Arrow |
| Arrow end-to-end (`CapabilityGenericTransfer`) | **3.09** | 3.07–3.29 | local helper; read and write as Arrow batches |
| Postgres COPY→COPY (`PostgresCopyTransfer`) | 3.12 | 2.94–3.47 | local helper; native `COPY` out → in |

Speedups vs best stock (ADBC 8.60 s): Arrow end-to-end **2.79×**, COPY **2.75×**;
vs libpq, Arrow end-to-end **6.11×**. Older Nov 2026 numbers (Airflow 3.3.2 /
arrow 0.1.1, before bulk ingest) are archived under
`include/results/archive/2026-11-03-airflow-3.3.2/` — do not mix them with
these.

Personal demo; the Arrow helpers and COPY operator are **not** upstream Airflow.

## Quick start

```bash
git clone https://github.com/aoelvp94/airflow-adbc-vs-odbc-bench.git
cd airflow-adbc-vs-odbc-bench
just up              # .env + local Fernet/JWT keys, build, start, connections
just bench-transfer  # warmup + 5 measured runs → median summary JSON
just charts          # regenerate docs/images/*.png from that summary
```

UI: http://localhost:8080 (SimpleAuthManager — all users are admins). Full
hook + operator suite once: `just bench`. Unit tests:
`just test` (needs host `pytest`; `PYTHONPATH=include`).

Requires Docker Compose and ~4 GiB RAM. `just setup` creates `.env` from
`.env.example` and runs `scripts/generate_env_keys.sh` so Fernet/JWT/API
secrets are local random values, never committed.

## What changed since the Nov 2026 runs

1. **Airflow 3.4.1** and current providers (arrow **0.2.0**, common.sql 3.2.0,
   postgres 7.1.2, odbc 4.13.2, standard 1.22.1). ADBC drivers **1.13.0**,
   DuckDB **2.0.1**, Postgres **18.7**.
2. **Stock ADBC got faster.** Arrow provider 0.2.0 made
   `AdbcHook.insert_rows` use `adbc_ingest` by default (#76363). The old
   path built Arrow batches and then bound them like rows with
   `executemany`. Stock `GenericTransfer` still **extracts** with
   `get_records` (Python rows), so the source side stays row-oriented; only
   the dest write is bulk. That is why stock ADBC (~8.6 s) beat stock libpq
   (~18.9 s) here, and why the headline vs best stock dropped from the old
   **11.35×** (vs stock ADBC before bulk ingest) to **2.79×**.
3. **Headline uses the best stock baseline** among libpq / ADBC / ODBC —
   previously the showcase ratio compared against stock ADBC only while
   ignoring the faster libpq path. Today ADBC *is* the best stock path.
4. **Native COPY reference.** `PostgresCopyTransfer` streams
   `COPY (sql) TO STDOUT` into `COPY table FROM STDIN` (psycopg3-aware).
   Same-engine direction discussed in apache/airflow#77606 / #77978.
5. **Repeated runs.** One warmup + n=5 measured; medians and min–max; data
   validated. Charts from measured JSON only (`just charts`).

## Why the numbers look like this (one sentence each)

- **Old `insert_rows` on AdbcHook** built batches then bound rows with
  `executemany`; bulk ingest skips that second pass.
- **Streaming batches** keep peak memory tied to batch size, not table size.
- **With Postgres**, row↔Arrow conversion moves into the ADBC driver; it does
  not disappear.
- **ODBC** is mostly row-oriented (even when a driver can carry columnar
  data); here it is the slow stock reference (~81 s).
- **Airflow `replace`** means row upsert; **ADBC ingest `mode="replace"`**
  recreates the table — different words, different semantics.
- **Type mapping needs care** (e.g. opaque Arrow decimal/string into Postgres
  `numeric` — see [apache/arrow-adbc#5183](https://github.com/apache/arrow-adbc/issues/5183)).
  Stock ADBC/ODBC `GenericTransfer` dests in this demo keep `price` as
  `float8` for that reason; verify still CAST-compares to `bench_source`.

## Protocol matrix

Same Postgres 18 engine; vary the client protocol.

| Protocol | Client | Airflow hook | Shape |
| --- | --- | --- | --- |
| libpq | psycopg3 (provider 7.x) | `PostgresHook` | rows |
| ODBC | unixODBC + psqlODBC | `OdbcHook` | rows |
| ADBC | `adbc-driver-postgresql` | `AdbcHook` | Arrow |

## Local vs stock

| Piece | Upstream? | Role |
| --- | --- | --- |
| stock `GenericTransfer` | yes (`common.sql`) | `get_records` → `insert_rows` |
| Arrow write only (`AdbcArrowTransfer`) | **no** (this repo) | write destination with `adbc_ingest` |
| Arrow end-to-end (`CapabilityGenericTransfer`) | **no** (this repo) | read and write Arrow batches when both ends support it |
| Postgres COPY→COPY (`PostgresCopyTransfer`) | **no** (this repo) | `COPY` OUT→IN reference |

## AIP-132 (brief)

[AIP-132](https://cwiki.apache.org/confluence/spaces/AIRFLOW/pages/467436039)
is an Airflow Improvement Proposal for one transfer operator on hook contracts
instead of dozens of source/destination pair operators. Tracking:
[#78293](https://github.com/apache/airflow/issues/78293) (phase 1, files),
[#78294](https://github.com/apache/airflow/issues/78294) (phase 2, records→file),
[#78295](https://github.com/apache/airflow/issues/78295) (phase 3, cleanup /
file→DB). The draft native route for same-engine Postgres is `copy_to`
(COPY OUT→IN), not a new Arrow `GenericTransfer`. Arrow batches appear as the
proposed record shape for tabular sources on the worker path. This repo’s
Arrow end-to-end helper is a local prototype for the DB↔DB Arrow discussion —
useful measurements, not the AIP implementation.

## Background reading

- [Airflow already had AdbcHook. It just wasn't using bulk ingest](https://aoelvp94.github.io/blog/airflow-already-had-adbchook/)
- [What the benchmarks actually say, and what's still open upstream](https://aoelvp94.github.io/blog/what-the-benchmarks-actually-say/)

## Stack

- Apache Airflow **3.4.1** (`apache/airflow:3.4.1-python3.12`), LocalExecutor
- PostgreSQL **18.7** (`postgres:18`)
- Providers: arrow **0.2.0**, postgres **7.1.2**, common.sql **3.2.0**,
  odbc **4.13.2**, standard **1.22.1**
- ADBC drivers **1.13.0**, DuckDB **2.0.1**, PyArrow **25.0.1**

## Project structure

```
dags/                 # hook + operator benchmark DAGs
include/operators/    # Arrow write only, Arrow end-to-end, COPY helpers
include/adapters/     # Adbc / DuckDB wrappers used by the Arrow helpers
include/protocols/    # RecordBatchReadable / RecordBatchWritable
include/results/      # live JSON (gitignored); archive/ holds Nov 2026 write-up
docs/images/          # charts from measured summary
docs/results/         # committed median summary + run JSONL for this session
scripts/bench/        # run_repeated.py, plot_results.py
justfile              # up / bench-transfer / charts / test
BENCHMARK.md          # measured tables + hardware
```

## License

Apache License 2.0. See [LICENSE](LICENSE).

## Contributing

Personal demonstration. For Airflow changes, contribute to
[apache/airflow](https://github.com/apache/airflow).

## Author

@aoelvp94
