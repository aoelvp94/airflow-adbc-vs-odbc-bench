# Benchmark results — Airflow 3.4.1 (2026-12-30)

Measured on this repo’s compose stack in **one session** on one machine.
Numbers are copied from `docs/results/bench_capability_transfer_summary.json`
(produced by `scripts/bench/run_repeated.py`). Never hand-edited.

Nov 2026 / Airflow 3.3.2 / arrow 0.1.1 results (before AdbcHook bulk ingest)
live only under
[`include/results/archive/2026-11-03-airflow-3.3.2/`](include/results/archive/2026-11-03-airflow-3.3.2/)
— do not mix them with the tables below.

## Hardware / VM

| Item | Value |
| --- | --- |
| Host | 4 vCPU / ~16 GiB cloud VM, Linux 6.12.120+ x86_64 |
| CPU | 4 vCPU, Intel Xeon (1 thread per core) |
| Memory | ~16 GiB |
| Date (UTC) | 2026-12-30 |
| Session env | `docs/results/session_env.txt` |

## Software

| Item | Value |
| --- | --- |
| N (`BENCH_ROW_COUNT`) | **1,000,000** |
| Warmup / measured | 1 / **5** |
| Airflow | 3.4.1 (`apache/airflow:3.4.1-python3.12`), LocalExecutor |
| PostgreSQL | 18.7 (`postgres:18`) |
| Arrow provider / AdbcHook | `apache-airflow-providers-apache-arrow` **0.2.0** (`adbc_ingest` default in `insert_rows`, #76363) |
| common.sql | 3.2.0 (`GenericTransfer`) |
| postgres provider | 7.1.2 (psycopg3) |
| odbc provider | 4.13.2 |
| standard provider | 1.22.1 |
| ADBC PostgreSQL driver | 1.13.0 |
| PyArrow | 25.0.1 |
| DuckDB | 2.0.1 |
| ODBC | unixODBC + psqlODBC (`PostgreSQL Unicode`) via `postgres_odbc` |

Timed operator tasks ran **serially** on LocalExecutor. Durations are Airflow
`TaskInstance.duration`. Post-load verify: `COUNT(*)=N` and ordered payload
digest vs `bench_source` (PASS on every measured run).

---

## 1. Transfer compare (primary)

DAG: `bench_capability_transfer`. Driver: `just bench-transfer` →
`docs/results/bench_capability_transfer_summary.json` +
`docs/results/bench_capability_transfer_runs.jsonl`.

| Path | Median (s) | Min (s) | Max (s) | Mean (s) | Stdev (s) | Samples |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| stock GenericTransfer (ODBC) | 81.124 | 78.659 | 83.670 | 81.249 | 2.250 | 83.348, 83.670, 79.443, 81.124, 78.659 |
| stock GenericTransfer (libpq) | 18.869 | 17.869 | 20.476 | 19.151 | 1.130 | 18.376, 20.476, 18.869, 17.869, 20.167 |
| stock GenericTransfer (ADBC) | **8.601** | 7.954 | 8.758 | 8.458 | 0.331 | 8.758, 8.299, 8.679, 7.954, 8.601 |
| Arrow write only (`AdbcArrowTransfer`) | 4.010 | 3.943 | 4.108 | 4.021 | 0.075 | 4.089, 4.010, 4.108, 3.957, 3.943 |
| Arrow end-to-end (`CapabilityGenericTransfer`) | **3.088** | 3.074 | 3.292 | 3.140 | 0.094 | 3.170, 3.074, 3.076, 3.292, 3.088 |
| Postgres COPY→COPY (`PostgresCopyTransfer`) | 3.124 | 2.935 | 3.469 | 3.138 | 0.205 | 3.124, 3.469, 2.935, 3.010, 3.152 |

### Headline ratios (medians)

| Comparison | Ratio |
| --- | ---: |
| Arrow end-to-end vs **best stock** (ADBC) | **2.79×** |
| Arrow end-to-end vs stock libpq | 6.11× |
| Arrow end-to-end vs stock ADBC | 2.79× |
| COPY vs best stock (ADBC) | 2.75× |

Best stock baseline = min(libpq, ADBC, ODBC) = **ADBC**. Charts:
[`docs/images/transfer_compare.png`](docs/images/transfer_compare.png),
[`docs/images/transfer_compare_no_odbc.png`](docs/images/transfer_compare_no_odbc.png).

### What each path measures

| Path | Extract | Dest write |
| --- | --- | --- |
| stock GenericTransfer (libpq / ODBC / ADBC) | `get_records` (Python rows) | `insert_rows` (ADBC → bulk `adbc_ingest` since 0.2.0) |
| Arrow write only (`AdbcArrowTransfer`) | Arrow table / batches | `adbc_ingest` |
| Arrow end-to-end (`CapabilityGenericTransfer`) | `get_record_batches` when both ends support it | `insert_record_batches` → `adbc_ingest` |
| Postgres COPY→COPY (`PostgresCopyTransfer`) | `COPY (sql) TO STDOUT` | `COPY table FROM STDIN` |

Stock ADBC/ODBC GenericTransfer dest tables store `price` as `float8` (ODBC
cannot bind float into NUMERIC; ADBC ingest of opaque Arrow decimal/string into
Postgres `numeric` needs care — arrow-adbc#5183). Verify CAST-compares to
`bench_source`.

---

## 2. What changed vs the archived Nov 2026 run

| | Nov 2026 (archived) | This session |
| --- | --- | --- |
| Airflow | 3.3.2 | 3.4.1 |
| Arrow provider | 0.1.1 | **0.2.0** (bulk ingest) |
| stock GenericTransfer (ADBC) | ~28–31 s (`executemany`-style) | **~8.6 s** (bulk ingest) |
| stock GenericTransfer (libpq) | ~14.3 s | ~18.9 s |
| Arrow end-to-end | ~2.8 s | ~3.1 s |
| Headline vs best stock | 11.35× vs stock ADBC only (libpq was faster but unused in the ratio) | **2.79×** vs stock ADBC (now the true best stock) |
| COPY reference | absent | ~3.1 s |
| Repetitions | n=1 | warmup + **n=5** |

Arrow end-to-end wall time is similar; the stock ADBC baseline moved. That is
the story.

Open upstream note: apache/airflow#76921 discusses column-order bugs in
AdbcHook bulk ingest — watch that if you rely on stock `insert_rows` with
explicit column lists.

---

## 3. Full suite (single pass, same session)

`just bench` / `./scripts/run_bench.sh` — **n=1** each. Authoritative
repeated measurement remains section 1. JSON under `include/results/`
(gitignored); key tables copied here.

### Hook-level (Postgres)

| Workload | Traditional | ADBC | Speedup |
| --- | ---: | ---: | ---: |
| Bulk insert | 23.806 s (`insert_rows`) | 2.015 s (`adbc_ingest`) | 11.82× |
| Bulk select | 1.316 s (`fetchall`) | 0.757 s (Arrow table) | 1.74× |
| Hook ETL (+10% discount) | 25.810 s | 3.486 s | 7.40× |

### Stock operator matrix (`bench_sql_operators`)

| Operator | PostgresHook | OdbcHook | AdbcHook | Arrow-aware |
| --- | ---: | ---: | ---: | --- |
| `SQLExecuteQueryOperator` | 2.875 s | 2.870 s | 2.931 s | n/a (server `INSERT…SELECT`) |
| `SQLInsertRowsOperator` | 14.391 s | 69.152 s | **5.066 s** | none (stock; ADBC uses bulk ingest) |
| `SQLBulkLoadOperator` | 1.802 s (`COPY`) | N/A | N/A | n/a |
| `GenericTransfer` | 18.254 s | 81.642 s | **8.096 s** | Arrow end-to-end 3.002 s; Arrow write only 3.819–4.787 s |

### DuckDB multi-engine (`bench_capability_duckdb`)

| Path | Time |
| --- | ---: |
| DuckDB → DuckDB (columnar) | 0.542 s |
| DuckDB → Postgres Adbc | 2.602 s |
| Postgres Adbc → DuckDB | 1.222 s |

### File engines (same session)

| Workload | Traditional | ADBC | Speedup |
| --- | ---: | ---: | ---: |
| DuckDB insert (file) | 427.291 s (`executemany`) | 0.325 s (Arrow ingest) | 1316.65× |
| DuckDB select (file) | 0.875 s | 0.252 s | 3.48× |
| SQLite insert (file) | 1.034 s | 0.852 s | 1.21× |
| SQLite select (file) | 1.260 s | 0.479 s | 2.63× |

---

## How to reproduce

```bash
just up
just bench-transfer          # warmup=1, repeats=5
just charts                  # host matplotlib
# optional one-shot suite:
just bench
```

Or without just:

```bash
cp .env.example .env && ./scripts/generate_env_keys.sh
docker compose up -d --build
./scripts/wait_for_airflow.sh && ./scripts/setup_connections.sh
python3 scripts/bench/run_repeated.py --warmup 1 --repeats 5
python3 scripts/bench/plot_results.py
```

### VM note (this host)

On this cloud VM, Ubuntu’s **iptables-legacy FORWARD policy was DROP** while
Docker programmed iptables-nft. Container-to-container TCP on the compose
bridge timed out. Host fix (not a DAG change):

```bash
sudo iptables-legacy -P FORWARD ACCEPT
sudo sysctl -w net.bridge.bridge-nf-call-iptables=0
```
