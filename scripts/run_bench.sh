#!/bin/bash
set -e

CONTAINER_ID=$(docker compose ps -q airflow-apiserver)
if [ -z "$CONTAINER_ID" ]; then
    CONTAINER_ID=$(docker compose ps -q airflow-webserver)
fi

if [ -z "$CONTAINER_ID" ]; then
    echo "Airflow api-server container not found. Run 'docker compose up -d' first."
    exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
if [ -f "$REPO_ROOT/.env" ]; then
    set -a
    # shellcheck disable=SC1091
    . "$REPO_ROOT/.env"
    set +a
fi

echo "Starting ADBC vs Traditional Hooks Benchmark"
echo "================================================"
echo "BENCH_ROW_COUNT=${BENCH_ROW_COUNT:-1000000} (from .env / compose default 1000000)"
echo "Reproduce: cp .env.example .env && docker compose up -d --build && ./scripts/wait_for_airflow.sh && ./scripts/setup_connections.sh && ./scripts/run_bench.sh"
echo ""

# Harder default N (1e6) can take well over 5 minutes per DAG on a laptop/VM.
MAX_WAIT="${BENCH_DAG_TIMEOUT_SEC:-1800}"

# Quiet CLI: Airflow prints plugin INFO / urllib3 warnings on stdout.
airflow_cli() {
    docker exec \
        -e PYTHONWARNINGS=ignore \
        -e AIRFLOW__LOGGING__LOGGING_LEVEL=ERROR \
        "$CONTAINER_ID" \
        airflow "$@"
}

parse_run_id() {
    # AF 2.11 --output json is a one-element array with dag_run_id.
    # AF 3 may emit an object with run_id / dag_run_id.
    jq -r '
        (if type == "array" then .[0] else . end) as $r
        | ($r.dag_run_id // $r.run_id // empty)
    '
}

# Function to trigger DAG and wait
trigger_and_wait() {
    local dag_id=$1
    local dag_name=$2
    
    echo "Running $dag_name..."
    
    # Trigger DAG
    local trigger_json
    trigger_json=$(airflow_cli dags trigger "$dag_id" --output json)
    run_id=$(printf '%s\n' "$trigger_json" | grep -E '^[\[{]' | parse_run_id)
    
    if [ -z "$run_id" ]; then
        echo "Failed to trigger $dag_id"
        printf '%s\n' "$trigger_json" | tail -20
        return 1
    fi
    
    echo "   Run ID: $run_id"
    echo "   Waiting for completion (timeout ${MAX_WAIT}s)..."
    
    elapsed=0
    while [ $elapsed -lt "$MAX_WAIT" ]; do
        # Airflow 3: `dags state DAG_ID RUN_ID`. AF 2.11 took execution_date and
        # `list-runs -d`; AF 3 list-runs wants a positional dag_id.
        state=$(
            airflow_cli dags state "$dag_id" "$run_id" 2>/dev/null \
                | grep -E '^(queued|running|success|failed|up_for_retry|up_for_reschedule|restarting)$' \
                | tail -1
        )
        if [ -z "$state" ]; then
            state=$(
                airflow_cli dags list-runs -o json "$dag_id" 2>/dev/null \
                    | grep -E '^[\[{]' \
                    | jq -r --arg id "$run_id" '
                        (if type == "array" then . else [.] end)[]
                        | select((.run_id // .dag_run_id) == $id)
                        | .state
                      ' \
                    | head -1
            )
        fi
        state=${state:-running}
        
        if [ "$state" = "success" ]; then
            echo "   Completed successfully"
            return 0
        elif [ "$state" = "failed" ]; then
            echo "   Failed"
            return 1
        fi
        
        sleep 5
        elapsed=$((elapsed + 5))
        printf "."
    done
    
    echo ""
    echo "   Timeout waiting for completion after ${MAX_WAIT}s"
    return 1
}

# Unpause DAGs
echo "Unpausing DAGs..."
airflow_cli dags unpause bench_bulk_insert
airflow_cli dags unpause bench_bulk_select
airflow_cli dags unpause bench_transfer
airflow_cli dags unpause bench_sql_operators
airflow_cli dags unpause bench_capability_transfer
airflow_cli dags unpause bench_capability_duckdb
airflow_cli dags unpause bench_duckdb
airflow_cli dags unpause bench_sqlite
echo ""

failures=0

# Run benchmarks; continue so later DAGs still produce JSON if one fails.
trigger_and_wait "bench_bulk_insert" "Bulk Insert Benchmark (hook, Postgres)" || failures=$((failures + 1))
echo ""

trigger_and_wait "bench_bulk_select" "Bulk Select Benchmark (hook, Postgres)" || failures=$((failures + 1))
echo ""

trigger_and_wait "bench_transfer" "Transfer Benchmark (hook ETL, Postgres)" || failures=$((failures + 1))
echo ""

trigger_and_wait "bench_sql_operators" "SQL+transfer operators (SQLExecuteQuery, SQLInsertRows, SQLBulkLoad, GenericTransfer, AdbcArrowTransfer, CapabilityGenericTransfer; postgres/odbc/adbc)" || failures=$((failures + 1))
echo ""

trigger_and_wait "bench_capability_transfer" "AIP Phase-2 capability transfer (stock GT row path vs both-ends RecordBatch vs AdbcArrowTransfer)" || failures=$((failures + 1))
echo ""

trigger_and_wait "bench_capability_duckdb" "AIP Phase-2 multi-engine (DuckDB <-> DuckDB, DuckDB <-> Postgres RecordBatch)" || failures=$((failures + 1))
echo ""

trigger_and_wait "bench_duckdb" "DuckDB file-backed (duckdb API vs ADBC)" || failures=$((failures + 1))
echo ""

trigger_and_wait "bench_sqlite" "SQLite file-backed (sqlite3 vs ADBC)" || failures=$((failures + 1))
echo ""

# Display results
echo "================================================"
echo "BENCHMARK RESULTS"
echo "================================================"
echo ""

print_pair() {
    local file=$1
    local title=$2
    if [ -f "$file" ]; then
        local rows
        rows=$(jq -r '.traditional.rows_processed // .adbc.rows_processed // "?"' "$file")
        echo "--- $title ($rows rows) ---"
        jq -r '
            "Traditional: \(.traditional.duration_seconds)s  \(.traditional.rows_per_second) rows/s",
            "ADBC:        \(.adbc.duration_seconds)s  \(.adbc.rows_per_second) rows/s",
            "Speedup:     \(.speedup)x"
        ' "$file"
        echo ""
    fi
}

echo "### Hook-level (PythonOperator; not an Airflow transfer operator)"
print_pair "include/results/bench_bulk_insert.json" "Bulk Insert (hook, Postgres)"
print_pair "include/results/bench_bulk_select.json" "Bulk Select (hook, Postgres)"
print_pair "include/results/bench_transfer.json" "Hook ETL (Python callable + 10% discount; not 1:1 vs GenericTransfer)"

echo "### Operator-level matrix (stock common.sql vs ODBC vs ADBC/Arrow)"
if [ -f include/results/bench_operator_matrix.json ]; then
    jq -r '
        def fmt:
          if .skipped then "skipped (\(.reason))"
          else "\(.duration_seconds)s  \(.rows_per_second) rows/s"
          end;
        "SQLExecuteQueryOperator  postgres=\(.sql_execute_query_operator.postgres | fmt)  odbc=\(.sql_execute_query_operator.odbc | fmt)  adbc=\(.sql_execute_query_operator.adbc | fmt)",
        "SQLInsertRowsOperator    postgres=\(.sql_insert_rows_operator.postgres | fmt)  odbc=\(.sql_insert_rows_operator.odbc | fmt)  adbc=\(.sql_insert_rows_operator.adbc | fmt)",
        "SQLBulkLoadOperator      postgres=\(.sql_bulk_load_operator.postgres | fmt)  odbc=\(.sql_bulk_load_operator.odbc | fmt)  adbc=\(.sql_bulk_load_operator.adbc | fmt)",
        "GenericTransfer          postgres=\(.generic_transfer.postgres | fmt)  odbc=\(.generic_transfer.odbc | fmt)  adbc=\(.generic_transfer.adbc | fmt)",
        "AdbcArrowTransfer        from_postgres=\(.adbc_arrow_transfer.from_postgres | fmt)  from_adbc=\(.adbc_arrow_transfer.from_adbc | fmt)",
        "CapabilityGenericTransfer adbc_both_ends=\(.capability_generic_transfer.adbc_both_ends | fmt)"
    ' include/results/bench_operator_matrix.json
    echo ""
fi

print_pair "include/results/bench_sql_execute.json" "SQLExecuteQueryOperator (postgres vs adbc; odbc in matrix)"
print_pair "include/results/bench_sql_insert_rows.json" "SQLInsertRowsOperator (postgres vs adbc; odbc in matrix)"
print_pair "include/results/bench_generic_transfer.json" "Stock GenericTransfer (dest insert_rows)"

if [ -f include/results/bench_arrow_transfer.json ]; then
    echo "--- Stock GenericTransfer vs AdbcArrowTransfer vs CapabilityGenericTransfer ---"
    jq -r '
        "Stock GenericTransfer traditional: \(.stock_generic_transfer_traditional.duration_seconds)s  \(.stock_generic_transfer_traditional.rows_per_second) rows/s",
        "Stock GenericTransfer ODBC dest:   \(.stock_generic_transfer_odbc.duration_seconds)s  \(.stock_generic_transfer_odbc.rows_per_second) rows/s",
        "Stock GenericTransfer ADBC dest:   \(.stock_generic_transfer_adbc_insert_rows.duration_seconds)s  \(.stock_generic_transfer_adbc_insert_rows.rows_per_second) rows/s",
        "AdbcArrowTransfer traditional src: \(.adbc_arrow_transfer_from_traditional.duration_seconds)s  \(.adbc_arrow_transfer_from_traditional.rows_per_second) rows/s",
        "AdbcArrowTransfer ADBC source:     \(.adbc_arrow_transfer_from_adbc.duration_seconds)s  \(.adbc_arrow_transfer_from_adbc.rows_per_second) rows/s",
        "CapabilityGenericTransfer both-ends: \(.capability_generic_transfer_adbc_columnar.duration_seconds)s  \(.capability_generic_transfer_adbc_columnar.rows_per_second) rows/s",
        "Speedup vs stock ADBC insert_rows: \(.speedup_vs_stock_adbc_insert_rows)x",
        "Speedup capability vs stock ADBC GT: \(.speedup_capability_vs_stock_adbc_gt)x"
    ' include/results/bench_arrow_transfer.json
    echo ""
fi

if [ -f include/results/bench_capability_transfer.json ]; then
    echo "--- Transfer compare: stock GT vs Capability vs AdbcArrow vs COPY ---"
    jq -r '
        "Stock GenericTransfer libpq: \(.stock_generic_transfer_libpq.duration_seconds)s  \(.stock_generic_transfer_libpq.rows_per_second) rows/s",
        "Stock GenericTransfer ADBC:  \(.stock_generic_transfer_adbc.duration_seconds)s  \(.stock_generic_transfer_adbc.rows_per_second) rows/s",
        "Stock GenericTransfer ODBC:  \(.stock_generic_transfer_odbc.duration_seconds)s  \(.stock_generic_transfer_odbc.rows_per_second) rows/s",
        "CapabilityGenericTransfer RecordBatch: \(.capability_generic_transfer_adbc_columnar.duration_seconds)s  \(.capability_generic_transfer_adbc_columnar.rows_per_second) rows/s",
        "AdbcArrowTransfer dest ingest: \(.adbc_arrow_transfer_dest_ingest.duration_seconds)s  \(.adbc_arrow_transfer_dest_ingest.rows_per_second) rows/s",
        "PostgresCopyTransfer COPY→COPY: \(.postgres_copy_transfer.duration_seconds)s  \(.postgres_copy_transfer.rows_per_second) rows/s",
        "Best stock baseline: \(.best_stock_baseline)",
        "Speedup columnar vs best stock: \(.speedup_columnar_vs_best_stock)x"
    ' include/results/bench_capability_transfer.json
    echo ""
fi

if [ -f include/results/bench_capability_duckdb.json ]; then
    echo "--- AIP Phase-2 multi-engine: DuckDB <-> Postgres RecordBatch ---"
    jq -r '
        def fmt:
          if .skipped then "skipped (\(.reason))"
          else "\(.duration_seconds)s  \(.rows_per_second) rows/s"
          end;
        "DuckDB -> DuckDB columnar:     \(.capability_duckdb_to_duckdb | fmt)",
        "DuckDB -> Postgres Adbc:       \(.capability_duckdb_to_postgres | fmt)",
        "Postgres Adbc -> DuckDB:       \(.capability_postgres_to_duckdb | fmt)",
        "DuckDB row-path insert_rows:   \(.stock_row_path_duckdb_insert_rows | fmt)"
    ' include/results/bench_capability_duckdb.json
    echo ""
fi

if [ -f include/results/bench_transfer_arrow_operator.json ]; then
    echo "### Non-comparable footnotes (different workload / DAG context; do not rank vs stock GenericTransfer)"
    jq -r '
        "Hook ETL ADBC (Python callable, extract+compute+ingest): \(.hook_etl_adbc.duration_seconds)s  \(.hook_etl_adbc.rows_per_second) rows/s",
        "AdbcArrowTransfer in bench_transfer (operator copy, no transform): \(.adbc_arrow_transfer.duration_seconds)s  \(.adbc_arrow_transfer.rows_per_second) rows/s"
    ' include/results/bench_transfer_arrow_operator.json
    echo ""
fi

echo "### File engines"
print_pair "include/results/bench_duckdb_insert.json" "DuckDB insert (file)"
print_pair "include/results/bench_duckdb_select.json" "DuckDB select (file)"
print_pair "include/results/bench_sqlite_insert.json" "SQLite insert (file)"
print_pair "include/results/bench_sqlite_select.json" "SQLite select (file)"

echo "================================================"
if [ "$failures" -gt 0 ]; then
    echo "Benchmark finished with $failures failed DAG(s)."
else
    echo "Benchmark complete."
fi
echo ""
echo "Results saved in: include/results/"
echo "View in Airflow UI: http://localhost:8080"

if [ "$failures" -gt 0 ]; then
    exit 1
fi
