"""
Benchmark: stock transfers vs Arrow helpers vs native Postgres COPY.

Local stubs only (include/protocols, include/adapters, include/operators).
Does not modify apache/airflow.

Timed matrix (same extract SQL / same N, serialized on LocalExecutor):
- Stock GenericTransfer libpq → libpq (best stock baseline for headline ratios)
- Stock GenericTransfer Adbc → Adbc (dest insert_rows; since arrow provider 0.2.0
  that defaults to adbc_ingest bulk ingest — still a row extract on the source)
- Stock GenericTransfer Odbc → Odbc (row protocol reference)
- CapabilityGenericTransfer Adbc → Adbc (both-ends RecordBatch when advertised)
- AdbcArrowTransfer Adbc → Adbc (dest-only adbc_ingest)
- PostgresCopyTransfer libpq → libpq (streaming COPY OUT→IN reference)

Post-load (not timed): COUNT == N and payload digest vs bench_source.
Stock GT ADBC/ODBC dests keep price as float8: ODBC cannot bind float into
NUMERIC, and AdbcHook.insert_rows → adbc_ingest cannot COPY Arrow string
(opaque numeric) into PostgreSQL numeric (type mapping). Compared with
CAST(price AS numeric(10, 2)).
"""

from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from airflow.providers.apache.arrow.hooks.adbc import AdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

try:
    from airflow.providers.common.sql.operators.generic_transfer import GenericTransfer
except ImportError:
    from airflow.operators.generic_transfer import GenericTransfer

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "include"))
from operators.adbc_arrow_transfer import AdbcArrowTransfer
from operators.capability_generic_transfer import CapabilityGenericTransfer
from operators.postgres_copy_transfer import PostgresCopyTransfer
from utils.benchmark_utils import (
    DEFAULT_ROW_COUNT,
    duration_entry,
    get_bench_row_count,
    product_rows_to_arrow,
    read_operator_duration,
    record_operator_duration,
    write_benchmark_json,
)
from utils.verify_load import verify_copy_vs_source

CAP_TABLES = (
    "bench_cap_gt_libpq",
    "bench_cap_gt_adbc",
    "bench_cap_gt_odbc",
    "bench_cap_columnar",
    "bench_cap_arrow",
    "bench_cap_copy",
)
FLOAT8_DEST_TABLES = frozenset({"bench_cap_gt_adbc", "bench_cap_gt_odbc"})

INSERT_COLUMNS = [
    "product_name",
    "category",
    "price",
    "quantity",
    "created_at",
]


def _row_count() -> int:
    return get_bench_row_count()


def setup_capability_tables(**context):
    """Create dest tables and load bench_source. Not timed."""
    row_count = _row_count()
    hook = PostgresHook(postgres_conn_id="postgres_traditional")
    hook.run("TRUNCATE TABLE bench_source;")
    create_sql = """
            CREATE TABLE IF NOT EXISTS {table} (
                id SERIAL PRIMARY KEY,
                product_name VARCHAR(100),
                category VARCHAR(50),
                price NUMERIC(10, 2),
                quantity INTEGER,
                created_at TIMESTAMP
            )
            """
    for table in CAP_TABLES:
        hook.run(create_sql.format(table=table))
        hook.run(f"TRUNCATE TABLE {table};")

    arrow_table = product_rows_to_arrow(row_count)
    adbc_hook = AdbcHook(adbc_conn_id="postgres_adbc")
    with adbc_hook.get_conn() as conn:
        with conn.cursor() as cursor:
            cursor.adbc_ingest(
                table_name="bench_source",
                data=arrow_table,
                mode="append",
            )
        conn.commit()

    for table in FLOAT8_DEST_TABLES:
        hook.run(
            f"ALTER TABLE {table} ALTER COLUMN price TYPE DOUBLE PRECISION "
            f"USING price::float8"
        )
    print(f"Capability transfer bench source ready: {row_count} rows")


def verify_capability_loads(**context):
    """COUNT dest rows; all copy paths must match bench_source. Not timed."""
    expected = _row_count()
    hook = PostgresHook(postgres_conn_id="postgres_traditional")
    verify_copy_vs_source(
        hook,
        "bench_source",
        CAP_TABLES,
        expected,
        include_price=True,
    )
    print(
        "FLOAT8 dests "
        f"{sorted(FLOAT8_DEST_TABLES)}: "
        "price compared as CAST(price AS numeric(10, 2)) vs bench_source. "
        "Faster is not allowed to mean fewer or different rows."
    )


def save_capability_results(**context):
    """Persist TaskInstance durations for the transfer comparison."""
    row_count = _row_count()
    gt_libpq = read_operator_duration("stock_generic_transfer_libpq")
    gt_adbc = read_operator_duration("stock_generic_transfer_adbc")
    gt_odbc = read_operator_duration("stock_generic_transfer_odbc")
    columnar = read_operator_duration("capability_transfer_adbc")
    arrow = read_operator_duration("adbc_arrow_transfer_adbc")
    copy = read_operator_duration("postgres_copy_transfer")

    # Headline vs best stock baseline (min of libpq / ADBC / ODBC GenericTransfer).
    stock_times = {
        "libpq": gt_libpq,
        "adbc": gt_adbc,
        "odbc": gt_odbc,
    }
    best_stock_name = min(stock_times, key=stock_times.get)
    best_stock = stock_times[best_stock_name]

    write_benchmark_json(
        "bench_capability_transfer",
        {
            "row_count": row_count,
            "stock_generic_transfer_libpq": duration_entry(gt_libpq, row_count),
            "stock_generic_transfer_adbc": duration_entry(gt_adbc, row_count),
            "stock_generic_transfer_odbc": duration_entry(gt_odbc, row_count),
            "capability_generic_transfer_adbc_columnar": duration_entry(
                columnar, row_count
            ),
            "adbc_arrow_transfer_dest_ingest": duration_entry(arrow, row_count),
            "postgres_copy_transfer": duration_entry(copy, row_count),
            "best_stock_baseline": best_stock_name,
            "speedup_columnar_vs_best_stock": (
                round(best_stock / columnar, 2) if columnar else 0
            ),
            "speedup_columnar_vs_stock_libpq": (
                round(gt_libpq / columnar, 2) if columnar else 0
            ),
            "speedup_columnar_vs_stock_adbc": (
                round(gt_adbc / columnar, 2) if columnar else 0
            ),
            "speedup_copy_vs_best_stock": (
                round(best_stock / copy, 2) if copy else 0
            ),
            "metadata": {
                "layer": "operator",
                "note": (
                    "Since apache-airflow-providers-apache-arrow 0.2.0, "
                    "AdbcHook.insert_rows defaults to adbc_ingest bulk ingest "
                    "(#76363). Stock GenericTransfer still extracts with "
                    "get_records (Python rows) before that dest write. "
                    "CapabilityGenericTransfer streams RecordBatches when both "
                    "ends advertise the local protocols. PostgresCopyTransfer is "
                    "a local COPY OUT→IN reference (see #77606 / #77978), not "
                    "upstream. Headline speedups use the best stock "
                    "GenericTransfer baseline (libpq / ADBC / ODBC)."
                ),
            },
        },
    )


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0,
}

with DAG(
    "bench_capability_transfer",
    default_args=default_args,
    description=(
        "Transfer compare: stock GenericTransfer (libpq/ADBC/ODBC) vs "
        "both-ends RecordBatch vs AdbcArrowTransfer vs Postgres COPY stream"
    ),
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["benchmark", "adbc", "transfer"],
) as dag:
    setup = PythonOperator(
        task_id="setup_capability_tables",
        python_callable=setup_capability_tables,
    )

    row_limit = int(os.environ.get("BENCH_ROW_COUNT", DEFAULT_ROW_COUNT))
    extract_sql = (
        "SELECT product_name, category, price, quantity, created_at "
        f"FROM bench_source LIMIT {row_limit}"
    )
    extract_sql_float8 = (
        "SELECT product_name, category, price::float8 AS price, quantity, created_at "
        f"FROM bench_source LIMIT {row_limit}"
    )
    insert_fields = {"target_fields": INSERT_COLUMNS}

    stock_gt_libpq = GenericTransfer(
        task_id="stock_generic_transfer_libpq",
        source_conn_id="postgres_traditional",
        destination_conn_id="postgres_traditional",
        destination_table="bench_cap_gt_libpq",
        sql=extract_sql,
        preoperator="TRUNCATE TABLE bench_cap_gt_libpq",
        insert_args=insert_fields,
        on_success_callback=record_operator_duration,
    )
    stock_gt_adbc = GenericTransfer(
        task_id="stock_generic_transfer_adbc",
        source_conn_id="postgres_adbc",
        destination_conn_id="postgres_adbc",
        destination_table="bench_cap_gt_adbc",
        sql=extract_sql_float8,
        preoperator="TRUNCATE TABLE bench_cap_gt_adbc",
        insert_args=insert_fields,
        on_success_callback=record_operator_duration,
    )
    stock_gt_odbc = GenericTransfer(
        task_id="stock_generic_transfer_odbc",
        source_conn_id="postgres_odbc",
        destination_conn_id="postgres_odbc",
        destination_table="bench_cap_gt_odbc",
        sql=extract_sql_float8,
        preoperator="TRUNCATE TABLE bench_cap_gt_odbc",
        insert_args=insert_fields,
        on_success_callback=record_operator_duration,
    )
    capability = CapabilityGenericTransfer(
        task_id="capability_transfer_adbc",
        source_conn_id="postgres_adbc",
        destination_conn_id="postgres_adbc",
        destination_table="bench_cap_columnar",
        sql=extract_sql,
        preoperator="TRUNCATE TABLE bench_cap_columnar",
        insert_args=insert_fields,
        on_success_callback=record_operator_duration,
    )
    arrow = AdbcArrowTransfer(
        task_id="adbc_arrow_transfer_adbc",
        source_conn_id="postgres_adbc",
        destination_conn_id="postgres_adbc",
        destination_table="bench_cap_arrow",
        sql=extract_sql,
        preoperator="TRUNCATE TABLE bench_cap_arrow",
        insert_args=insert_fields,
        on_success_callback=record_operator_duration,
    )
    copy_xfer = PostgresCopyTransfer(
        task_id="postgres_copy_transfer",
        source_conn_id="postgres_traditional",
        destination_conn_id="postgres_traditional",
        destination_table="bench_cap_copy",
        sql=extract_sql,
        preoperator="TRUNCATE TABLE bench_cap_copy",
        insert_args=insert_fields,
        on_success_callback=record_operator_duration,
    )

    verify = PythonOperator(
        task_id="verify_capability_loads",
        python_callable=verify_capability_loads,
    )
    save = PythonOperator(
        task_id="save_results",
        python_callable=save_capability_results,
    )

    # Serialize timed tasks so LocalExecutor does not overlap 1e6-row jobs.
    timed = [
        stock_gt_libpq,
        stock_gt_adbc,
        stock_gt_odbc,
        capability,
        arrow,
        copy_xfer,
    ]
    setup >> timed[0]
    for left, right in zip(timed, timed[1:]):
        left >> right
    timed[-1] >> verify >> save
