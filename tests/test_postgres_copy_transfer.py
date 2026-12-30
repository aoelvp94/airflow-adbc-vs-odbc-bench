"""Unit smoke for the local Postgres COPY streaming operator."""

from io import BytesIO
from unittest.mock import MagicMock

from airflow.providers.common.sql.operators.generic_transfer import GenericTransfer

from operators.postgres_copy_transfer import (
    PostgresCopyTransfer,
    _copy_from_file,
    _copy_to_file,
)


def test_postgres_copy_transfer_is_generic_transfer_subclass():
    assert issubclass(PostgresCopyTransfer, GenericTransfer)
    op = PostgresCopyTransfer(
        task_id="t",
        source_conn_id="postgres_traditional",
        destination_conn_id="postgres_traditional",
        destination_table="bench_cap_copy",
        sql="SELECT 1",
    )
    assert op.destination_table == "bench_cap_copy"


def test_copy_helpers_prefer_psycopg2_copy_expert_when_present():
    cur = MagicMock()
    cur.copy_expert = MagicMock()
    buf = BytesIO()
    _copy_to_file(cur, "COPY (SELECT 1) TO STDOUT", buf)
    cur.copy_expert.assert_called_once()
    _copy_from_file(cur, "COPY t FROM STDIN", BytesIO(b"x"))
    assert cur.copy_expert.call_count == 2


def test_copy_helpers_use_psycopg3_copy_context():
    chunks = [b"a", b"b"]

    class _CopyOut:
        def __enter__(self):
            return iter(chunks)

        def __exit__(self, *args):
            return False

    class _CopyIn:
        def __init__(self):
            self.written = []

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def write(self, data):
            self.written.append(data)

    cur = MagicMock(spec=[])  # no copy_expert
    cur.copy = MagicMock(side_effect=[_CopyOut(), _CopyIn()])
    out = BytesIO()
    _copy_to_file(cur, "COPY (SELECT 1) TO STDOUT", out)
    assert out.getvalue() == b"ab"
    _copy_from_file(cur, "COPY t FROM STDIN", BytesIO(b"xy"))
    assert cur.copy.call_count == 2
