"""Local Postgres→Postgres streaming COPY reference (not upstream).

Pipes ``COPY (sql) TO STDOUT`` on the source into ``COPY table FROM STDIN`` on
the destination through an OS pipe, so peak memory stays flat. This mirrors the
direction discussed for native same-engine transfers (apache/airflow#77606,
draft ``PostgresHook.copy_to`` in #77978). Kept as a neutral reference point so
readers can see where ADBC stands for Postgres-to-Postgres, not as a claim that
this operator ships in Airflow today.

Works with both psycopg2 (``cursor.copy_expert``) and psycopg3 (``cursor.copy``),
matching Airflow's postgres provider 7.x default.
"""

from __future__ import annotations

import os
import threading
from typing import BinaryIO, Sequence

from airflow.providers.common.sql.operators.generic_transfer import GenericTransfer
from airflow.providers.postgres.hooks.postgres import PostgresHook


def _copy_to_file(cur, copy_sql: str, fileobj: BinaryIO) -> None:
    """Write COPY TO STDOUT bytes into ``fileobj`` (psycopg2 or psycopg3)."""
    if hasattr(cur, "copy_expert"):
        cur.copy_expert(copy_sql, fileobj)
        return
    with cur.copy(copy_sql) as copy:
        for data in copy:
            fileobj.write(data)


def _copy_from_file(cur, copy_sql: str, fileobj: BinaryIO) -> None:
    """Read COPY FROM STDIN bytes from ``fileobj`` (psycopg2 or psycopg3)."""
    if hasattr(cur, "copy_expert"):
        cur.copy_expert(copy_sql, fileobj)
        return
    with cur.copy(copy_sql) as copy:
        while data := fileobj.read(8192):
            copy.write(data)


class PostgresCopyTransfer(GenericTransfer):
    """Stream Postgres COPY OUT into COPY IN between two PostgresHook connections."""

    ui_color = "#96c48c"

    def execute(self, context) -> None:
        if not isinstance(self.source_hook, PostgresHook):
            raise TypeError(
                "PostgresCopyTransfer source must be PostgresHook "
                f"(conn_id={self.source_conn_id!r}, got {type(self.source_hook).__name__})"
            )
        if not isinstance(self.destination_hook, PostgresHook):
            raise TypeError(
                "PostgresCopyTransfer destination must be PostgresHook "
                f"(conn_id={self.destination_conn_id!r}, got {type(self.destination_hook).__name__})"
            )

        if self.preoperator:
            self.log.info("Running preoperator")
            self.destination_hook.run(self.preoperator)

        sqls = [self.sql] if isinstance(self.sql, str) else list(self.sql)
        columns: Sequence[str] = list(self.insert_args.get("target_fields") or [])
        col_list = ", ".join(columns) if columns else ""
        dest_clause = (
            f"{self.destination_table} ({col_list})" if col_list else self.destination_table
        )

        for sql in sqls:
            sql_clean = sql.strip().rstrip(";")
            copy_out = f"COPY ({sql_clean}) TO STDOUT WITH (FORMAT csv)"
            copy_in = f"COPY {dest_clause} FROM STDIN WITH (FORMAT csv)"
            self.log.info("Streaming COPY:\n  out: %s\n  in:  %s", copy_out, copy_in)
            self._stream_copy(copy_out, copy_in)

        self.log.info("Postgres COPY stream complete -> %s", self.destination_table)

    def _stream_copy(self, copy_out_sql: str, copy_in_sql: str) -> None:
        read_fd, write_fd = os.pipe()
        errors: list[BaseException] = []

        def producer() -> None:
            try:
                with os.fdopen(write_fd, "wb", closefd=True) as writer:
                    with self.source_hook.get_conn() as conn:
                        with conn.cursor() as cur:
                            _copy_to_file(cur, copy_out_sql, writer)
            except BaseException as exc:  # noqa: BLE001 — surface on join
                errors.append(exc)
                try:
                    os.close(write_fd)
                except OSError:
                    pass

        thread = threading.Thread(target=producer, name="postgres-copy-out", daemon=True)
        thread.start()
        try:
            with os.fdopen(read_fd, "rb", closefd=True) as reader:
                with self.destination_hook.get_conn() as conn:
                    with conn.cursor() as cur:
                        _copy_from_file(cur, copy_in_sql, reader)
                    conn.commit()
        finally:
            thread.join(timeout=3600)
            if thread.is_alive():
                raise TimeoutError("Postgres COPY producer thread did not finish")
        if errors:
            raise errors[0]
