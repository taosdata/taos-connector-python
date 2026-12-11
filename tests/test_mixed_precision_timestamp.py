# Copyright (c) 2026 TAOS Data, Inc.
#
# SPDX-License-Identifier: MIT
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in
# all copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

import os
import time
from datetime import datetime, timedelta, timezone

import pytest

import taos
from taos import IS_V3, cinterface, field
from taos.constants import FieldType, TSDB_OPTION_CONNECTION
from taos.error import ProgrammingError
from utils import IS_WS, tear_down_database

_DB_MS = "test_mix_prec_ms"
_DB_US = "test_mix_prec_us"
_DB_NS = "test_mix_prec_ns"

_ALIGNED_MS = 1704067200000
_ALIGNED_US = 1704067200000000
_ALIGNED_NS = 1704067200000000000

_FRAC_MS = 1704067320123
_FRAC_US = 1704067320123456
_FRAC_NS = 1704067320123456789

_NULL_ROW_MS = 1704067380000


def _expected_naive_ms(ms):
    return (datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=ms)).astimezone().replace(tzinfo=None)


def _expected_naive_us(us):
    return (datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=us)).astimezone().replace(tzinfo=None)


def _expected_value_for_precision(precision, *, ms, us, ns):
    if precision == FieldType.C_TIMESTAMP_MILLI:
        return _expected_naive_ms(ms)
    if precision == FieldType.C_TIMESTAMP_MICRO:
        return _expected_naive_us(us)
    if precision == FieldType.C_TIMESTAMP_NANO:
        return ns
    raise AssertionError(f"Unexpected timestamp precision: {precision}")


def _setup_precision_dbs(conn):
    for db, prec in ((_DB_MS, "ms"), (_DB_US, "us"), (_DB_NS, "ns")):
        tear_down_database(conn, db)
        conn.execute(f"CREATE DATABASE {db} PRECISION '{prec}'")
        conn.execute(f"CREATE TABLE {db}.t (ts TIMESTAMP, v INT)")

    conn.execute(f"INSERT INTO {_DB_MS}.t VALUES ({_ALIGNED_MS}, 1) ({_FRAC_MS}, 2) ({_NULL_ROW_MS}, 3)")
    conn.execute(f"INSERT INTO {_DB_US}.t VALUES ({_ALIGNED_US}, 1) ({_FRAC_US}, 2)")
    conn.execute(f"INSERT INTO {_DB_NS}.t VALUES ({_ALIGNED_NS}, 1) ({_FRAC_NS}, 2)")


def _cleanup_precision_dbs(conn):
    for db in (_DB_MS, _DB_US, _DB_NS):
        try:
            tear_down_database(conn, db)
        except Exception:
            pass


@pytest.mark.skipif(IS_WS, reason="Skip WS")
def test_default_connection_single_precision_ms_us_ns_and_null(capsys, monkeypatch):
    """Default connection decodes ms/us/ns tables as naive datetimes / int and preserves NULL."""
    if not IS_V3:
        pytest.skip("requires TDengine v3")

    monkeypatch.setattr(field, "_priv_tz", None)
    conn = taos.connect()
    try:
        _setup_precision_dbs(conn)
        cur = conn.cursor()
        try:
            cur.execute(f"SELECT ts, CASE WHEN v = 3 THEN NULL ELSE ts END FROM {_DB_MS}.t ORDER BY v")
            ms_rows = cur.fetchall()
            assert ms_rows == [
                (_expected_naive_ms(_ALIGNED_MS), _expected_naive_ms(_ALIGNED_MS)),
                (_expected_naive_ms(_FRAC_MS), _expected_naive_ms(_FRAC_MS)),
                (_expected_naive_ms(_NULL_ROW_MS), None),
            ]
            assert all(r[0].tzinfo is None for r in ms_rows)
            assert ms_rows[1][0].microsecond == 123000

            cur.execute(f"SELECT ts, CASE WHEN v = 2 THEN NULL ELSE ts END FROM {_DB_US}.t ORDER BY v")
            us_rows = cur.fetchall()
            assert us_rows == [
                (_expected_naive_us(_ALIGNED_US), _expected_naive_us(_ALIGNED_US)),
                (_expected_naive_us(_FRAC_US), None),
            ]
            assert all(isinstance(r[0], datetime) and r[0].tzinfo is None for r in us_rows)
            assert us_rows[1][0].microsecond == 123456

            cur.execute(f"SELECT ts, CASE WHEN v = 2 THEN NULL ELSE ts END FROM {_DB_NS}.t ORDER BY v")
            ns_rows = cur.fetchall()
            assert ns_rows == [
                (_ALIGNED_NS, _ALIGNED_NS),
                (_FRAC_NS, None),
            ]
        finally:
            cur.close()
        assert "WARN: datetime overflow!" not in capsys.readouterr().out
    finally:
        try:
            _cleanup_precision_dbs(conn)
        finally:
            conn.close()


@pytest.mark.skipif(IS_WS, reason="Skip WS")
def test_default_connection_mixed_precision_projection_and_null(capsys, monkeypatch):
    """Default connection decodes mixed ms/us/ns projections, sub-ms values, and real NULL."""
    if not cinterface._supports_field_timestamp_precision():
        pytest.skip("requires libtaos >= 3.4.2.0 with per-column TAOS_FIELD_E.precision")

    monkeypatch.setattr(field, "_priv_tz", None)
    conn = taos.connect()
    try:
        _setup_precision_dbs(conn)

        mixed_sql = (
            f"SELECT a.ts, b.ts, c.ts "
            f"FROM {_DB_MS}.t a "
            f"LEFT JOIN {_DB_US}.t b ON a.v = b.v "
            f"LEFT JOIN {_DB_NS}.t c ON a.v = c.v "
            f"ORDER BY a.v"
        )

        # Build expectations from the per-column TAOS_FIELD_E.precision reported by the server:
        # servers that preserve mixed precisions return [ms, us, ns], while servers that scale
        # cross-database joins return [ms, ms, ms]; both must decode accurately without overflow.
        res_meta = conn.query(mixed_sql)
        try:
            col_precs = [f.precision for f in res_meta.fields]
            assert len(col_precs) == 3
            expected_rows = [
                tuple(
                    _expected_value_for_precision(p, ms=_ALIGNED_MS, us=_ALIGNED_US, ns=_ALIGNED_NS) for p in col_precs
                ),
                tuple(_expected_value_for_precision(p, ms=_FRAC_MS, us=_FRAC_US, ns=_FRAC_NS) for p in col_precs),
                (
                    _expected_value_for_precision(
                        col_precs[0],
                        ms=_NULL_ROW_MS,
                        us=_NULL_ROW_MS * 1000,
                        ns=_NULL_ROW_MS * 1000000,
                    ),
                    None,
                    None,
                ),
            ]
            # 1. TaosResult.fetch_all()
            assert res_meta.fetch_all() == expected_rows
        finally:
            res_meta.close()

        # 2. cursor.fetchall() (v3 block fetch path)
        cur = conn.cursor()
        try:
            cur.execute(mixed_sql)
            rows = cur.fetchall()
            assert rows == expected_rows
            for col_idx, prec in enumerate(col_precs):
                if prec in (FieldType.C_TIMESTAMP_MILLI, FieldType.C_TIMESTAMP_MICRO):
                    assert rows[0][col_idx].tzinfo is None
            assert rows[2][1] is None and rows[2][2] is None

            # 3. cursor.fetchone() (row fetch path)
            cur.execute(mixed_sql)
            fetched_one = [cur.fetchone(), cur.fetchone(), cur.fetchone()]
            assert fetched_one == expected_rows
            assert cur.fetchone() is None

            # 4. cursor.fetchmany() (block fetch path)
            cur.execute(mixed_sql)
            first_two = cur.fetchmany(2)
            remaining = cur.fetchmany(2)
            assert first_two + remaining == expected_rows

            # 5. cursor.fetchall_row() (row fetch path)
            cur.execute(mixed_sql)
            assert cur.fetchall_row() == expected_rows
        finally:
            cur.close()

        # 6. TaosRow.as_tuple()
        res_rows = conn.query(mixed_sql)
        try:
            assert [row.as_tuple() for row in res_rows.rows_iter()] == expected_rows
        finally:
            res_rows.close()

        # 7. Cross-precision timestamp equality join (exact repro SQL from defect 7200230416).
        # Older servers before cross-precision JOIN support may reject `a.ts = b.ts` at plan time;
        # when accepted by the server, verify exact per-column decoding.
        join_sql = f"SELECT a.ts, b.ts FROM {_DB_MS}.t a, {_DB_US}.t b " f"WHERE a.ts = b.ts ORDER BY a.ts"
        cur = conn.cursor()
        try:
            try:
                cur.execute(join_sql)
            except ProgrammingError:
                pass
            else:
                join_rows = cur.fetchall()
                assert join_rows == [
                    (_expected_naive_ms(_ALIGNED_MS), _expected_naive_us(_ALIGNED_US)),
                ]
                assert join_rows[0][0].tzinfo is None and join_rows[0][1].tzinfo is None
                assert join_rows[0][0] == join_rows[0][1]
        finally:
            cur.close()

        assert "WARN: datetime overflow!" not in capsys.readouterr().out
    finally:
        try:
            _cleanup_precision_dbs(conn)
        finally:
            conn.close()


@pytest.mark.skipif(IS_WS, reason="Skip WS")
def test_explicit_timezone_dst_and_dynamic_sync(monkeypatch):
    """Explicit IANA timezones stay isolated and change only through connection APIs."""
    if not IS_V3:
        pytest.skip("requires TDengine v3")

    db_name = "test_tz_dst_sync_py"
    winter_ms = 1704067200000  # 2024-01-01 00:00:00 UTC
    summer_ms = 1719792000000  # 2024-07-01 00:00:00 UTC

    monkeypatch.setattr(field, "_priv_tz", None)
    conn_default = taos.connect()
    conn_ny = taos.connect(timezone="America/New_York")
    try:
        tear_down_database(conn_default, db_name)
        conn_default.execute(f"CREATE DATABASE {db_name} PRECISION 'ms'")
        conn_default.execute(f"CREATE TABLE {db_name}.t (ts TIMESTAMP, v INT)")
        conn_default.execute(f"INSERT INTO {db_name}.t VALUES ({winter_ms}, 1) ({summer_ms}, 2)")

        # Default connection stays naive even while another connection uses America/New_York.
        default_rows = conn_default.query(f"SELECT ts FROM {db_name}.t ORDER BY v").fetch_all()
        assert all(isinstance(r[0], datetime) and r[0].tzinfo is None for r in default_rows)

        # America/New_York handles winter (-05:00) and summer (-04:00) DST offsets accurately.
        ny_rows = conn_ny.query(f"SELECT ts FROM {db_name}.t ORDER BY v").fetch_all()
        assert [r[0].isoformat() for r in ny_rows] == [
            "2023-12-31T19:00:00-05:00",
            "2024-06-30T20:00:00-04:00",
        ]

        # set_option(TIMEZONE / CLEAR) updates and resets decoding timezone on that connection.
        conn_ny.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE.value, "Asia/Shanghai")
        sh_rows = conn_ny.query(f"SELECT ts FROM {db_name}.t ORDER BY v").fetch_all()
        assert [r[0].isoformat() for r in sh_rows] == [
            "2024-01-01T08:00:00+08:00",
            "2024-07-01T08:00:00+08:00",
        ]

        try:
            conn_ny.execute("SET TIMEZONE 'Europe/London'")
        except ProgrammingError:
            pass
        assert conn_ny._timezone.zone == "Asia/Shanghai"
        unchanged_rows = conn_ny.query(f"SELECT ts FROM {db_name}.t ORDER BY v").fetch_all()
        assert [row[0].isoformat() for row in unchanged_rows] == [
            "2024-01-01T08:00:00+08:00",
            "2024-07-01T08:00:00+08:00",
        ]
        conn_ny.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE.value, "Europe/London")
        lon_rows = conn_ny.query(f"SELECT ts FROM {db_name}.t ORDER BY v").fetch_all()
        assert [r[0].isoformat() for r in lon_rows] == [
            "2024-01-01T00:00:00+00:00",
            "2024-07-01T01:00:00+01:00",
        ]

        conn_ny.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_CLEAR.value, "")
        cleared_rows = conn_ny.query(f"SELECT ts FROM {db_name}.t ORDER BY v").fetch_all()
        assert all(isinstance(r[0], datetime) and r[0].tzinfo is None for r in cleared_rows)
    finally:
        try:
            tear_down_database(conn_default, db_name)
        finally:
            conn_ny.close()
            conn_default.close()


@pytest.mark.skipif(IS_WS, reason="Skip WS")
@pytest.mark.parametrize("timezone_name", ["Asia/Shanghai", "America/New_York", "Etc/GMT+8"])
def test_iana_sql_and_stmt2_write_the_same_instant(timezone_name):
    """SQL literals and naive datetime STMT2 bindings agree on the connection timezone."""
    if not IS_V3:
        pytest.skip("requires TDengine v3")
    default_before = taos.connect()
    try:
        default_timezone = default_before.query("SELECT TIMEZONE()").fetch_all()[0][0]
    finally:
        default_before.close()
    connection = taos.connect(timezone=timezone_name)
    db_name = "test_iana_stmt2_py"
    try:
        tear_down_database(connection, db_name)
        connection.execute(f"CREATE DATABASE {db_name}")
        connection.execute(f"CREATE TABLE {db_name}.sql_input (ts TIMESTAMP, v INT)")
        connection.execute(f"CREATE TABLE {db_name}.bound_input (ts TIMESTAMP, v INT)")
        connection.execute(f"INSERT INTO {db_name}.sql_input VALUES ('2024-01-01 00:00:00', 1)")
        statement = connection.statement2(f"INSERT INTO {db_name}.bound_input VALUES (?, ?)")
        try:
            statement.bind_param(None, None, [[[datetime(2024, 1, 1)], [1]]])
            statement.execute()
        finally:
            statement.close()
        sql_rows = connection.query(f"SELECT ts FROM {db_name}.sql_input").fetch_all()
        bound_rows = connection.query(f"SELECT ts FROM {db_name}.bound_input").fetch_all()
        assert sql_rows == bound_rows
        assert sql_rows[0][0].replace(tzinfo=None) == datetime(2024, 1, 1)
        default_connection = taos.connect()
        try:
            assert default_connection._timezone is field.DEFAULT_TIMEZONE
            assert default_connection.query("SELECT TIMEZONE()").fetch_all()[0][0] == default_timezone
        finally:
            default_connection.close()
    finally:
        try:
            tear_down_database(connection, db_name)
        finally:
            connection.close()


@pytest.mark.skipif(IS_WS or not hasattr(time, "tzset"), reason="requires native driver and POSIX timezone controls")
@pytest.mark.parametrize("precision, scale", [("ms", 1000), ("us", 1000000)])
def test_default_connection_dst_read_and_stmt2_write_round_trip(monkeypatch, precision, scale):
    connection = taos.connect()
    db_name = f"test_default_dst_round_trip_{precision}"
    previous_tz = os.environ.get("TZ")
    previous_python_timezone = field.get_tz()
    monkeypatch.setenv("TZ", "America/New_York")
    time.tzset()
    field.set_tz(None)
    timestamps = [seconds * scale for seconds in (1704067200, 1719792000, 1730611800, 1730615400)]
    try:
        tear_down_database(connection, db_name)
        connection.execute(f"CREATE DATABASE {db_name} PRECISION '{precision}'")
        connection.execute(f"CREATE TABLE {db_name}.original (ts TIMESTAMP, v INT)")
        connection.execute(f"CREATE TABLE {db_name}.rebound (ts TIMESTAMP, v INT)")
        for timestamp in timestamps:
            connection.execute(f"INSERT INTO {db_name}.original VALUES ({timestamp}, 1)")
        rows = connection.query(f"SELECT ts FROM {db_name}.original ORDER BY ts").fetch_all()
        assert all(row[0].tzinfo is None for row in rows)
        assert rows[1][0] == datetime(2024, 6, 30, 20)
        assert [rows[2][0].fold, rows[3][0].fold] == [0, 1]
        statement = connection.statement2(f"INSERT INTO {db_name}.rebound VALUES (?, ?)")
        try:
            statement.bind_param(None, None, [[[row[0] for row in rows], [1] * len(rows)]])
            statement.execute()
        finally:
            statement.close()
        rebound = connection.query(f"SELECT CAST(ts AS BIGINT) FROM {db_name}.rebound ORDER BY ts").fetch_all()
        assert [row[0] for row in rebound] == timestamps
    finally:
        try:
            tear_down_database(connection, db_name)
        finally:
            connection.close()
            field.set_tz(previous_python_timezone)
            if previous_tz is None:
                monkeypatch.delenv("TZ", raising=False)
            else:
                monkeypatch.setenv("TZ", previous_tz)
            time.tzset()


@pytest.mark.skipif(IS_WS, reason="requires native driver")
@pytest.mark.parametrize("method", ["execute", "executemany"])
def test_cursor_reused_sql_follows_connection_timezone(method):
    connection = taos.connect(timezone="UTC")
    db_name = f"test_cursor_timezone_{method}"
    try:
        tear_down_database(connection, db_name)
        connection.execute(f"CREATE DATABASE {db_name}")
        connection.execute(f"CREATE TABLE {db_name}.t (ts TIMESTAMP, v INT)")
        cursor = connection.cursor()
        try:
            sql = f"INSERT INTO {db_name}.t VALUES (?, ?)"
            execute = getattr(cursor, method)
            first = [[[datetime(2024, 1, 1)], [1]]] if method == "execute" else [[datetime(2024, 1, 1), 1]]
            second = [[[datetime(2024, 1, 1)], [2]]] if method == "execute" else [[datetime(2024, 1, 1), 2]]
            execute(sql, first)
            connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE, "Asia/Shanghai")
            execute(sql, second)
        finally:
            cursor.close()
        rows = connection.query(f"SELECT CAST(ts AS BIGINT), v FROM {db_name}.t ORDER BY v").fetch_all()
        assert rows == [(1704067200000, 1), (1704038400000, 2)]
    finally:
        try:
            tear_down_database(connection, db_name)
        finally:
            connection.close()
