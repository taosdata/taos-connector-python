# Copyright (c) 2022 TAOS Data, Inc.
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

import ctypes
import os
import time
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone as dt_timezone
from threading import Event, RLock
from types import SimpleNamespace

import pytz
import pytest
from zoneinfo import ZoneInfo

from taos import bind2, cinterface, field
from taos.bind_base import datetime_to_timestamp
from taos.connection import TaosConnection
from taos.constants import FieldType, TSDB_OPTION_CONNECTION
from taos.cursor import TaosCursor
from taos.field import DEFAULT_TIMEZONE
from taos.error import DatabaseError, ProgrammingError
from taos.field_v3 import TaosFieldE, TaosFieldEs
from taos.precision import PrecisionEnum
from taos.statement import TaosStmt
from taos.subscription import TaosSubscription
from taos import connection as connection_module
from taos import cursor as cursor_module
from taos import result as result_module
from taos import statement as statement_module
from taos import statement2
from taos import subscription as subscription_module


def _expected_local_datetime(**delta):
    return (datetime(1970, 1, 1, tzinfo=dt_timezone.utc) + timedelta(**delta)).astimezone().replace(tzinfo=None)


def _timestamp_buffer(value):
    return (ctypes.c_int64 * 1)(value)


def test_timestamp_precision_uses_reported_metadata():
    far_future_millis = 100000000000000
    result = field._crow_timestamp_to_python(
        _timestamp_buffer(far_future_millis), [False], 1, precision=FieldType.C_TIMESTAMP_MILLI, timezone=pytz.UTC
    )
    epoch = datetime(1970, 1, 1, tzinfo=dt_timezone.utc)
    assert result == [epoch + timedelta(milliseconds=far_future_millis)]

    result = field._crow_timestamp_to_python(
        _timestamp_buffer(1), [False], 1, precision=FieldType.C_TIMESTAMP_MICRO, timezone=pytz.UTC
    )
    assert result == [epoch + timedelta(microseconds=1)]


def test_explicit_timezone_is_independent_from_legacy_global_state():
    naive = datetime(2020, 1, 1, 0, 0, 0)
    utc = pytz.UTC
    shanghai = pytz.timezone("Asia/Shanghai")
    try:
        field.set_tz(pytz.timezone("America/Los_Angeles"))
        utc_value = datetime_to_timestamp(naive, PrecisionEnum.Milliseconds, tz=utc).value
        shanghai_value = datetime_to_timestamp(naive, PrecisionEnum.Milliseconds, tz=shanghai).value
        assert utc_value - shanghai_value == 8 * 60 * 60 * 1000
        assert datetime_to_timestamp(utc.localize(naive), PrecisionEnum.Milliseconds, tz=shanghai).value == utc_value

        raw = _timestamp_buffer(0)
        assert field._crow_timestamp_to_python(
            raw, [False], 1, precision=FieldType.C_TIMESTAMP_MILLI, timezone=utc
        ) == [utc.localize(datetime(1970, 1, 1))]
        assert field._crow_timestamp_to_python(
            raw, [False], 1, precision=FieldType.C_TIMESTAMP_MILLI, timezone=shanghai
        ) == [shanghai.localize(datetime(1970, 1, 1, 8, 0, 0))]
    finally:
        field.set_tz(None)


@pytest.fixture
def local_new_york_timezone(monkeypatch):
    if not hasattr(time, "tzset"):
        pytest.skip("requires POSIX timezone controls")
    previous_tz = os.environ.get("TZ")
    monkeypatch.setenv("TZ", "America/New_York")
    time.tzset()
    monkeypatch.setattr(field, "_priv_tz", None)
    try:
        yield
    finally:
        if previous_tz is None:
            monkeypatch.delenv("TZ", raising=False)
        else:
            monkeypatch.setenv("TZ", previous_tz)
        time.tzset()


@pytest.mark.parametrize(
    "precision, scale, converter",
    [
        (PrecisionEnum.Milliseconds, 1000, field._convert_millisecond_to_datetime),
        (PrecisionEnum.Microseconds, 1000000, field._convert_microsecond_to_datetime),
    ],
)
@pytest.mark.parametrize(
    "seconds, local_time, fold",
    [
        (1704067200, "2023-12-31T19:00:00", 0),
        (1719792000, "2024-06-30T20:00:00", 0),
        (1710053999, "2024-03-10T01:59:59", 0),
        (1710054000, "2024-03-10T03:00:00", 0),
        (1730611800, "2024-11-03T01:30:00", 0),
        (1730615400, "2024-11-03T01:30:00", 1),
    ],
)
def test_default_timezone_dst_round_trip(
    local_new_york_timezone, precision, scale, converter, seconds, local_time, fold
):
    timestamp = seconds * scale
    decoded = converter(timestamp, DEFAULT_TIMEZONE)
    assert decoded.isoformat() == local_time
    assert decoded.fold == fold
    assert decoded.tzinfo is None
    binding = bind2.TaosStmt2Bind()
    binding.set_value(FieldType.C_TIMESTAMP, [decoded], precision, DEFAULT_TIMEZONE)
    assert ctypes.cast(binding.buffer, ctypes.POINTER(ctypes.c_int64))[0] == timestamp


@pytest.mark.parametrize(
    "converter, timestamp, expected",
    [
        (field._convert_millisecond_to_datetime, 1719792000123, "2024-06-30T20:00:00.123000"),
        (field._convert_microsecond_to_datetime, 1719792000123456, "2024-06-30T20:00:00.123456"),
        (field._convert_millisecond_to_datetime, -1, "1969-12-31T18:59:59.999000"),
        (field._convert_microsecond_to_datetime, -1, "1969-12-31T18:59:59.999999"),
    ],
)
def test_default_timezone_preserves_fractional_seconds(local_new_york_timezone, converter, timestamp, expected):
    assert converter(timestamp).isoformat() == expected


@pytest.mark.parametrize("error_type", [OSError, ValueError, OverflowError])
@pytest.mark.parametrize("seconds, fold", [(-5769000, 0), (-5765400, 1)])
def test_default_timezone_conversion_outside_platform_localtime_range(monkeypatch, error_type, seconds, fold):
    class LimitedDatetime(datetime):
        @classmethod
        def fromtimestamp(cls, seconds):
            raise error_type("timestamp outside platform range")

    monkeypatch.setattr(field, "datetime", LimitedDatetime)
    monkeypatch.setattr(field, "get_localzone", lambda: pytz.timezone("America/New_York"))
    decoded = field._convert_microsecond_to_datetime(seconds * 1000000, None)
    assert decoded == datetime(1969, 10, 26, 1, 30)
    assert decoded.fold == fold
    assert field._convert_millisecond_to_datetime(-1, None) == datetime(1969, 12, 31, 18, 59, 59, 999000)
    assert field._convert_microsecond_to_datetime(1719792000123456, None) == datetime(2024, 6, 30, 20, 0, 0, 123456)
    future_seconds = (datetime(5138, 7, 1) - datetime(1970, 1, 1)).days * 86400
    assert field._convert_microsecond_to_datetime(future_seconds * 1000000, None) == datetime(5138, 6, 30, 20)


def test_stmt2_bind_uses_statement_timezone():
    stmt = SimpleNamespace(
        fields=[SimpleNamespace(type=FieldType.C_TIMESTAMP, precision=PrecisionEnum.Milliseconds)], _timezone=pytz.UTC
    )
    bind = statement2.createColsBind(stmt, [[[datetime(2020, 1, 1, 0, 0, 0)]]])[0][0]
    value = ctypes.cast(bind.buffer, ctypes.POINTER(ctypes.c_int64))[0]
    assert value == 1577836800000

    direct_bind = bind2.TaosStmt2Bind()
    direct_bind.set_value(
        FieldType.C_TIMESTAMP,
        [datetime(2020, 1, 1, 0, 0, 0)],
        PrecisionEnum.Milliseconds,
        pytz.timezone("Asia/Shanghai"),
    )
    value = ctypes.cast(direct_bind.buffer, ctypes.POINTER(ctypes.c_int64))[0]
    assert value == 1577808000000


def test_fetch_result_fields_falls_back_when_extended_api_is_missing(monkeypatch):
    result = object()
    monkeypatch.setattr(cinterface, "IS_V3", True)
    monkeypatch.setitem(cinterface._UNSUPPORTED, "taos_fetch_fields_e", AttributeError("missing symbol"))
    monkeypatch.setattr(cinterface, "taos_fetch_fields", lambda value: ("legacy", value))
    monkeypatch.setattr(cinterface, "taos_fetch_fields_e", lambda value: (_ for _ in ()).throw(AssertionError()))
    assert cinterface.taos_fetch_result_fields(result) == ("legacy", result)


@pytest.fixture
def timezone_native(monkeypatch):
    state = SimpleNamespace(calls=[], handles=[], closed=[], code=0)

    class FakeHandle:
        def __init__(self, config=None, tz=None):
            state.handles.append((config, tz))

        def connect(self, *_args):
            return ctypes.c_void_p(len(state.handles))

        connect_token = connect
        connect_totp = connect

    def native_option(connection, option, value):
        state.calls.append((connection.value, option, None if value is None else value.value))
        return state.code

    def unexpected_query(*_args, **_kwargs):
        raise AssertionError("timezone settings must not issue SQL")

    monkeypatch.setattr(connection_module, "CTaosInterface", FakeHandle)
    monkeypatch.setattr(cinterface._libtaos, "taos_options_connection", native_option)
    monkeypatch.setattr(connection_module, "taos_close", lambda connection: state.closed.append(connection.value))
    monkeypatch.setattr(connection_module, "taos_query", unexpected_query)
    monkeypatch.setattr(connection_module, "taos_fetch_result_fields", unexpected_query)
    monkeypatch.setattr(connection_module, "taos_errstr", lambda *_args: "native timezone setting failed")
    return state


@pytest.mark.parametrize(
    "timezone_value, expected",
    [
        ("UTC", "2024-01-01T00:00:00+00:00"),
        ("Etc/UTC", "2024-01-01T00:00:00+00:00"),
        ("Asia/Shanghai", "2024-01-01T08:00:00+08:00"),
        ("America/St_Johns", "2023-12-31T20:30:00-03:30"),
        ("Etc/GMT+8", "2023-12-31T16:00:00-08:00"),
        ("Japan", "2024-01-01T09:00:00+09:00"),
        ("GMT", "2024-01-01T00:00:00+00:00"),
        ("EST", "2023-12-31T19:00:00-05:00"),
    ],
)
def test_iana_constructor_sets_native_connection_and_python_timezone(timezone_native, timezone_value, expected):
    with closing(TaosConnection(timezone=timezone_value)) as connection:
        decoded = field._convert_millisecond_to_datetime(1704067200000, connection._timezone)
        assert decoded.isoformat() == expected
        assert timezone_native.handles == [(None, None)]
        assert timezone_native.calls == [
            (1, TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE.value, timezone_value.encode("utf-8"))
        ]


@pytest.mark.parametrize(
    "timezone_value",
    [
        "+08:00",
        "-05:30",
        "UTC-8",
        "UTC8",
        "UTC0",
        "Z",
        "China Standard Time",
        "Asia/Shanghai (CST, +0800)",
        "Asia/Unknown",
        "asia/shanghai",
        b"Asia/Shanghai",
        dt_timezone(timedelta(hours=8)),
        ZoneInfo("Asia/Shanghai"),
    ],
)
def test_non_iana_timezone_is_rejected_before_native_changes(timezone_native, timezone_value):
    with pytest.raises(ProgrammingError, match="IANA"):
        TaosConnection(timezone=timezone_value)
    assert timezone_native.handles == []
    with closing(TaosConnection(timezone="UTC")) as connection:
        timezone_native.calls.clear()
        with pytest.raises(ProgrammingError, match="IANA"):
            connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE.value, timezone_value)
        assert connection._timezone is pytz.UTC
        assert timezone_native.calls == []


@pytest.mark.parametrize(
    "option",
    [
        TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE.value,
        TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_CLEAR.value,
    ],
)
def test_native_timezone_failure_preserves_python_state(timezone_native, option):
    with closing(TaosConnection(timezone="Asia/Shanghai")) as connection:
        previous_timezone = connection._timezone
        timezone_native.code = -12345
        with pytest.raises(DatabaseError) as error:
            connection.set_option(option, "America/New_York" if option >= 0 else "")
        assert error.value.errno == -12345
        assert connection._timezone is previous_timezone


@pytest.mark.parametrize("timezone_value", ["Asia/Shanghai", "Japan", "GMT", "EST"])
def test_constructor_closes_connection_when_native_timezone_fails(timezone_native, timezone_value):
    timezone_native.code = -12345
    with pytest.raises(DatabaseError) as error:
        TaosConnection(timezone=timezone_value)
    assert error.value.errno == -12345
    assert "native timezone setting failed" in str(error.value)
    assert timezone_native.calls[-1][2] == timezone_value.encode("utf-8")
    assert timezone_native.closed == [1]


@pytest.mark.parametrize("timezone_value", ["Japan", "GMT", "EST"])
def test_native_alias_timezone_failure_preserves_python_state(timezone_native, timezone_value):
    with closing(TaosConnection(timezone="Asia/Shanghai")) as connection:
        previous_timezone = connection._timezone
        timezone_native.code = -12345
        with pytest.raises(DatabaseError) as error:
            connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE, timezone_value)
        assert error.value.errno == -12345
        assert "native timezone setting failed" in str(error.value)
        assert timezone_native.calls[-1][2] == timezone_value.encode("utf-8")
        assert connection._timezone is previous_timezone


def test_timezone_option_accepts_enum_and_controls(timezone_native):
    with closing(TaosConnection(timezone="UTC")) as connection:
        connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE, "Asia/Shanghai")
        assert (
            datetime_to_timestamp(datetime(2024, 1, 1), PrecisionEnum.Milliseconds, tz=connection._timezone).value
            == 1704038400000
        )
        connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE.value, "")
        assert connection._timezone is pytz.UTC
        connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE.value, None)
        assert connection._timezone is DEFAULT_TIMEZONE
        assert timezone_native.calls[-1][2] is None
        connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_CLEAR, "")
        assert connection._timezone is DEFAULT_TIMEZONE


@pytest.mark.parametrize("sql", ["SET TIMEZONE 'Asia/Shanghai'", 'ALTER LOCAL "timezone" "UTC"'])
@pytest.mark.parametrize("use_cursor", [False, True])
def test_timezone_sql_is_forwarded_without_python_sync(timezone_native, monkeypatch, sql, use_cursor):
    queries = []

    def query(_connection, statement):
        queries.append(statement)
        return ctypes.c_void_p(10)

    with closing(TaosConnection(timezone="UTC")) as connection:
        monkeypatch.setattr(connection_module, "taos_query", query)
        monkeypatch.setattr(cursor_module, "taos_query", query)
        monkeypatch.setattr(cursor_module, "taos_field_count", lambda _result: 0)
        monkeypatch.setattr(cursor_module, "taos_affected_rows", lambda _result: 0)
        monkeypatch.setattr(cursor_module, "taos_free_result", lambda _result: None)
        monkeypatch.setattr(result_module, "taos_free_result", lambda _result: None)
        if use_cursor:
            cursor = connection.cursor()
            cursor.execute(sql)
            cursor.close()
        else:
            connection.query(sql).close()
        assert queries == [sql]
        assert connection._timezone is pytz.UTC


def test_cursor_query_does_not_write_diagnostic_output(monkeypatch, capsys):
    connection = SimpleNamespace(
        _conn=ctypes.c_void_p(1),
        _timezone=pytz.UTC,
        _timezone_lock=RLock(),
    )
    cursor = TaosCursor(connection)

    monkeypatch.setattr(cursor_module, "taos_query", lambda _conn, _sql: object())
    monkeypatch.setattr(cursor_module, "taos_field_count", lambda _result: 1)
    monkeypatch.setattr(cursor_module, "taos_fetch_result_fields", lambda _result: [])
    monkeypatch.setattr(cursor, "_handle_result", lambda: "result")

    assert cursor._execute_sql("SELECT greatest(1, 2)") == "result"
    assert capsys.readouterr().out == ""
    cursor._result = None


def test_result_forwards_its_timezone_to_block_conversion(monkeypatch):
    observed = {}

    def fake_fetch_block(_result, **kwargs):
        observed.update(kwargs)
        return None, 0

    monkeypatch.setattr(result_module, "taos_fetch_block", fake_fetch_block)
    result = result_module.TaosResult(ctypes.c_void_p(1), timezone=pytz.UTC)
    try:
        result.fetch_block()
    except StopIteration:
        pass
    else:
        raise AssertionError("fetch_block should stop at an empty result")
    assert observed["timezone"] is pytz.UTC


def test_statement_and_subscription_preserve_their_timezone(monkeypatch):
    observed = {}

    class FakeResult:
        def __init__(self, result, **kwargs):
            observed.update(result=result, **kwargs)

    monkeypatch.setattr(statement_module, "taos_stmt_use_result", lambda _stmt: ctypes.c_void_p(2))
    monkeypatch.setattr(statement_module, "taos_stmt_close", lambda _stmt: None)
    monkeypatch.setattr(statement_module, "TaosResult", FakeResult)
    stmt = TaosStmt(ctypes.c_void_p(1), decode_binary=False, timezone=pytz.UTC)
    stmt.use_result()
    assert observed["result"].value == 2
    assert observed["close_after"] is False
    assert observed["decode_binary"] is False
    assert observed["timezone"] is pytz.UTC
    stmt.close()

    observed.clear()
    monkeypatch.setattr(subscription_module, "taos_consume", lambda _sub: ctypes.c_void_p(3))
    monkeypatch.setattr(subscription_module, "taos_unsubscribe", lambda _sub, _keep_progress: None)
    monkeypatch.setattr(subscription_module, "TaosResult", FakeResult)
    subscription = TaosSubscription(ctypes.c_void_p(1), timezone=pytz.UTC)
    subscription.consume()
    assert observed["result"].value == 3
    assert observed["timezone"] is pytz.UTC
    assert subscription.close()


def test_subscription_default_timezone_keeps_legacy_behavior():
    subscription = TaosSubscription(None)
    assert subscription._timezone is DEFAULT_TIMEZONE


def _make_field_e(name, field_type, precision=0, scale=0, nbytes=8):
    f = TaosFieldE()
    f._name = name.encode("utf-8")
    f._type = field_type
    f._precision = precision
    f._scale = scale
    f._bytes = nbytes
    return f


def test_windows_loader_returns_library_found_on_path(monkeypatch):
    library = object()

    def load_library(name):
        if name == "taos":
            raise OSError("taos not found by name")
        assert name == "C:/TDengine/taos.dll"
        return library

    monkeypatch.setattr(ctypes, "windll", SimpleNamespace(LoadLibrary=load_library), raising=False)
    monkeypatch.setattr("ctypes.util.find_library", lambda name: f"C:/TDengine/{name}.dll")

    assert cinterface._load_taos_windows() is library


def test_parse_client_version_and_timestamp_field_precision_gate(monkeypatch):
    assert cinterface._parse_client_version("3.4.2.0") == (3, 4, 2, 0)
    assert cinterface._parse_client_version("3.4.4.2.alpha") == (3, 4, 4, 2)
    assert cinterface._parse_client_version("3.10.0.1") == (3, 10, 0, 1)
    assert cinterface._parse_client_version("3.3.6.65") == (3, 3, 6, 65)
    assert cinterface._parse_client_version("2.6.0.34") == (2, 6, 0, 34)
    assert cinterface._parse_client_version("invalid") == (0, 0, 0, 0)

    ts_milli_field = _make_field_e("ts", FieldType.C_TIMESTAMP, precision=FieldType.C_TIMESTAMP_MILLI)
    ts_micro_field = _make_field_e("ts_us", FieldType.C_TIMESTAMP, precision=FieldType.C_TIMESTAMP_MICRO)
    ts_nano_field = _make_field_e("ts_ns", FieldType.C_TIMESTAMP, precision=FieldType.C_TIMESTAMP_NANO)
    ts_unknown_field = _make_field_e("ts_unk", FieldType.C_TIMESTAMP, precision=FieldType.C_TIMESTAMP_UNKNOWN)

    monkeypatch.setattr(cinterface, "IS_V3", True)
    # Clients older than 3.4.2.0 do not populate TAOS_FIELD_E.precision for TIMESTAMP (calloc 0).
    for old_ver in ((3, 3, 6, 65), (3, 4, 0, 0), (3, 4, 1, 18)):
        monkeypatch.setattr(cinterface, "_CLIENT_VERSION", old_ver)
        assert cinterface.taos_get_field_precision(ts_milli_field, FieldType.C_TIMESTAMP_MICRO) == (
            FieldType.C_TIMESTAMP_MICRO
        )
        assert cinterface.taos_get_field_precision(ts_milli_field, FieldType.C_TIMESTAMP_NANO) == (
            FieldType.C_TIMESTAMP_NANO
        )

    # Clients >= 3.4.2.0 decode TIMESTAMP columns using per-column TAOS_FIELD_E.precision.
    for new_ver in ((3, 4, 2, 0), (3, 4, 4, 2), (3, 10, 0, 0)):
        monkeypatch.setattr(cinterface, "_CLIENT_VERSION", new_ver)
        assert cinterface.taos_get_field_precision(ts_milli_field, FieldType.C_TIMESTAMP_MICRO) == (
            FieldType.C_TIMESTAMP_MILLI
        )
        assert cinterface.taos_get_field_precision(ts_micro_field, FieldType.C_TIMESTAMP_MILLI) == (
            FieldType.C_TIMESTAMP_MICRO
        )
        assert cinterface.taos_get_field_precision(ts_nano_field, FieldType.C_TIMESTAMP_MILLI) == (
            FieldType.C_TIMESTAMP_NANO
        )
        assert cinterface.taos_get_field_precision(ts_unknown_field, FieldType.C_TIMESTAMP_MICRO) == (
            FieldType.C_TIMESTAMP_MICRO
        )


def test_fetch_result_fields_falls_back_on_null_extended_pointer(monkeypatch):
    result = ctypes.c_void_p(1)
    monkeypatch.setattr(cinterface, "IS_V3", True)
    monkeypatch.delitem(cinterface._UNSUPPORTED, "taos_fetch_fields_e", raising=False)
    monkeypatch.setattr(cinterface, "taos_fetch_fields_e", lambda _res: TaosFieldEs(ctypes.c_void_p(None), 2))
    monkeypatch.setattr(cinterface, "taos_fetch_fields", lambda value: ("legacy_null_fallback", value))
    assert cinterface.taos_fetch_result_fields(result) == ("legacy_null_fallback", result)

    # Empty 0-column result does not trigger fallback.
    empty_fields = TaosFieldEs(ctypes.c_void_p(None), 0)
    monkeypatch.setattr(cinterface, "taos_fetch_fields_e", lambda _res: empty_fields)
    assert cinterface.taos_fetch_result_fields(result) is empty_fields


def test_taos_field_es_accepts_typed_pointer_and_cinterface_argtypes():
    arr = (TaosFieldE * 3)(
        _make_field_e("ts_ms", FieldType.C_TIMESTAMP, precision=FieldType.C_TIMESTAMP_MILLI),
        _make_field_e("ts_us", FieldType.C_TIMESTAMP, precision=FieldType.C_TIMESTAMP_MICRO),
        _make_field_e("ts_ns", FieldType.C_TIMESTAMP, precision=FieldType.C_TIMESTAMP_NANO),
    )
    typed_ptr = ctypes.cast(arr, ctypes.POINTER(TaosFieldE))
    fields = TaosFieldEs(typed_ptr, 3)
    assert fields.count == 3
    assert [f.precision for f in fields] == [
        FieldType.C_TIMESTAMP_MILLI,
        FieldType.C_TIMESTAMP_MICRO,
        FieldType.C_TIMESTAMP_NANO,
    ]
    assert cinterface._libtaos.taos_field_count.argtypes == (ctypes.c_void_p,)
    assert cinterface._libtaos.taos_fetch_fields.argtypes == (ctypes.c_void_p,)
    if "taos_fetch_fields_e" not in cinterface._UNSUPPORTED:
        assert cinterface._libtaos.taos_fetch_fields_e.argtypes == (ctypes.c_void_p,)


def test_fetch_block_v3_and_row_decode_mixed_precision_fractional_and_null(monkeypatch, capsys):
    arr = (TaosFieldE * 3)(
        _make_field_e("ts_ms", FieldType.C_TIMESTAMP, precision=FieldType.C_TIMESTAMP_MILLI),
        _make_field_e("ts_us", FieldType.C_TIMESTAMP, precision=FieldType.C_TIMESTAMP_MICRO),
        _make_field_e("ts_ns", FieldType.C_TIMESTAMP, precision=FieldType.C_TIMESTAMP_NANO),
    )
    fields = TaosFieldEs(ctypes.cast(arr, ctypes.POINTER(TaosFieldE)), 3)

    ms_col = (ctypes.c_int64 * 3)(1704067200000, 1704067320123, 1704067380000)
    us_col = (ctypes.c_int64 * 3)(1704067200000000, 1704067320123456, 0)
    ns_col = (ctypes.c_int64 * 3)(1704067200000000000, 1704067320123456789, 0)
    col_ptrs = (ctypes.c_void_p * 3)(
        ctypes.addressof(ms_col),
        ctypes.addressof(us_col),
        ctypes.addressof(ns_col),
    )

    def fake_fetch_block(_res, pblock_ref):
        ctypes.cast(pblock_ref, ctypes.POINTER(ctypes.c_void_p))[0] = ctypes.addressof(col_ptrs)
        return 3

    null_flags = {
        0: [False, False, False],
        1: [False, False, True],
        2: [False, False, True],
    }

    monkeypatch.setattr(cinterface, "IS_V3", True)
    monkeypatch.setattr(cinterface, "_CLIENT_VERSION", (3, 4, 4, 2))
    monkeypatch.setattr(cinterface, "_can_get_is_null_by_column", True)
    monkeypatch.setattr(cinterface._libtaos, "taos_fetch_block", fake_fetch_block)
    # Result-level precision is ms while col 1 is us and col 2 is ns.
    monkeypatch.setattr(cinterface, "taos_result_precision", lambda _res: FieldType.C_TIMESTAMP_MILLI)
    monkeypatch.setattr(cinterface, "taos_is_null_by_column", lambda _res, _rows, col: null_flags[col])

    blocks, nrows = cinterface.taos_fetch_block_v3(ctypes.c_void_p(1), fields=fields, field_count=3, timezone=None)
    assert nrows == 3
    rows = list(zip(*blocks))

    assert rows[0] == (
        _expected_local_datetime(milliseconds=1704067200000),
        _expected_local_datetime(microseconds=1704067200000000),
        1704067200000000000,
    )
    assert rows[0][0].tzinfo is None and rows[0][1].tzinfo is None
    assert rows[0][0] == rows[0][1]

    # Sub-millisecond values preserved for us and ns.
    assert rows[1] == (
        _expected_local_datetime(milliseconds=1704067320123),
        _expected_local_datetime(microseconds=1704067320123456),
        1704067320123456789,
    )
    assert rows[1][0].microsecond == 123000
    assert rows[1][1].microsecond == 123456

    # Real NULLs remain None without datetime overflow.
    assert rows[2] == (
        _expected_local_datetime(milliseconds=1704067380000),
        None,
        None,
    )

    # Also verify row-by-row path (taos_fetch_row and TaosRow.as_tuple).
    row_ms = ctypes.c_int64(1704067320123)
    row_us = ctypes.c_int64(1704067320123456)
    row_ns = ctypes.c_int64(1704067320123456789)
    row_ptrs = (ctypes.c_void_p * 3)(ctypes.addressof(row_ms), ctypes.addressof(row_us), ctypes.addressof(row_ns))
    row_null_ptrs = (ctypes.c_void_p * 3)(ctypes.addressof(row_ms), None, None)

    monkeypatch.setattr(cinterface, "taos_field_count", lambda _res: 3)
    monkeypatch.setattr(cinterface, "taos_fetch_lengths", lambda _res, _cnt=None: [8, 8, 8])
    monkeypatch.setattr(cinterface, "taos_fetch_row_raw", lambda _res: ctypes.c_void_p(ctypes.addressof(row_ptrs)))
    row_blocks, row_num = cinterface.taos_fetch_row(ctypes.c_void_p(1), fields, timezone=None)
    assert row_num == 1
    assert tuple(col[0] for col in row_blocks) == rows[1]

    fake_result = SimpleNamespace(
        precision=FieldType.C_TIMESTAMP_MILLI,
        field_count=3,
        fields=fields,
        decode_binary=True,
        _timezone=None,
        field_lengths=lambda: [8, 8, 8],
    )
    assert result_module.TaosRow(fake_result, ctypes.c_void_p(ctypes.addressof(row_ptrs))).as_tuple() == rows[1]
    assert result_module.TaosRow(fake_result, ctypes.c_void_p(ctypes.addressof(row_null_ptrs))).as_tuple() == (
        _expected_local_datetime(milliseconds=1704067320123),
        None,
        None,
    )
    assert capsys.readouterr().out == ""


def test_default_and_explicit_connections_preserve_global_timezone(timezone_native):
    previous_timezone = field.get_tz()
    field.set_tz(None)
    try:
        with closing(TaosConnection()) as default_connection:
            assert default_connection._timezone is DEFAULT_TIMEZONE
            assert field._convert_millisecond_to_datetime(1704067200000, default_connection._timezone).tzinfo is None
            assert timezone_native.calls == []
            global_timezone = pytz.timezone("Europe/London")
            field.set_tz(global_timezone)
            with closing(TaosConnection(timezone="Asia/Shanghai")) as connection:
                assert connection._timezone.zone == "Asia/Shanghai"
                assert field.get_tz() is global_timezone
                assert default_connection._timezone is DEFAULT_TIMEZONE
                assert all(timezone is None for _config, timezone in timezone_native.handles)
    finally:
        field.set_tz(previous_timezone)


def test_connection_options_wrapper_returns_native_status(timezone_native):
    timezone_native.code = -12345
    assert cinterface.taos_options_connection(ctypes.c_void_p(1), 1, "UTC") == -12345


def test_concurrent_timezone_settings_commit_in_native_order(timezone_native, monkeypatch):
    first_applied = Event()
    second_completed = Event()
    native_state = []

    def native_option(_connection, _option, value):
        native_state.append(value.value.decode("utf-8"))
        if value.value == b"Asia/Shanghai":
            first_applied.set()
            second_completed.wait(0.5)
        return 0

    def set_second(connection):
        connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE.value, "America/New_York")
        second_completed.set()

    with closing(TaosConnection(timezone="UTC")) as connection:
        monkeypatch.setattr(cinterface._libtaos, "taos_options_connection", native_option)
        with ThreadPoolExecutor(max_workers=2) as executor:
            first = executor.submit(
                connection.set_option, TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE.value, "Asia/Shanghai"
            )
            assert first_applied.wait(2)
            second = executor.submit(set_second, connection)
            first.result(timeout=3)
            second.result(timeout=3)
        assert native_state == ["Asia/Shanghai", "America/New_York"]
        assert connection._timezone.zone == "America/New_York"


def test_results_and_stmt2_keep_python_timezone_snapshots(timezone_native, monkeypatch):
    monkeypatch.setattr(connection_module, "taos_query", lambda *_args: ctypes.c_void_p(10))
    monkeypatch.setattr(result_module, "taos_free_result", lambda _result: None)
    monkeypatch.setattr(connection_module, "taos_stmt2_init", lambda *_args: ctypes.c_void_p(20))
    monkeypatch.setattr(statement2, "taos_stmt2_close", lambda _statement: None)
    with closing(TaosConnection(timezone="UTC")) as connection:
        with closing(connection.query("SELECT ts FROM t")) as old_result:
            with closing(connection.statement2()) as old_statement:
                connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE.value, "Asia/Shanghai")
                with closing(connection.query("SELECT ts FROM t")) as new_result:
                    assert field._convert_millisecond_to_datetime(1704067200000, old_result._timezone).hour == 0
                    assert field._convert_millisecond_to_datetime(1704067200000, new_result._timezone).hour == 8
                assert (
                    datetime_to_timestamp(
                        datetime(2024, 1, 1), PrecisionEnum.Milliseconds, tz=old_statement._timezone
                    ).value
                    == 1704067200000
                )
                with closing(connection.statement2()) as new_statement:
                    assert (
                        datetime_to_timestamp(
                            datetime(2024, 1, 1), PrecisionEnum.Milliseconds, tz=new_statement._timezone
                        ).value
                        == 1704038400000
                    )


@pytest.fixture
def cursor_native(timezone_native, monkeypatch):
    state = SimpleNamespace(prepared=[], closed=[], bound=[], execute=lambda: 1)
    fields = [SimpleNamespace(type=FieldType.C_TIMESTAMP, precision=PrecisionEnum.Milliseconds)]
    monkeypatch.setattr(connection_module, "taos_stmt2_init", lambda *_args: ctypes.c_void_p(len(state.prepared) + 1))
    monkeypatch.setattr(
        statement2, "taos_stmt2_prepare", lambda handle, sql: state.prepared.append((handle.value, sql))
    )
    monkeypatch.setattr(statement2, "taos_stmt2_is_insert", lambda _handle: True)

    def obtain_schema(statement):
        statement.fields = fields
        return True

    original_bind = statement2.createColsBind

    def bind_columns(statement, values):
        bindings = original_bind(statement, values)
        state.bound.append(ctypes.cast(bindings[0][0].buffer, ctypes.POINTER(ctypes.c_int64))[0])
        return bindings

    monkeypatch.setattr(statement2, "obtainSchema", obtain_schema)
    monkeypatch.setattr(statement2, "createColsBind", bind_columns)
    monkeypatch.setattr(statement2, "taos_stmt2_bind_param", lambda *_args: None)
    monkeypatch.setattr(statement2, "taos_stmt2_exec", lambda _handle: state.execute())
    monkeypatch.setattr(statement2, "taos_stmt2_close", lambda handle: state.closed.append(handle.value))
    return state


@pytest.mark.parametrize("method", ["execute", "executemany"])
def test_cursor_rebuilds_cached_statement_after_timezone_change(cursor_native, timezone_native, method):
    with closing(TaosConnection(timezone="UTC")) as connection:
        with closing(connection.cursor()) as cursor:
            sql = "INSERT INTO t VALUES (?)"
            params = [[[datetime(2024, 1, 1)]]] if method == "execute" else [[datetime(2024, 1, 1)]]
            execute = getattr(cursor, method)
            execute(sql, params)
            if method == "execute":
                execute(sql, params)
                assert len(cursor_native.prepared) == 1
            connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE, "Asia/Shanghai")
            execute(sql, params)
            assert len(cursor_native.prepared) == 2
            assert cursor_native.closed == [1]
            assert cursor_native.bound[0] == 1704067200000
            assert cursor_native.bound[-1] == 1704038400000
            timezone_native.code = -12345
            with pytest.raises(DatabaseError):
                connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE, "UTC")
            if method == "execute":
                execute(sql, params)
            assert len(cursor_native.prepared) == 2
            assert cursor_native.bound[-1] == 1704038400000
            execute("INSERT INTO t2 VALUES (?)", params)
            assert len(cursor_native.prepared) == 3


def test_cursor_execution_serializes_timezone_changes(cursor_native):
    started = Event()
    requested = Event()
    changed = Event()

    def execute():
        started.set()
        assert requested.wait(2)
        assert not changed.wait(0.2)
        return 1

    def change_timezone(connection):
        assert started.wait(2)
        requested.set()
        connection.set_option(TSDB_OPTION_CONNECTION.TSDB_OPTION_CONNECTION_TIMEZONE, "Asia/Shanghai")
        changed.set()

    cursor_native.execute = execute
    with closing(TaosConnection(timezone="UTC")) as connection:
        with closing(connection.cursor()) as cursor:
            with ThreadPoolExecutor(max_workers=2) as executor:
                running = executor.submit(cursor.execute, "INSERT INTO t VALUES (?)", [[[datetime(2024, 1, 1)]]])
                changing = executor.submit(change_timezone, connection)
                running.result(timeout=3)
                changing.result(timeout=3)
            assert changed.is_set()
            assert cursor_native.bound == [1704067200000]


def test_aware_timestamp_conversion_respects_dst_transitions():
    ny = pytz.timezone("America/New_York")
    london = pytz.timezone("Europe/London")

    # 2024-01-01 00:00:00 UTC (winter) & 2024-07-01 00:00:00 UTC (summer)
    winter_ms = 1704067200000
    summer_ms = 1719792000000
    summer_us = 1719792000123456

    ny_winter = field._crow_timestamp_to_python(
        _timestamp_buffer(winter_ms), [False], 1, precision=FieldType.C_TIMESTAMP_MILLI, timezone=ny
    )[0]
    ny_summer = field._crow_timestamp_to_python(
        _timestamp_buffer(summer_ms), [False], 1, precision=FieldType.C_TIMESTAMP_MILLI, timezone=ny
    )[0]
    ny_summer_us = field._crow_timestamp_to_python(
        _timestamp_buffer(summer_us), [False], 1, precision=FieldType.C_TIMESTAMP_MICRO, timezone=ny
    )[0]
    assert ny_winter.isoformat() == "2023-12-31T19:00:00-05:00"
    assert ny_summer.isoformat() == "2024-06-30T20:00:00-04:00"
    assert ny_summer_us.isoformat() == "2024-06-30T20:00:00.123456-04:00"

    # Europe/London had BST (+01:00) on 1970-01-01, so naive epoch addition without astimezone() drifts by +1h in winter.
    lon_winter = field._crow_timestamp_to_python(
        _timestamp_buffer(winter_ms), [False], 1, precision=FieldType.C_TIMESTAMP_MILLI, timezone=london
    )[0]
    lon_summer = field._crow_timestamp_to_python(
        _timestamp_buffer(summer_ms), [False], 1, precision=FieldType.C_TIMESTAMP_MILLI, timezone=london
    )[0]
    assert lon_winter.isoformat() == "2024-01-01T00:00:00+00:00"
    assert lon_summer.isoformat() == "2024-07-01T01:00:00+01:00"
