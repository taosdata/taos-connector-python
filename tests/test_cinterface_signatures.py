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

"""Exercise binding registration and conversion without calling a database."""

import ctypes as ct
import importlib.util

import pytest

from taos import cinterface
from taos.field_v3 import TaosFieldAll


class NativeFunction(ct._CFuncPtr):
    """A CDLL-like function with no argument types until registration."""

    _flags_ = ct._FUNCFLAG_CDECL
    _restype_ = ct.c_int


class NativeLibrary:
    def __init__(self, version="3.4.4.2", missing=(), callbacks=None):
        self.missing = set(missing)
        self.functions = {}
        self.version = ct.create_string_buffer(version.encode())
        self.callbacks = dict(callbacks or {})
        self.callbacks["taos_get_client_info"] = ct.CFUNCTYPE(ct.c_void_p)(lambda: ct.addressof(self.version))
        self.noop = ct.CFUNCTYPE(ct.c_int)(lambda: 0)

    def __getattr__(self, name):
        if name in self.missing:
            raise AttributeError(name)
        if name not in self.functions:
            callback = self.callbacks.get(name, self.noop)
            self.functions[name] = NativeFunction(ct.cast(callback, ct.c_void_p).value)
        return self.functions[name]


@pytest.fixture
def load_interface(monkeypatch):
    def load(**kwargs):
        library = NativeLibrary(**kwargs)
        monkeypatch.setattr(ct, "CDLL", lambda *args, **kwargs: library)
        monkeypatch.setattr(cinterface.platform, "system", lambda: "Linux")
        spec = importlib.util.spec_from_file_location("taos._test_cinterface_signatures", cinterface.__file__)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    return load


def audited_signatures(module):
    """Prototypes transcribed from taos.h, with opaque handles represented as void*."""
    ptr, text, integer = ct.c_void_p, ct.c_char_p, ct.c_int
    out_int = ct.POINTER(integer)
    return {
        "taos_consume": (ptr,),
        "taos_unsubscribe": (ptr, integer),
        "taos_field_count": (ptr,),
        "taos_fetch_fields": (ptr,),
        "taos_fetch_fields_e": (ptr,),
        "taos_errno": (ptr,),
        "taos_errstr": (ptr,),
        "taos_stop_query": (ptr,),
        "taos_load_table_info": (ptr, text),
        "taos_validate_sql": (ptr, text),
        "taos_print_row": (text, ptr, ptr, integer),
        "taos_select_db": (ptr, text),
        "taos_stmt_init": (ptr,),
        "taos_stmt_init_with_reqid": (ptr, ct.c_int64),
        "taos_stmt_prepare": (ptr, text, ct.c_ulong),
        "taos_stmt_close": (ptr,),
        "taos_stmt_errstr": (ptr,),
        "taos_stmt_set_tbname": (ptr, text),
        "taos_stmt_set_tbname_tags": (ptr, text, ptr),
        "taos_stmt_is_insert": (ptr, out_int),
        "taos_stmt_num_params": (ptr, out_int),
        "taos_stmt_bind_param": (ptr, ptr),
        "taos_stmt_bind_param_batch": (ptr, ptr),
        "taos_stmt_bind_single_param_batch": (ptr, ptr, integer),
        "taos_stmt_add_batch": (ptr,),
        "taos_stmt_execute": (ptr,),
        "taos_stmt_use_result": (ptr,),
        "taos_stmt_affected_rows": (ptr,),
        "taos_stmt2_error": (ptr,),
        "taos_stmt2_prepare": (ptr, text, ct.c_ulong),
        "taos_stmt2_exec": (ptr, out_int),
        "taos_stmt2_close": (ptr,),
        "taos_stmt2_is_insert": (ptr, out_int),
        "taos_stmt2_get_fields": (ptr, out_int, ct.POINTER(ct.POINTER(module.TaosFieldAll))),
        "taos_stmt2_free_fields": (ptr, ct.POINTER(module.TaosFieldAll)),
        "taos_stmt2_result": (ptr,),
        "taos_schemaless_insert": (ptr, ct.POINTER(text), integer, integer, integer),
        "taos_schemaless_insert_ttl": (ptr, ct.POINTER(text), integer, integer, integer, ct.c_int32),
        "taos_schemaless_insert_with_reqid": (ptr, ct.POINTER(text), integer, integer, integer, ct.c_int64),
        "taos_schemaless_insert_ttl_with_reqid": (
            ptr,
            ct.POINTER(text),
            integer,
            integer,
            integer,
            ct.c_int32,
            ct.c_int64,
        ),
        "taos_schemaless_insert_raw": (ptr, text, integer, ct.POINTER(ct.c_int32), integer, integer),
        "taos_schemaless_insert_raw_with_reqid": (
            ptr,
            text,
            integer,
            ct.POINTER(ct.c_int32),
            integer,
            integer,
            ct.c_int64,
        ),
        "taos_schemaless_insert_raw_ttl": (ptr, text, integer, ct.POINTER(ct.c_int32), integer, integer, ct.c_int32),
        "taos_schemaless_insert_raw_ttl_with_reqid": (
            ptr,
            text,
            integer,
            ct.POINTER(ct.c_int32),
            integer,
            integer,
            ct.c_int32,
            ct.c_int64,
        ),
        "taos_get_table_vgId": (ptr, text, text, out_int),
        "tmq_get_res_type": (ptr,),
        "tmq_get_vgroup_offset": (ptr,),
        "tmq_get_topic_assignment": (ptr, text, ct.POINTER(ptr), ct.POINTER(ct.c_int32)),
        "tmq_offset_seek": (ptr, text, ct.c_int32, ct.c_int64),
        "tmq_committed": (ptr, text, ct.c_int32),
        "tmq_position": (ptr, text, ct.c_int32),
    }


def test_audited_bindings_register_native_signatures(load_interface):
    module = load_interface()
    for name, signature in audited_signatures(module).items():
        function = getattr(module._libtaos, name)
        assert function.argtypes == signature, name
    assert module._libtaos.taos_stmt2_free_fields.restype is None


@pytest.mark.parametrize("reqid", [2**40 + 123, 2**63 - 1])
def test_statement_request_id_reaches_native_call_intact(load_interface, reqid):
    seen = []
    handle = 2**40 + 7 if ct.sizeof(ct.c_void_p) == 8 else 7

    @ct.CFUNCTYPE(ct.c_void_p, ct.c_void_p, ct.c_int64)
    def init(connection, request_id):
        seen.append((connection, request_id))
        return handle

    module = load_interface(callbacks={"taos_stmt_init_with_reqid": init})
    assert module.taos_stmt_init_with_reqid(handle, reqid).value == handle
    assert seen == [(handle, reqid)]


def test_stmt2_output_pointers_and_field_release(load_interface):
    fields = (TaosFieldAll * 1)()
    fields[0]._name = b"voltage"
    fields[0]._type = 4
    released = []

    @ct.CFUNCTYPE(ct.c_int, ct.c_void_p, ct.POINTER(ct.c_int), ct.POINTER(ct.POINTER(TaosFieldAll)))
    def get_fields(stmt, count, output):
        count[0] = 1
        output[0] = fields
        return 0

    @ct.CFUNCTYPE(None, ct.c_void_p, ct.POINTER(TaosFieldAll))
    def free_fields(stmt, output):
        released.append(ct.addressof(output.contents))

    @ct.CFUNCTYPE(ct.c_int, ct.c_void_p, ct.POINTER(ct.c_int))
    def execute(stmt, affected):
        affected[0] = 37
        return 0

    module = load_interface(
        callbacks={
            "taos_stmt2_get_fields": get_fields,
            "taos_stmt2_free_fields": free_fields,
            "taos_stmt2_exec": execute,
        }
    )
    count, result = module.taos_stmt2_get_fields(ct.c_void_p(1))
    assert count == 1
    assert result[0].name == "voltage"
    assert released == [ct.addressof(fields)]
    assert module.taos_stmt2_exec(ct.c_void_p(1)) == 37


@pytest.mark.parametrize("raw", [False, True])
@pytest.mark.parametrize("ttl", [False, True])
def test_schemaless_request_id_and_output_conversion(load_interface, raw, ttl):
    name = "taos_schemaless_insert" + ("_raw" if raw else "") + ("_ttl" if ttl else "") + "_with_reqid"
    signature = [ct.c_void_p, ct.c_char_p if raw else ct.POINTER(ct.c_char_p), ct.c_int]
    if raw:
        signature.append(ct.POINTER(ct.c_int32))
    signature += [ct.c_int, ct.c_int]
    if ttl:
        signature.append(ct.c_int32)
    signature.append(ct.c_int64)
    seen = []

    @ct.CFUNCTYPE(ct.c_void_p, *signature)
    def insert(*args):
        if raw:
            args[3][0] = 1
        seen.append((args[1] if raw else args[1][0], args[-1]))
        return 1

    @ct.CFUNCTYPE(ct.c_int, ct.c_void_p)
    def affected_rows(result):
        return 1

    module = load_interface(callbacks={name: insert, "taos_affected_rows": affected_rows})
    line = "meters value=1i 1000"
    args = [ct.c_void_p(1), line if raw else [line], 1, 0]
    if ttl:
        args.append(3600)
    args.append(2**40 + 123)
    assert getattr(module, name)(*args) == 1
    assert seen == [(line.encode(), 2**40 + 123)]


def test_tmq_assignment_and_64_bit_offsets(load_interface):
    assignments = (cinterface.TmqTopicAssignment * 1)()
    assignments[0]._vg_id = 7
    assignments[0]._current_offset = 2**40 + 1
    assignments[0]._begin = 2**40
    assignments[0]._end = 2**40 + 2
    released = []

    @ct.CFUNCTYPE(ct.c_int32, ct.c_void_p, ct.c_char_p, ct.POINTER(ct.c_void_p), ct.POINTER(ct.c_int32))
    def get_assignment(consumer, topic, output, count):
        output[0] = ct.addressof(assignments)
        count[0] = 1
        return 0

    @ct.CFUNCTYPE(None, ct.c_void_p)
    def free_assignment(output):
        released.append(output)

    @ct.CFUNCTYPE(ct.c_int64, ct.c_void_p)
    def get_offset(result):
        return 2**40 + 1

    module = load_interface(
        callbacks={
            "tmq_get_topic_assignment": get_assignment,
            "tmq_free_assignment": free_assignment,
            "tmq_get_vgroup_offset": get_offset,
        }
    )
    assert module.tmq_get_topic_assignment(ct.c_void_p(1), "topic") == [(7, 2**40 + 1, 2**40, 2**40 + 2)]
    assert released == [ct.addressof(assignments)]
    assert module.tmq_get_vgroup_offset(ct.c_void_p(1)) == 2**40 + 1


def test_invalid_handle_is_rejected_before_native_call(load_interface):
    module = load_interface()
    with pytest.raises(ct.ArgumentError):
        module.taos_errno(ct.c_double(1.5))


@pytest.mark.parametrize("version", ["2.6.0.0", "3.0.0.0", "3.4.4.2"])
def test_missing_optional_symbols_remain_importable(load_interface, version):
    optional = {
        "taos_consume",
        "taos_unsubscribe",
        "taos_fetch_fields_e",
        "taos_stmt_init_with_reqid",
        "taos_stmt2_error",
        "taos_stmt2_init",
        "taos_stmt2_prepare",
        "taos_stmt2_bind_param",
        "taos_stmt2_exec",
        "taos_stmt2_close",
        "taos_stmt2_is_insert",
        "taos_stmt2_get_fields",
        "taos_stmt2_free_fields",
        "taos_stmt2_result",
        "taos_schemaless_insert_ttl",
        "taos_schemaless_insert_ttl_with_reqid",
        "taos_schemaless_insert_with_reqid",
        "taos_schemaless_insert_raw",
        "taos_schemaless_insert_raw_with_reqid",
        "taos_schemaless_insert_raw_ttl",
        "taos_schemaless_insert_raw_ttl_with_reqid",
        "taos_get_table_vgId",
        "tmq_get_res_type",
        "tmq_get_vgroup_offset",
        "tmq_get_topic_assignment",
        "tmq_offset_seek",
        "tmq_committed",
        "tmq_position",
    }
    module = load_interface(version=version, missing=optional)
    assert optional <= module._UNSUPPORTED.keys()
    with pytest.raises(module.InterfaceError, match="taos_stmt2_prepare"):
        module.taos_stmt2_prepare(ct.c_void_p(1), "select 1")
