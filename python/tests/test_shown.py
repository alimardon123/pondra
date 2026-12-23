"""Addresses (pondra.inet) come back as text at any depth; a table without one comes back as it is. No server needed."""
import ipaddress
import os
import sys
import unittest

import pyarrow as pa

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from pondra.frame import _shown, shown_type  # noqa: E402

INET = {b"ARROW:extension:name": b"pondra.inet"}
IP_TYPE = pa.binary(17)


def addr(text):
    """An address as the lake stores it: family, then 16 bytes (an IPv4 one in the last 4)."""
    ip = ipaddress.ip_address(text)
    if ip.version == 4:
        return b"\x04" + bytes(12) + ip.packed
    return b"\x06" + ip.packed


def inet_field(name, nullable=True):
    return pa.field(name, IP_TYPE, nullable, metadata=INET)


class ShownTest(unittest.TestCase):
    def test_plain_column(self):
        t = pa.table({"ip": pa.array([addr("1.2.3.4"), None], IP_TYPE)}, schema=pa.schema([inet_field("ip")]))
        out = _shown(t)
        self.assertEqual(out.schema.field("ip").type, pa.string())
        self.assertEqual(out.column("ip").to_pylist(), ["1.2.3.4", None])

    def test_ipv6_and_mapped(self):
        vals = [addr("2001:db8::1"), addr("::ffff:1.2.3.4")]
        t = pa.table({"ip": pa.array(vals, IP_TYPE)}, schema=pa.schema([inet_field("ip")]))
        self.assertEqual(_shown(t).column("ip").to_pylist(), ["2001:db8::1", "::ffff:1.2.3.4"])

    def test_list_with_null_item_null_and_empty(self):
        typ = pa.list_(pa.field("item", IP_TYPE, True, metadata=INET))
        arr = pa.array([[addr("10.0.0.1"), None], None, []], typ)
        t = pa.table({"ips": arr})
        out = _shown(t)
        self.assertEqual(out.schema.field("ips").type, pa.list_(pa.string()))
        self.assertEqual(out.column("ips").to_pylist(), [["10.0.0.1", None], None, []])

    def test_struct_with_address_and_number(self):
        typ = pa.struct([pa.field("host", IP_TYPE, True, metadata=INET), pa.field("port", pa.int32())])
        arr = pa.array([{"host": addr("192.0.2.7"), "port": 22}, None], typ)
        out = _shown(pa.table({"s": arr}))
        self.assertEqual(out.column("s").to_pylist(), [{"host": "192.0.2.7", "port": 22}, None])

    def test_map_text_to_address(self):
        typ = pa.map_(pa.string(), pa.field("v", IP_TYPE, True, metadata=INET))
        arr = pa.array([[("a", addr("10.1.1.1")), ("b", addr("fe80::1"))], []], typ)
        # (the mark rides on the schema's field, as a lake's table carries it: pa.array drops it from a map's type)
        out = _shown(pa.Table.from_arrays([arr], schema=pa.schema([pa.field("m", typ)])))
        self.assertEqual(out.schema.field("m").type, pa.map_(pa.string(), pa.string()))
        self.assertEqual(out.column("m").to_pylist(), [[("a", "10.1.1.1"), ("b", "fe80::1")], []])

    def test_list_of_structs(self):
        typ = pa.list_(pa.struct([pa.field("ip", IP_TYPE, True, metadata=INET), pa.field("n", pa.int64())]))
        arr = pa.array([[{"ip": addr("8.8.8.8"), "n": 1}], None], typ)
        out = _shown(pa.table({"x": arr}))
        self.assertEqual(out.column("x").to_pylist(), [[{"ip": "8.8.8.8", "n": 1}], None])

    def test_sliced_table(self):
        t = pa.table({"ip": pa.array([addr("1.1.1.1"), addr("2.2.2.2"), addr("3.3.3.3")], IP_TYPE)},
                     schema=pa.schema([inet_field("ip")]))
        out = _shown(t.slice(1, 2))
        self.assertEqual(out.column("ip").to_pylist(), ["2.2.2.2", "3.3.3.3"])

    def test_table_without_address_is_the_same_object(self):
        t = pa.table({"a": [1, 2], "l": pa.array([[1], None], pa.list_(pa.int64()))})
        self.assertIs(_shown(t), t)
        self.assertIsNone(shown_type(pa.field("l", pa.list_(pa.int64()))))

    def test_shown_type_reads_only_the_schema(self):
        f = pa.field("l", pa.list_(pa.field("item", IP_TYPE, True, metadata=INET)))
        self.assertEqual(shown_type(f), pa.list_(pa.string()))


if __name__ == "__main__":
    unittest.main()
