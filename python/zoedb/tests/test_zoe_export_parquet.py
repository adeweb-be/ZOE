"""Acceptance test: DuckDB reads the file of `zoe export --parquet`.

`zoe export --parquet FILE --path STORE --class CLASS --attribute NAME...`
writes one row for each current record of the class, with the columns
`oid` and `tid` and one column for each named attribute. It reads the
records with zoe-pickle, without Python. DuckDB reads the file, and for
each row the values equal the attributes that a `ZODB.DB` on the same
store gives for that oid:

- a boolean, an int, a float, a str and a bytes value are the same value;
- a naive `datetime` is a timestamp, and an aware `datetime` and a Zope
  `DateTime` are timestamps adjusted to UTC, the same instant;
- a persistent reference is the oid of its target;
- a list, and a column whose values have several types, are the JSON of
  Loupe for each value;
- `None` and a missing attribute are null.

The lock file holds a wheel of DuckDB for some interpreters only. On the
others the test is skipped, and the reason names the interpreter.
"""

import datetime
import json
import subprocess
import sys
import sysconfig

import pytest
import pytz
import transaction
import ZODB
from DateTime import DateTime
from persistent import Persistent
from ZODB.utils import p64, u64

import zoe
from zoe.testing import ZoeServer

try:
    import duckdb
except ImportError:
    duckdb = None

FREE_THREADED = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))
INTERPRETER = f"CPython {sys.version_info[0]}.{sys.version_info[1]}" + (
    "t" if FREE_THREADED else ""
)

pytestmark = pytest.mark.skipif(
    duckdb is None,
    reason=f"the lock file holds no duckdb wheel for {INTERPRETER}",
)

# The attributes that the export names, with the type that DuckDB gives
# each column.
COLUMNS = {
    "oid": "UBIGINT",
    "tid": "UBIGINT",
    "flag": "BOOLEAN",
    "count": "BIGINT",
    "ratio": "DOUBLE",
    "title": "VARCHAR",
    "data": "BLOB",
    "when": "TIMESTAMP",
    "stamp": "TIMESTAMP WITH TIME ZONE",
    "moment": "TIMESTAMP WITH TIME ZONE",
    "target": "UBIGINT",
    "tags": "VARCHAR",
    "mixed": "VARCHAR",
    "big": "VARCHAR",
    "missing": "VARCHAR",
}
NAMED = [name for name in COLUMNS if name not in ("oid", "tid")]

# The columns that hold the JSON of Loupe.
JSON = {"tags", "mixed", "big", "missing"}

EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.UTC)
MICROSECOND = datetime.timedelta(microseconds=1)


class Item(Persistent):
    """The class that the test exports. It has no class attribute, so a
    missing attribute is missing for Python too."""


class Other(Persistent):
    """A class that the test does not export."""


def build(path):
    """Write the items and an object of another class into a new store."""
    db = ZODB.DB(zoe.Storage(str(path)))
    try:
        with db.transaction() as conn:
            other = Other()
            other.title = "other"
            first = Item()
            first.flag = True
            first.count = 7
            first.ratio = 0.5
            first.title = "first"
            first.data = b"\x00\x01"
            first.when = datetime.datetime(2024, 1, 2, 3, 4, 5, 6)
            first.stamp = DateTime("2024/01/02 03:04:05.25 UTC")
            plus_one = datetime.timezone(datetime.timedelta(hours=1))
            first.moment = datetime.datetime(2024, 1, 2, 4, 4, 5, tzinfo=plus_one)
            first.target = other
            first.tags = [1, "a"]
            first.mixed = 1
            first.big = 2**70
            first.missing = None
            first.secret = "SECRET-MARK"
            second = Item()
            second.flag = False
            second.count = -9
            second.ratio = -2.25
            second.title = "second"
            second.data = b""
            second.when = datetime.datetime(1999, 12, 31, 23, 59, 59, 999999)
            second.stamp = DateTime("2024/01/02 04:04:05 GMT+1")
            second.moment = pytz.utc.localize(datetime.datetime(2024, 1, 2, 3, 4, 5))
            second.target = first
            second.tags = []
            second.mixed = "text"
            second.big = 1
            conn.root()["items"] = [first, second]
            conn.root()["other"] = other
        with db.transaction() as conn:
            conn.root()["items"][0].count = 8
    finally:
        db.close()


def export(path, out):
    """Run `zoe export` on the store `path` into the file `out`."""
    command = [
        ZoeServer.binary(),
        "export",
        "--parquet",
        str(out),
        "--path",
        str(path),
        "--class",
        f"{Item.__module__}.Item",
        "--attribute",
        *NAMED,
    ]
    return subprocess.run(command, capture_output=True, text=True, timeout=120)


def from_loupe(value):
    """Return the Python value of the JSON of Loupe `value`, for the values
    of this test: plain JSON, and `{"$int": TEXT}` for an int beyond
    2^53."""
    if isinstance(value, dict) and set(value) == {"$int"}:
        return int(value["$int"], 0)
    if isinstance(value, list):
        return [from_loupe(item) for item in value]
    return value


def expected(value):
    """Return `value` as the JSON of Loupe gives it back: a tuple is a
    list."""
    if isinstance(value, (list, tuple)):
        return [expected(item) for item in value]
    return value


def test_duckdb_reads_the_values_that_zodb_gives(tmp_path):
    store, out = tmp_path / "store", tmp_path / "items.parquet"
    build(store)

    result = export(store, out)
    assert result.returncode == 0, result.stderr
    for mark in ("secret", "SECRET-MARK"):
        assert mark not in result.stdout + result.stderr
        assert mark.encode() not in out.read_bytes()

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    query = "DESCRIBE SELECT * FROM read_parquet(?)"
    described = con.execute(query, [str(out)]).fetchall()
    assert {row[0]: row[1] for row in described} == COLUMNS
    cursor = con.execute("SELECT * FROM read_parquet(?) ORDER BY oid", [str(out)])
    names = [column[0] for column in cursor.description]
    rows = [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]

    db = ZODB.DB(zoe.Storage(str(store), read_only=True))
    try:
        conn = db.open()
        items = conn.root()["items"]
        oids = sorted(u64(item._p_oid) for item in items)
        assert [row["oid"] for row in rows] == oids
        for row in rows:
            obj = conn.get(p64(row["oid"]))
            assert isinstance(obj, Item)
            # A ghost has no serial until it loads its state.
            obj._p_activate()
            assert row["tid"] == u64(obj._p_serial)
            for name in NAMED:
                value, cell = getattr(obj, name, None), row[name]
                where = f"{name} of oid {row['oid']}"
                if value is None:
                    assert cell is None, where
                elif name in JSON:
                    assert from_loupe(json.loads(cell)) == expected(value), where
                elif isinstance(value, DateTime):
                    assert (cell - EPOCH) // MICROSECOND == value.micros(), where
                elif isinstance(value, Persistent):
                    assert cell == u64(value._p_oid), where
                else:
                    assert type(cell) is type(value), where
                    assert cell == value, where
        conn.close()
        transaction.abort()
    finally:
        db.close()
