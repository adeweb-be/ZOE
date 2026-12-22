"""Acceptance test of `zoe serve` in the harness.

The harness measures `zoe-server`: an unmodified ZEO client, through the
`<zeoclient>` section, of a `zoe serve` that the harness starts on a store
in its work directory, with its default settings. Several processes can
use it, so it runs in the cells of ZEO, threads and processes. The harness
finds the binary through `ZOE_BINARY`, or else as `target/release/zoe` of
the repository, and builds it there when it is missing.

The test runs a tiny profile in place of the quick set.
"""

import pathlib

import jsonschema
from shootout import KB, Cell, Profile, run
from shootout.storages import STORAGES, zconfig

SCHEMA_PATH = pathlib.Path(__file__).parents[2] / "schema" / "results.schema.json"
SCENARIOS = {"add", "update", "read_cold", "read_warm", "read_hot"}
TINY = Profile(
    cells=(Cell("threads", 2, KB), Cell("processes", 2, KB)),
    processes=1,
    values=1,
)


def cells(result):
    return {
        (s["name"], s["mode"], s["concurrency"], s["object_size"])
        for s in result["scenarios"]
    }


def test_zoe_server_is_a_storage_of_the_harness():
    storage = STORAGES["zoe-server"]
    assert storage.name == "zoe-server"
    assert storage.multi_process is True
    assert storage.needs_dsn is False


def test_the_configuration_is_a_zeoclient_of_zoe_serve(tmp_path):
    import ZODB.config
    from ZEO.ClientStorage import ClientStorage

    with zconfig(STORAGES["zoe-server"], tmp_path, None) as text:
        assert "<zeoclient>" in text
        db = ZODB.config.databaseFromString(text)
        try:
            assert isinstance(db.storage, ClientStorage)
            # zoe serve supports undo: its get_info says so.
            assert db.storage.supportsUndo() is True
            with db.transaction() as connection:
                connection.root()["value"] = 1
        finally:
            db.close()
    # The store lives in the work directory.
    assert any(path.name == "zoe.redb" for path in tmp_path.rglob("zoe.redb"))


def test_zoe_server_runs_in_the_cells_of_zeo(tiny, schema, tmp_path):
    results = {
        storage: run(storage, quick=True, workdir=tmp_path / storage)
        for storage in ("zeo", "zoe-server")
    }
    for storage, result in results.items():
        jsonschema.validate(result, schema)
        assert result["storage"] == storage
        assert SCENARIOS <= {s["name"] for s in result["scenarios"]}
        for scenario in result["scenarios"]:
            assert scenario["ops_per_second"] > 0
    assert cells(results["zoe-server"]) == cells(results["zeo"])
