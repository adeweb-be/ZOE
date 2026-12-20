"""Tests of the vector indexes of `zoe.Storage` (ADR 0073)."""

import pytest


def test_the_storage_refuses_the_backend_qdrant_and_names_zoe_serve(tmp_path):
    import zoe

    with pytest.raises(ValueError, match="zoe serve"):
        zoe.Storage(str(tmp_path / "store"), vector_backend="qdrant")
    assert not (tmp_path / "store").exists()
