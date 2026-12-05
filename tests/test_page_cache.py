import os

import pytest

from runners import page_cache


def test_resident_and_evict(tmp_path):
    f = tmp_path / "data.bin"
    f.write_bytes(os.urandom(4 << 20))
    f.read_bytes()
    assert page_cache.resident_fraction([f]) == 1.0
    page_cache.evict([tmp_path])  # directories are walked
    after = page_cache.resident_fraction([f])
    if after > 0.5:
        pytest.skip("filesystem keeps pages resident (tmpfs?)")
    assert after < 0.05
    f.read_bytes()
    assert page_cache.resident_fraction([f]) == 1.0


def test_empty_and_missing(tmp_path):
    (tmp_path / "empty").write_bytes(b"")
    assert page_cache.resident_fraction([tmp_path / "empty", tmp_path / "missing"]) == 0.0
    page_cache.evict([tmp_path / "missing"])
