import dataclasses

import pytest

from mini_lakehouse.lakehouse import writer_lock
from mini_lakehouse.settings import Settings


def test_second_writer_waits_then_times_out(tmp_path):
    settings = dataclasses.replace(Settings.from_env(), lock_path=tmp_path / "lock")
    with (
        writer_lock(settings),
        pytest.raises(TimeoutError),
        writer_lock(settings, timeout_seconds=0.3),
    ):
        pass
    with writer_lock(settings, timeout_seconds=0.3):  # free again after release
        pass
