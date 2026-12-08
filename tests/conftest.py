"""Every test gets its own ORCA_LITE_HOME, so orca-lite's external state dirs never leak between tests (or into
the real ~/.local/state)."""
import pytest


@pytest.fixture(autouse=True)
def _isolated_state_home(tmp_path_factory, monkeypatch):
    monkeypatch.setenv("ORCA_LITE_HOME", str(tmp_path_factory.mktemp("orca-home")))
