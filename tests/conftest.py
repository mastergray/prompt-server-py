"""Hermetic environment shared by HTTP acceptance cases."""

import pytest

from tests.support import TOKEN, TOKEN_ENV


@pytest.fixture(autouse=True)
def server_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(TOKEN_ENV, TOKEN)
