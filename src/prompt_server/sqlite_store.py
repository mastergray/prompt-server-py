"""SQLite backend contract scaffold for the tests-first baseline."""

from pathlib import Path
from types import TracebackType
from typing import Self

from .store import PromptStore


class SQLitePromptStore(PromptStore):
    """Open a database without running dispatcher recovery implicitly."""

    def __init__(self, path: Path) -> None:
        self._path = path

    async def __aenter__(self) -> Self:
        raise NotImplementedError("Milestone 2: open SQLite PromptStore")

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None,
    ) -> None:
        raise NotImplementedError("Milestone 2: close SQLite PromptStore")
