"""Keep the supported store import paths pointed at the same implementations."""


def test_concrete_stores_live_in_the_stores_package() -> None:
    """Re-export the specialized backends from their existing public paths."""
    from prompt_server import MockStore as PublicMockStore
    from prompt_server.storage.mock_store import MockStore as LegacyMockStore
    from prompt_server.storage.sqlite import SQLitePromptStore as LegacySQLitePromptStore
    from prompt_server.storage.stores import MockStore, SQLitePromptStore
    from prompt_server.storage.stores.mock_store import MockStore as ConcreteMockStore
    from prompt_server.storage.stores.sqlite_store import SQLitePromptStore as ConcreteSQLitePromptStore

    assert PublicMockStore is LegacyMockStore is MockStore is ConcreteMockStore
    assert LegacySQLitePromptStore is SQLitePromptStore is ConcreteSQLitePromptStore


def test_prompt_store_has_a_named_contract_module() -> None:
    """Preserve the public contract and compatibility imports after the move."""
    from prompt_server import PromptStore as PublicPromptStore
    from prompt_server.storage.prompt_store import PromptStore, StoreUnavailable
    from prompt_server.storage.store import PromptStore as LegacyPromptStore
    from prompt_server.storage.store import StoreUnavailable as LegacyStoreUnavailable

    assert PublicPromptStore is LegacyPromptStore is PromptStore
    assert LegacyStoreUnavailable is StoreUnavailable


def test_job_record_is_the_same_type_through_legacy_imports() -> None:
    """Keep old imports without exposing a second normalized model."""
    from dataclasses import is_dataclass

    from prompt_server.jobs.prompt_job import PromptJob
    from prompt_server.jobs.prompt_job_record import PromptJobRecord
    from prompt_server.storage.store import Job

    assert PromptJob is Job is PromptJobRecord
    assert is_dataclass(PromptJobRecord)
