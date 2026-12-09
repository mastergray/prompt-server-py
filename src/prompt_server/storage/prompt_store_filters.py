"""Define the criteria for a paginated read."""

from dataclasses import dataclass, field  # Define optional storage query criteria.
from datetime import datetime  # Bound the original submission time.


@dataclass(frozen=True, slots=True)
class PromptStoreFilters:
    """Filter stored records using labels and storage-neutral search terms."""

    ###################
    # Instance Fields #
    ###################

    # Match any requested status or leave status unrestricted when empty:
    statuses: frozenset[str] = field(default_factory=frozenset)

    # Match a saved failure code exactly when supplied:
    error_code: str | None = None

    # Set inclusive lower and exclusive upper submission-time bounds:
    created_from: datetime | None = None
    created_before: datetime | None = None
