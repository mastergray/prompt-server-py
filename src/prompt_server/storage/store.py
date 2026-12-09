"""Preserve previous imports for job data and the persistence contract."""

from types import SimpleNamespace  # Preserve legacy attribute lookup for job status.

from ..jobs.prompt_job_record import PromptJobRecord  # Preserve the existing names as aliases.
from ..jobs.prompt_job_error import PromptJobError as PromptJobError  # Keep the existing error type import.
from .prompt_store import PromptStore as PromptStore, StoreUnavailable as StoreUnavailable  # Re-export the contract.
from .prompt_store_filters import PromptStoreFilters as PromptStoreFilters  # Re-export filter criteria.
from .prompt_store_page import PromptStorePage as PromptStorePage  # Re-export pagination results.

Job = PromptJobRecord
PromptJob = PromptJobRecord
JobError = PromptJobError
JobOperationError = PromptJobError
JobFilters = PromptStoreFilters
JobPage = PromptStorePage
JobStatus = SimpleNamespace(**PromptJobRecord.STATUS)
