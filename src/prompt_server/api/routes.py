"""HTTP policy, public job serialization, and built-in routes."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import re
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Annotated, Literal, Protocol

from fastapi import Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel
from starlette.datastructures import Headers, QueryParams
from starlette.exceptions import HTTPException
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ..jobs.prompt_job_error import PromptJobError  # Use a stable job error for failures and rejections.
from ..jobs.prompt_job_record import PromptJobRecord  # Serialize normalized job records without querying storage.
from ..storage.prompt_store_filters import PromptStoreFilters  # Specify jobs to list.
from ..storage.prompt_store_page import PromptStorePage  # Type paginated job results.
from ..storage.prompt_store import StoreUnavailable

_RFC3339 = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]+)?(?:[Zz]|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)
_DIGITS = re.compile(r"[0-9]+")
_OPERATION_STATUS = {
    "PROMPT_NOT_FOUND": 404,
    "RETRY_NOT_ALLOWED": 409,
    "CANCEL_NOT_ALLOWED": 409,
    "AGENT_NOT_REGISTERED": 409,
}


class JobService(Protocol):
    """Queue job operations exposed to built-in and custom routes."""

    async def submit(self, *, agent: str, prompt: str) -> PromptJobRecord:
        """Queue a job for the named agent and return its initial state."""
        ...

    async def read(self, job_id: int) -> PromptJobRecord:
        """Return the current state of an existing job."""
        ...

    async def list_jobs(self, *, filters: PromptStoreFilters, limit: int, before_id: int | None) -> PromptStorePage:
        """Return one filtered page of jobs, newest first."""
        ...

    async def cancel(self, job_id: int) -> PromptJobRecord:
        """Cancel a pending job before its agent starts."""
        ...

    async def retry(self, job_id: int) -> PromptJobRecord:
        """Requeue a failed job under its original ID."""
        ...


class PromptRequest(BaseModel):
    """Text input accepted by the prompt submission route."""

    prompt: str


class JobResponse(BaseModel):
    """The success envelope for job data returned by HTTP routes."""

    success: Literal[True]
    result: dict[str, object]


class PublicHTTPError(HTTPException):
    """An error whose fixed message and code can be returned to clients."""

    def __init__(self, status: int, code: str, message: str) -> None:
        """Attach a public error code and message to an HTTP status."""
        super().__init__(status, detail=message)
        self.code = code


def get_job_service(request: Request) -> JobService:
    """Resolve the lifespan-owned queue through the public job interface."""
    return request.app.state.jobs


JobsDependency = Annotated[JobService, Depends(get_job_service)]


class RequestPolicy:
    """Authenticate every HTTP request before routing or reading a body."""

    def __init__(self, app: ASGIApp, *, max_body_bytes: int) -> None:
        """Wrap an ASGI app with the server's request body limit."""
        self._app = app
        self._max_body_bytes = max_body_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Enforce HTTP authentication and body limits without blocking lifespan events."""
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        app: FastAPI = scope["app"]
        # Reject an app that has not started, rather than accepting an
        # unauthenticated request on an ASGI host running without lifespan.
        token: bytes | None = getattr(app.state, "bearer_token", None)
        if token is None:
            await error_response(503, "STORE_FAILED", "The server is not available.")(scope, receive, send)
            return
        authorization = Headers(scope=scope).get("authorization", "").encode("latin-1")
        scheme, sep, credential = authorization.partition(b" ")
        if not sep or scheme.lower() != b"bearer" or not hmac.compare_digest(credential, token):
            response = error_response(
                401, "UNAUTHORIZED", "A valid bearer token is required.", headers={"WWW-Authenticate": "Bearer"},
            )
            await response(scope, receive, send)
            return
        received = 0

        async def limited_receive() -> Message:
            # Count chunks actually consumed, including bodies that don't
            # advertise a Content-Length.
            nonlocal received
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > self._max_body_bytes:
                    raise PublicHTTPError(400, "INVALID_PROMPT", "The request body is too large.")
            return message

        await self._app(scope, limited_receive, send)


def error_response(
    status: int, code: str, message: str, *, headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    return JSONResponse(
        {"success": False, "result": {"code": code, "message": message}}, status_code=status, headers=headers,
    )


def install_error_handlers(app: FastAPI) -> None:
    """Return the public envelope instead of exposing framework diagnostics."""

    @app.exception_handler(RequestValidationError)
    async def validation_error(request: Request, error: RequestValidationError) -> JSONResponse:
        body_error = any(detail["loc"] and detail["loc"][0] == "body" for detail in error.errors())
        if body_error:
            return error_response(400, "INVALID_PROMPT", "The request body is invalid.")
        return error_response(400, "INVALID_QUERY", "A path or query parameter is invalid.")

    @app.exception_handler(PromptJobError)
    async def job_error(request: Request, error: PromptJobError) -> JSONResponse:
        return error_response(_OPERATION_STATUS.get(error.label, 400), error.label, str(error))

    @app.exception_handler(StoreUnavailable)
    async def store_error(request: Request, error: StoreUnavailable) -> JSONResponse:
        return error_response(503, "STORE_FAILED", "The job store is unavailable.")

    @app.exception_handler(HTTPException)
    async def http_error(request: Request, error: HTTPException) -> JSONResponse:
        if isinstance(error, PublicHTTPError):
            return error_response(error.status_code, error.code, str(error.detail))
        status = error.status_code
        if status == 404:
            return error_response(status, "NOT_FOUND", "No route matches the request.")
        if status == 405:
            return error_response(
                status, "METHOD_NOT_ALLOWED", "The route does not support this method.", headers=error.headers,
            )
        if status == 400:
            return error_response(status, "INVALID_PROMPT", "The request body is invalid.")
        return error_response(status, "HTTP_ERROR", "The request could not be completed.", headers=error.headers)


async def submit_prompt(body: PromptRequest, jobs: JobsDependency) -> JobResponse:
    return JobResponse(success=True, result=serialize_job(await jobs.submit(agent="prompt", prompt=body.prompt)))


async def read_prompt(id: int, jobs: JobsDependency) -> JobResponse:
    return JobResponse(success=True, result=serialize_job(await jobs.read(id)))


async def cancel_prompt(id: int, jobs: JobsDependency) -> JobResponse:
    return JobResponse(success=True, result=serialize_job(await jobs.cancel(id)))


async def retry_prompt(id: int, jobs: JobsDependency) -> JobResponse:
    return JobResponse(success=True, result=serialize_job(await jobs.retry(id)))


async def list_prompts(request: Request, jobs: JobsDependency) -> JobResponse:
    filters, limit, before_id = _read_query(request.query_params)
    page = await jobs.list_jobs(filters=filters, limit=limit, before_id=before_id)
    return JobResponse(success=True, result={
        "items": [serialize_job(job, metadata_only=True) for job in page.items],
        "next_cursor": None if page.next_before_id is None else _encode_cursor(page.next_before_id, filters),
    })


def serialize_job(job: PromptJobRecord, *, metadata_only: bool = False) -> dict[str, object]:
    """Project a stored job to a public detail or list item."""
    fields: dict[str, object] = {
        "id": job.id, "status": job.status_label, "created_at": job.created_at.isoformat(),
        "started_at": job.started_at.isoformat() if job.started_at else None,
        "finished_at": job.finished_at.isoformat() if job.finished_at else None,
        "error": {"code": job.error.label, "message": job.error.message} if job.error else None,
    }
    if not metadata_only:
        fields.update(prompt=job.prompt, response=job.response)
    return fields


def _read_query(params: QueryParams) -> tuple[PromptStoreFilters, int, int | None]:
    def single(name: str) -> str | None:
        values = params.getlist(name)
        if len(values) > 1 or (values and not values[0]):
            raise ValueError
        return values[0] if values else None

    try:
        limit_value = single("limit") or "50"
        if not _DIGITS.fullmatch(limit_value) or not 1 <= (limit := int(limit_value)) <= 200:
            raise ValueError
        statuses = frozenset(params.getlist("status"))
        if not statuses.issubset(PromptJobRecord.STATUS):
            raise ValueError
        filters = PromptStoreFilters(
            statuses=statuses,
            error_code=single("error_code"),
            created_from=_timestamp(single("created_from")),
            created_before=_timestamp(single("created_before")),
        )
        if filters.created_from is not None and filters.created_before is not None:
            if filters.created_from >= filters.created_before:
                raise ValueError
        cursor = single("cursor")
        return filters, limit, _decode_cursor(cursor, filters) if cursor is not None else None
    except (KeyError, ValueError, OverflowError, binascii.Error):
        raise PublicHTTPError(400, "INVALID_QUERY", "The list filters or cursor are invalid.") from None


def _timestamp(value: str | None) -> datetime | None:
    if value is None:
        return None
    if not _RFC3339.fullmatch(value):
        raise ValueError
    return datetime.fromisoformat(value.upper()).astimezone(UTC)


def _filter_digest(filters: PromptStoreFilters) -> str:
    data = json.dumps([
        sorted(filters.statuses), filters.error_code,
        filters.created_from.isoformat() if filters.created_from else None,
        filters.created_before.isoformat() if filters.created_before else None,
    ], ensure_ascii=True)
    return hashlib.sha256(data.encode("ascii")).hexdigest()


def _encode_cursor(job_id: int, filters: PromptStoreFilters) -> str:
    # Use a stable ID instead of a row offset so new jobs and retries don't
    # shift the boundary. The filter digest binds the cursor to its query.
    payload = f"1:{job_id}:{_filter_digest(filters)}"
    return base64.urlsafe_b64encode(payload.encode("ascii")).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str, filters: PromptStoreFilters) -> int:
    if len(cursor) > 128:
        raise ValueError
    raw = base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True)
    version, id_value, fingerprint = raw.decode("ascii").split(":")
    if version != "1" or not _DIGITS.fullmatch(id_value) or id_value.startswith("0"):
        raise ValueError
    job_id = int(id_value)
    if fingerprint != _filter_digest(filters) or cursor != _encode_cursor(job_id, filters):
        raise ValueError
    return job_id
