"""HTTP contract for the local in-memory server."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
from collections.abc import AsyncIterator
from datetime import datetime, timedelta
from typing import Any

import pytest
from httpx import ASGITransport, AsyncClient
from starlette.types import Message, Receive, Scope, Send

from prompt_server.jobs.prompt_job_record import PromptJobRecord
from prompt_server.server.config import ServerSettings
from prompt_server.storage.mock_store import MockStore
from prompt_server.storage.store import StoreUnavailable
from tests.support import (
    AUTH, TOKEN_ENV, ControlledRunner, failure, job_detail, local_client, make_server, submit,
    success, until_status, wait,
)

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize(("method", "path"), [
    ("POST", "/prompt"), ("GET", "/prompt/1"), ("DELETE", "/prompt/1"),
    ("POST", "/prompt/1/retry"), ("GET", "/prompts"),
])
@pytest.mark.parametrize("authorization", [None, "Bearer incorrect", "Basic incorrect"])
async def test_every_job_route_requires_bearer(
    method: str, path: str, authorization: str | None,
) -> None:
    runner = ControlledRunner()
    async with local_client(make_server(runner), authorized=False) as client:
        headers = {} if authorization is None else {"Authorization": authorization}
        failure(await client.request(method, path, headers=headers), 401, "UNAUTHORIZED")
    assert runner.calls == []


@pytest.mark.parametrize("path", ["/docs", "/redoc", "/openapi.json"])
async def test_no_public_docs_or_schema(path: str) -> None:
    async with local_client(make_server(ControlledRunner()), authorized=False) as client:
        assert (await client.get(path)).status_code in {401, 404}


@pytest.mark.parametrize("body", [
    {}, {"prompt": None}, {"prompt": 1}, {"prompt": []}, {"prompt": ""}, {"prompt": " \t\n"},
    {"prompt": "zero\u0000byte"}, {"prompt": chr(0xD800)},
])
async def test_invalid_prompts_use_error_envelope(body: dict[str, object]) -> None:
    runner = ControlledRunner()
    async with local_client(make_server(runner)) as client:
        response = await client.post(
            "/prompt", content=json.dumps(body), headers={"Content-Type": "application/json"},
        )
        failure(response, 400, "INVALID_PROMPT")
        assert success(await client.get("/prompts"))["items"] == []
    assert runner.calls == []


@pytest.mark.parametrize("content", [b"{", b'{"prompt":"\xff"}'])
async def test_malformed_json_and_utf8_use_error_envelope(content: bytes) -> None:
    async with local_client(make_server(ControlledRunner())) as client:
        failure(
            await client.post("/prompt", content=content, headers={"Content-Type": "application/json"}),
            400, "INVALID_PROMPT",
        )


async def test_request_body_and_prompt_have_separate_byte_limits() -> None:
    settings = ServerSettings(bearer_token_env=TOKEN_ENV, max_body_bytes=64, max_prompt_bytes=8)
    runner = ControlledRunner()
    async with local_client(make_server(runner, settings=settings)) as client:
        await submit(client, "éééé")
        failure(await client.post("/prompt", json={"prompt": "ééééé"}), 400, "INVALID_PROMPT")
        oversized = b'{"prompt":"ok"}'.ljust(65, b" ")

        async def stream() -> AsyncIterator[bytes]:
            yield oversized[:20]
            yield oversized[20:]

        rejected = await client.post(
            "/prompt", content=stream(), headers={"Content-Type": "application/json"},
        )
        failure(rejected, 400, "INVALID_PROMPT")
        assert len(success(await client.get("/prompts"))["items"]) == 1


async def test_submit_preserves_text_returns_pending_and_creates_duplicates() -> None:
    runner = ControlledRunner()
    prompt = "  hello café\n"
    first = runner.script(prompt)
    async with local_client(make_server(runner)) as client:
        one = await submit(client, prompt)
        await wait(first.before)
        two = await submit(client, prompt)
        assert one["id"] != two["id"]
        assert one["prompt"] == two["prompt"] == prompt
        assert one["status"] == two["status"] == "PENDING"
        assert one["response"] == "" and one["error"] is None
        assert (await job_detail(client, two["id"]))["status"] == "PENDING"
        current = await asyncio.wait_for(job_detail(client, one["id"]), timeout=1)
        assert current["status"] == "PROCESSING" and current["started_at"]
        first.release()
        await until_status(client, two["id"], "DONE")
    assert runner.calls == [prompt, prompt]


async def test_losing_submission_response_does_not_cancel_committed_job() -> None:
    runner = ControlledRunner()
    held = runner.script("continues without HTTP")
    app = make_server(runner).build()
    sending = asyncio.Event()

    async def disconnectable(scope: Scope, receive: Receive, send: Send) -> None:
        async def guarded_send(message: Message) -> None:
            if scope["method"] == "POST" and message["type"] == "http.response.start":
                assert message["status"] == 202
                sending.set()
                await asyncio.Future()
            await send(message)

        await app(scope, receive, guarded_send)

    async with app.router.lifespan_context(app), AsyncClient(
        transport=ASGITransport(app=disconnectable), base_url="http://test", headers=AUTH,
    ) as client:
        request = asyncio.create_task(client.post("/prompt", json={"prompt": "continues without HTTP"}))
        try:
            await wait(sending)
            await wait(held.before)
        finally:
            request.cancel()
            with pytest.raises(asyncio.CancelledError):
                await request
        queued = success(await client.get("/prompts"))["items"]
        assert len(queued) == 1 and queued[0]["status"] == "PROCESSING"
        held.release()
        await until_status(client, queued[0]["id"], "DONE")


@pytest.mark.parametrize(("method", "path"), [
    ("GET", "/prompt/999"), ("DELETE", "/prompt/999"), ("POST", "/prompt/999/retry"),
])
async def test_unknown_id_is_not_found(method: str, path: str) -> None:
    async with local_client(make_server(ControlledRunner())) as client:
        failure(await client.request(method, path), 404, "PROMPT_NOT_FOUND")


async def test_cancel_pending_and_reject_cancel_or_retry_in_wrong_state() -> None:
    runner = ControlledRunner()
    busy = runner.script("busy")
    async with local_client(make_server(runner)) as client:
        in_flight = await submit(client, "busy")
        await wait(busy.before)
        queued = await submit(client, "queued")
        pending_url = f"/prompt/{queued['id']}"
        running_url = f"/prompt/{in_flight['id']}"
        failure(await client.delete(running_url), 409, "CANCEL_NOT_ALLOWED")
        failure(await client.post(pending_url + "/retry"), 409, "RETRY_NOT_ALLOWED")
        cancelled = success(await client.delete(pending_url))
        assert cancelled["status"] == "CANCELLED" and cancelled["finished_at"]
        assert cancelled == await job_detail(client, queued["id"])
        failure(await client.delete(pending_url), 409, "CANCEL_NOT_ALLOWED")
        failure(await client.post(pending_url + "/retry"), 409, "RETRY_NOT_ALLOWED")
        busy.release()
        await until_status(client, in_flight["id"], "DONE")
        failure(await client.post(running_url + "/retry"), 409, "RETRY_NOT_ALLOWED")
    assert runner.calls == ["busy"]


async def test_retry_preserves_id_list_position_and_is_explicit() -> None:
    runner = ControlledRunner()
    initial = runner.script("first", error=RuntimeError("private diagnostic"))
    second = runner.script("second")
    async with local_client(make_server(runner)) as client:
        job = await submit(client, "first")
        await wait(initial.before)
        await initial.emit("stdout", "preview")
        initial.release()
        failed = await until_status(client, job["id"], "ERROR")
        assert failed["response"] == "preview"
        assert failed["error"]["code"] == "RUNNER_FAILED"
        assert "private diagnostic" not in str(failed["error"])
        later = await submit(client, "second")
        await wait(second.before)
        assert runner.calls == ["first", "second"]
        url = f"/prompt/{job['id']}"
        failure(await client.delete(url), 409, "CANCEL_NOT_ALLOWED")
        results = await asyncio.gather(client.post(url + "/retry"), client.post(url + "/retry"))
        assert sorted(response.status_code for response in results) == [202, 409]
        accepted = success(next(response for response in results if response.status_code == 202), 202)
        failure(next(response for response in results if response.status_code == 409), 409, "RETRY_NOT_ALLOWED")
        assert accepted["id"] == job["id"] and accepted["created_at"] == job["created_at"]
        assert accepted["status"] == "PENDING" and accepted["response"] == ""
        assert accepted["error"] is accepted["started_at"] is accepted["finished_at"] is None
        page = success(await client.get("/prompts"))
        assert [entry["id"] for entry in page["items"]] == [later["id"], job["id"]]
        second.release()
        await until_status(client, job["id"], "DONE")
    assert runner.calls == ["first", "second", "first"]


async def test_list_contains_only_metadata_and_applies_all_filters() -> None:
    runner = ControlledRunner()
    bad = runner.script("bad", error=RuntimeError("detail"))
    bad.release()
    gate = runner.script("held")
    async with local_client(make_server(runner)) as client:
        completed = await submit(client, "ok")
        await until_status(client, completed["id"], "DONE")
        failed = await submit(client, "bad")
        await until_status(client, failed["id"], "ERROR")
        held = await submit(client, "held")
        await wait(gate.before)
        cancelled = await submit(client, "cancel")
        success(await client.delete(f"/prompt/{cancelled['id']}"))
        states = [("status", "ERROR"), ("status", "CANCELLED")]
        page = success(await client.get("/prompts", params=states))
        assert [entry["id"] for entry in page["items"]] == [cancelled["id"], failed["id"]]
        for entry in page["items"]:
            assert {"id", "status", "created_at", "started_at", "finished_at"} <= entry.keys()
            assert not {"prompt", "response", "enqueue_sequence"} & entry.keys()
        assert page["items"][1]["error"]["code"] == "RUNNER_FAILED"
        detail = await job_detail(client, completed["id"])
        assert detail["prompt"] == detail["response"] == "ok"
        start = datetime.fromisoformat(failed["created_at"])
        just_after = (start + timedelta(seconds=1)).isoformat()
        filters = states + [
            ("error_code", "RUNNER_FAILED"), ("created_from", start.isoformat()),
            ("created_before", just_after),
        ]
        result = success(await client.get("/prompts", params=filters))
        assert [entry["id"] for entry in result["items"]] == [failed["id"]]
        empty = success(await client.get("/prompts", params={"created_before": start.isoformat(), "status": "ERROR"}))
        assert empty == {"items": [], "next_cursor": None}
        gate.release()
        await until_status(client, held["id"], "DONE")


async def get_page(client: AsyncClient, **params: str | int) -> dict[str, Any]:
    return success(await client.get("/prompts", params=params))


async def test_cursor_pages_without_duplicates_when_new_jobs_arrive() -> None:
    async with local_client(make_server(ControlledRunner())) as client:
        older = [await submit(client, f"job {i}") for i in range(3)]
        first = await get_page(client, limit=2)
        assert [job["id"] for job in first["items"]] == [older[2]["id"], older[1]["id"]]
        assert isinstance(first["next_cursor"], str) and first["next_cursor"]
        await submit(client, "newer")
        next_page = await get_page(client, limit=2, cursor=first["next_cursor"])
        assert [job["id"] for job in next_page["items"]] == [older[0]["id"]]
        assert next_page["next_cursor"] is None


async def test_status_filter_cursor_keeps_its_label_based_format() -> None:
    """Numeric job codes must not change how existing filtered cursors decode."""
    filters = json.dumps([["DONE", "ERROR"], None, None, None], ensure_ascii=True)
    digest = hashlib.sha256(filters.encode("ascii")).hexdigest()
    cursor = base64.urlsafe_b64encode(f"1:100:{digest}".encode("ascii")).decode("ascii").rstrip("=")
    runner = ControlledRunner()
    async with local_client(make_server(runner)) as client:
        job = await submit(client, "stable cursor")
        await until_status(client, job["id"], "DONE")
        page = success(await client.get("/prompts", params=[("status", "ERROR"), ("status", "DONE"), ("cursor", cursor)]))
        assert [item["status"] for item in page["items"]] == ["DONE"]


async def test_list_default_limit_and_explicit_maximum() -> None:
    async with local_client(make_server(ControlledRunner())) as client:
        for i in range(51):
            await submit(client, str(i))
        page = await get_page(client)
        assert len(page["items"]) == 50 and page["next_cursor"]
        assert len((await get_page(client, limit=200))["items"]) == 51


@pytest.mark.parametrize("params", [
    {"status": "UNKNOWN"}, {"status": ""}, {"limit": 0}, {"limit": 201}, {"limit": "1.5"},
    {"created_from": "2026-01-01"}, {"created_before": "2026-01-01T01:00:00"},
    {"created_before": "2026-01-01T01:00:00+01:99"},
    {"created_from": "2026-01-02T00:00:00Z", "created_before": "2026-01-01T00:00:00Z"},
    {"cursor": "not a server cursor"},
])
async def test_invalid_queries_use_error_envelope(params: dict[str, str | int]) -> None:
    async with local_client(make_server(ControlledRunner())) as client:
        failure(await client.get("/prompts", params=params), 400, "INVALID_QUERY")


async def test_unavailable_store_does_not_acknowledge_submission() -> None:
    class Unavailable(MockStore):
        """Simulate a store that cannot persist submitted jobs."""

        async def create(self, prompt: str, *, agent: str) -> PromptJobRecord:
            """Fail the write with a diagnostic that must stay out of HTTP responses."""
            raise StoreUnavailable("sensitive diagnostics")

    runner = ControlledRunner()
    async with local_client(make_server(runner, store_factory=Unavailable)) as client:
        error = failure(await client.post("/prompt", json={"prompt": "no"}), 503, "STORE_FAILED")
        assert "sensitive diagnostics" not in error["message"]
    assert runner.calls == []
