"""Prompt-cell execution helpers: caching, provider-aware request shaping, validate-and-retry.

End-to-end execution is covered by the LLM integration suite.
"""

from __future__ import annotations

from unittest import mock

import pytest

from strata.notebook.prompt_executor import (
    _format_retry_prompt,
    _validation_errors,
    compute_prompt_provenance_hash,
)

_BASE_ARGS = {
    "rendered": "Summarize this dataset",
    "base_url": "https://api.openai.com/v1",
    "model": "gpt-5.4",
    "temperature": 0.0,
    "system_prompt": None,
    "output_type": "json",
}


def test_provenance_hash_is_stable():
    first = compute_prompt_provenance_hash(**_BASE_ARGS, output_schema=None)
    second = compute_prompt_provenance_hash(**_BASE_ARGS, output_schema=None)
    assert first == second


def test_schema_change_invalidates_cache():
    """Otherwise the executor hands back an answer shaped like the old schema."""
    a = compute_prompt_provenance_hash(
        **_BASE_ARGS,
        output_schema={"type": "object", "properties": {"score": {"type": "number"}}},
    )
    b = compute_prompt_provenance_hash(
        **_BASE_ARGS,
        output_schema={"type": "object", "properties": {"label": {"type": "string"}}},
    )
    assert a != b


def test_schema_key_order_does_not_affect_hash():
    a = compute_prompt_provenance_hash(
        **_BASE_ARGS,
        output_schema={
            "type": "object",
            "required": ["x"],
            "properties": {"x": {"type": "integer"}},
        },
    )
    b = compute_prompt_provenance_hash(
        **_BASE_ARGS,
        output_schema={
            "properties": {"x": {"type": "integer"}},
            "required": ["x"],
            "type": "object",
        },
    )
    assert a == b


def test_another_provider_serving_the_model_is_another_answer():
    """Ollama and vLLM can both serve ``llama3``; a trailing slash is the same provider."""
    args = {**_BASE_ARGS, "output_schema": None, "model": "llama3"}
    ollama = compute_prompt_provenance_hash(**{**args, "base_url": "http://localhost:11434/v1"})
    vllm = compute_prompt_provenance_hash(**{**args, "base_url": "http://localhost:8000/v1"})
    slash = compute_prompt_provenance_hash(**{**args, "base_url": "http://localhost:11434/v1/"})

    assert ollama != vllm
    assert ollama == slash


def test_adding_schema_changes_hash():
    """A run without a schema must not serve a later run that adds one."""
    without = compute_prompt_provenance_hash(**_BASE_ARGS, output_schema=None)
    with_schema = compute_prompt_provenance_hash(
        **_BASE_ARGS,
        output_schema={"type": "object"},
    )
    assert without != with_schema


# Validation helpers


_SCHEMA = {
    "type": "object",
    "properties": {
        "sentiment": {"type": "string", "enum": ["positive", "negative"]},
        "score": {"type": "number"},
    },
    "required": ["sentiment", "score"],
    "additionalProperties": False,
}


class TestValidationErrors:
    def test_valid_payload_returns_empty(self):
        content = '{"sentiment": "positive", "score": 0.8}'
        assert _validation_errors(content, _SCHEMA) == []

    def test_invalid_json_returns_single_parse_error(self):
        errors = _validation_errors("not json", _SCHEMA)
        assert len(errors) == 1
        assert "not valid JSON" in errors[0]

    def test_schema_violations_are_path_addressed(self):
        content = '{"sentiment": "ecstatic", "score": "high"}'
        errors = _validation_errors(content, _SCHEMA)
        # One error per violation, each starting with a JSON Pointer path so the
        # feedback can point at the exact location the model got wrong.
        joined = "\n".join(errors)
        assert "/sentiment" in joined
        assert "/score" in joined

    def test_missing_required_property_reported_at_root(self):
        errors = _validation_errors('{"sentiment": "positive"}', _SCHEMA)
        assert any("(root)" in e and "score" in e for e in errors)


class TestRetryPromptFormat:
    def test_contains_each_error_bullet(self):
        prompt = _format_retry_prompt(["/a: nope", "/b: also nope"])
        assert "- /a: nope" in prompt
        assert "- /b: also nope" in prompt
        assert "Return a corrected JSON object" in prompt


# Retry loop integration (through execute_prompt_cell)


def _prompt_session(tmp_path, source: str, *, cell_id: str = "p1"):
    """Minimal session with one prompt cell."""
    from strata.notebook.parser import parse_notebook
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    nb_dir = create_notebook(tmp_path, "validate_test")
    add_cell_to_notebook(nb_dir, cell_id, language="prompt")
    write_cell(nb_dir, cell_id, source)
    return NotebookSession(parse_notebook(nb_dir), nb_dir)


def _fake_llm_returning(*responses: str):
    """Async fake that returns each response in turn."""
    from strata.notebook.llm import LlmCompletionResult

    it = iter(responses)
    calls: list[dict] = []

    async def fake(config, messages, *, temperature=None, output_type=None, output_schema=None):
        content = next(it)
        calls.append({"messages": [dict(m) for m in messages], "content": content})
        return LlmCompletionResult(
            content=content,
            model="test-model",
            input_tokens=5,
            output_tokens=3,
        )

    return fake, calls


_TINY_SCHEMA = (
    '{"type": "object", "properties": {"n": {"type": "integer"}},'
    ' "required": ["n"], "additionalProperties": false}'
)


@pytest.mark.asyncio
async def test_first_try_passes_no_retries_no_feedback(tmp_path):
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, f"# @output_schema {_TINY_SCHEMA}\nGive me a number.")
    fake, calls = _fake_llm_returning('{"n": 7}')
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    with mock.patch("strata.notebook.prompt_executor.chat_completion", fake):
        result = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg
        )

    assert result["success"] is True
    assert result["validation_retries"] == 0
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_retries_on_schema_violation_then_succeeds(tmp_path):
    """The retry message carries both the prior response and the validator error."""
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, f"# @output_schema {_TINY_SCHEMA}\nGive me a number.")
    fake, calls = _fake_llm_returning(
        '{"n": "seven"}',  # wrong type
        '{"n": 7}',  # correct
    )
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    with mock.patch("strata.notebook.prompt_executor.chat_completion", fake):
        result = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg
        )

    assert result["success"] is True
    assert result["validation_retries"] == 1
    assert len(calls) == 2

    # Second call's messages must carry the previous response + the
    # validator feedback so the model can correct itself.
    retry_messages = calls[1]["messages"]
    assert any(
        m["role"] == "assistant" and m["content"] == '{"n": "seven"}' for m in retry_messages
    )
    assert any(
        m["role"] == "user"
        and "did not validate against the required schema" in m["content"]
        and "/n" in m["content"]
        for m in retry_messages
    )


@pytest.mark.asyncio
async def test_exhausted_retries_surface_error(tmp_path):
    """The final validator message is surfaced so the user can see what went wrong."""
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    src = f"# @output_schema {_TINY_SCHEMA}\n# @validate_retries 2\nGive me a number."
    session = _prompt_session(tmp_path, src)
    fake, calls = _fake_llm_returning('{"n": "a"}', '{"n": "b"}')
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    with mock.patch("strata.notebook.prompt_executor.chat_completion", fake):
        result = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg
        )

    assert result["success"] is False
    assert "Response failed schema validation" in result["error"]
    # Two attempts, matching @validate_retries 2
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_no_schema_means_no_retries(tmp_path):
    """Without a schema, garbage output still makes exactly one call."""
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, "Give me anything.")
    fake, calls = _fake_llm_returning("not even json")
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    with mock.patch("strata.notebook.prompt_executor.chat_completion", fake):
        result = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg
        )

    assert result["success"] is True
    assert result["validation_retries"] == 0
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_the_response_is_stored_under_the_member_who_ran_it(tmp_path):
    from strata.auth.principal import principal_context
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell
    from strata.types import Principal

    session = _prompt_session(tmp_path, "Give me anything.")
    fake, _ = _fake_llm_returning("an answer")
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    with (
        mock.patch("strata.notebook.prompt_executor.chat_completion", fake),
        principal_context(Principal(id="alice")),
    ):
        result = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg
        )

    assert result["success"] is True
    store = session.get_artifact_manager().artifact_store
    (stored,) = store.list_latest_by_id_prefix(f"nb_{session.notebook_state.id}_cell_p1_")
    assert stored.principal == "alice"


@pytest.mark.asyncio
async def test_a_duplicated_prompt_cell_reads_its_own_answer_on_the_next_run(tmp_path):
    """Two cells asking the same thing share a provenance; each still reads by its own id."""
    import json

    from strata.notebook.llm import LlmConfig
    from strata.notebook.parser import parse_notebook
    from strata.notebook.prompt_executor import execute_prompt_cell
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

    source = "Tell me something."
    nb_dir = create_notebook(tmp_path, "duplicated_prompt")
    for cell_id in ("p1", "p2"):
        add_cell_to_notebook(nb_dir, cell_id, language="prompt")
        write_cell(nb_dir, cell_id, source)
    session = NotebookSession(parse_notebook(nb_dir), nb_dir)
    fake, calls = _fake_llm_returning("one", "two")
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    with mock.patch("strata.notebook.prompt_executor.chat_completion", fake):
        await execute_prompt_cell(session, "p1", source, cfg)
        await execute_prompt_cell(session, "p2", source, cfg)
        again = await execute_prompt_cell(session, "p2", source, cfg)

    assert again["success"] is True
    assert again["cache_hit"] is True
    assert len(calls) == 2
    store = session.get_artifact_manager().artifact_store
    own = store.get_latest_version(f"nb_{session.notebook_state.id}_cell_p2_var_result")
    assert own is not None and own.state == "ready"
    assert json.loads(store.read_blob(own.id, own.version, note_use=False)) == "two"


@pytest.mark.asyncio
async def test_undoing_an_edit_is_a_hit_and_does_not_ask_the_model_again(tmp_path):
    """The answer is kept under the reverted prompt's key; only the latest was checked (#1723)."""
    import json

    from strata.notebook.llm import LlmConfig
    from strata.notebook.parser import parse_notebook
    from strata.notebook.prompt_executor import execute_prompt_cell
    from strata.notebook.session import NotebookSession
    from strata.notebook.writer import add_cell_to_notebook, create_notebook

    nb_dir = create_notebook(tmp_path, "reverted_prompt")
    add_cell_to_notebook(nb_dir, "p1", language="prompt")
    session = NotebookSession(parse_notebook(nb_dir), nb_dir)
    fake, calls = _fake_llm_returning("one", "two")
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    with mock.patch("strata.notebook.prompt_executor.chat_completion", fake):
        first = await execute_prompt_cell(session, "p1", "Reply with 1.", cfg)
        await execute_prompt_cell(session, "p1", "Reply with 2.", cfg)
        back = await execute_prompt_cell(session, "p1", "Reply with 1.", cfg)

    assert back["cache_hit"] is True
    assert len(calls) == 2
    store = session.get_artifact_manager().artifact_store
    latest = store.get_latest_version(f"nb_{session.notebook_state.id}_cell_p1_var_result")
    assert json.loads(store.read_blob(latest.id, latest.version, note_use=False)) == "one"
    assert latest.provenance_hash == store.get_artifact(latest.id, 1).provenance_hash
    assert first["cache_hit"] is False


# Streaming: deltas via on_delta, retry frames, fallbacks


def _fake_stream_returning(*responses: str, chunk_size: int = 4):
    """Async-generator fake for ``chat_completion_stream``: chunked responses, then ``done``."""
    it = iter(responses)
    calls: list[dict] = []

    async def fake(config, messages, *, temperature=None, output_type=None, output_schema=None):
        content = next(it)
        calls.append({"messages": [dict(m) for m in messages], "content": content})
        for i in range(0, len(content), chunk_size):
            yield {"type": "delta", "text": content[i : i + chunk_size]}
        yield {"type": "done", "model": "test-model", "input_tokens": 5, "output_tokens": 3}

    return fake, calls


def _delta_collector():
    frames: list[dict] = []

    async def on_delta(payload):
        frames.append(dict(payload))

    return on_delta, frames


@pytest.mark.asyncio
async def test_streaming_forwards_deltas_and_accumulates_content(tmp_path):
    """Every chunk is forwarded with attempt=1; the accumulated content is the stored result."""
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, "Tell me something.")
    fake, calls = _fake_stream_returning("streamed response text")
    on_delta, frames = _delta_collector()
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    with mock.patch("strata.notebook.prompt_executor.chat_completion_stream", fake):
        result = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg, on_delta=on_delta
        )

    assert result["success"] is True
    assert len(calls) == 1
    assert all(f["kind"] == "delta" for f in frames)
    assert all(f["attempt"] == 1 for f in frames)
    assert all(f["cell_id"] == "p1" for f in frames)
    assert "".join(f["text"] for f in frames) == "streamed response text"
    # The accumulated content is what got stored/rendered.
    assert "streamed response text" in str(result["outputs"]["_"]["preview"])


@pytest.mark.asyncio
async def test_streaming_retry_emits_retry_frame_then_clean_attempt(tmp_path):
    """A schema violation emits one ``kind: retry`` frame, then the attempt-2 deltas."""
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, f"# @output_schema {_TINY_SCHEMA}\nGive me a number.")
    fake, calls = _fake_stream_returning('{"n": "seven"}', '{"n": 7}')
    on_delta, frames = _delta_collector()
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    with mock.patch("strata.notebook.prompt_executor.chat_completion_stream", fake):
        result = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg, on_delta=on_delta
        )

    assert result["success"] is True
    assert result["validation_retries"] == 1
    assert len(calls) == 2

    retry_frames = [f for f in frames if f["kind"] == "retry"]
    assert len(retry_frames) == 1
    assert retry_frames[0]["attempt"] == 2
    assert "/n" in retry_frames[0]["text"]

    # Frame ordering: attempt-1 deltas, the retry frame, then attempt-2 deltas;
    # the frontend clears its buffer on the retry.
    retry_index = frames.index(retry_frames[0])
    assert all(f["attempt"] == 1 for f in frames[:retry_index])
    attempt2 = frames[retry_index + 1 :]
    assert attempt2, "attempt 2 must stream deltas after the retry frame"
    assert all(f["kind"] == "delta" and f["attempt"] == 2 for f in attempt2)
    assert "".join(f["text"] for f in attempt2) == '{"n": 7}'


@pytest.mark.asyncio
async def test_anthropic_with_schema_falls_back_to_unary_no_deltas(tmp_path):
    """Anthropic + @output_schema uses native tool-use, which doesn't stream: zero delta frames."""
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, f"# @output_schema {_TINY_SCHEMA}\nGive me a number.")
    unary_fake, unary_calls = _fake_llm_returning('{"n": 7}')

    async def stream_must_not_run(*args, **kwargs):
        raise AssertionError("chat_completion_stream must not be called for anthropic+schema")
        yield  # pragma: no cover — makes this an async generator

    on_delta, frames = _delta_collector()
    cfg = LlmConfig(base_url="https://api.anthropic.com/v1", api_key="sk", model="m")

    with (
        mock.patch("strata.notebook.prompt_executor.chat_completion", unary_fake),
        mock.patch("strata.notebook.prompt_executor.chat_completion_stream", stream_must_not_run),
    ):
        result = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg, on_delta=on_delta
        )

    assert result["success"] is True
    assert len(unary_calls) == 1
    assert frames == []


@pytest.mark.asyncio
async def test_cache_hit_emits_no_deltas(tmp_path):
    """An identical rerun returns from the artifact cache before streaming starts."""
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, "Tell me something.")
    fake, _calls = _fake_stream_returning("cached answer")
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    on_delta_first, frames_first = _delta_collector()
    with mock.patch("strata.notebook.prompt_executor.chat_completion_stream", fake):
        first = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg, on_delta=on_delta_first
        )
    assert first["cache_hit"] is False
    assert frames_first, "first run must stream"

    on_delta_second, frames_second = _delta_collector()
    with mock.patch("strata.notebook.prompt_executor.chat_completion_stream", fake):
        second = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg, on_delta=on_delta_second
        )
    assert second["cache_hit"] is True
    assert frames_second == []


@pytest.mark.asyncio
async def test_nocache_prompt_cell_calls_the_model_every_run(tmp_path):
    """``# @nocache`` skips the cache hit, so an identical rerun asks the model again."""
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, "# @nocache\nTell me something.")
    fake, calls = _fake_stream_returning("first answer", "second answer")
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    on_delta, _frames = _delta_collector()
    source = session.notebook_state.cells[0].source
    with mock.patch("strata.notebook.prompt_executor.chat_completion_stream", fake):
        first = await execute_prompt_cell(session, "p1", source, cfg, on_delta=on_delta)
        second = await execute_prompt_cell(session, "p1", source, cfg, on_delta=on_delta)

    assert first["cache_hit"] is False
    assert second["cache_hit"] is False
    assert len(calls) == 2
    assert second["display_output"]["markdown_text"] == "second answer"
    # The directive is not part of the prompt sent to the model.
    assert "@nocache" not in calls[0]["messages"][-1]["content"]


@pytest.mark.asyncio
async def test_on_delta_failure_does_not_fail_cell(tmp_path):
    """A broken WS callback is logged and swallowed; the cell still stores its artifact."""
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, "Tell me something.")
    fake, _calls = _fake_stream_returning("survives broken sockets")
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    async def exploding_on_delta(payload):
        raise RuntimeError("websocket is gone")

    with mock.patch("strata.notebook.prompt_executor.chat_completion_stream", fake):
        result = await execute_prompt_cell(
            session,
            "p1",
            session.notebook_state.cells[0].source,
            cfg,
            on_delta=exploding_on_delta,
        )

    assert result["success"] is True
    assert "survives broken sockets" in str(result["outputs"]["_"]["preview"])


@pytest.mark.asyncio
async def test_no_on_delta_keeps_unary_path(tmp_path):
    """REST / CLI callers pass no callback: the unary client runs, the stream client never does."""
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, "Tell me something.")
    unary_fake, unary_calls = _fake_llm_returning("plain answer")

    async def stream_must_not_run(*args, **kwargs):
        raise AssertionError("chat_completion_stream must not be called without on_delta")
        yield  # pragma: no cover — makes this an async generator

    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    with (
        mock.patch("strata.notebook.prompt_executor.chat_completion", unary_fake),
        mock.patch("strata.notebook.prompt_executor.chat_completion_stream", stream_must_not_run),
    ):
        result = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg
        )

    assert result["success"] is True
    assert len(unary_calls) == 1


def test_upstream_input_hash_invalidates_cache():
    """The template truncates long variables, so the input hashes must carry an edit past the
    cut."""
    same_render_a = compute_prompt_provenance_hash(
        **_BASE_ARGS, output_schema=None, input_hashes={"doc": "hash-v1"}
    )
    same_render_b = compute_prompt_provenance_hash(
        **_BASE_ARGS, output_schema=None, input_hashes={"doc": "hash-v2"}
    )
    assert same_render_a != same_render_b

    stable = compute_prompt_provenance_hash(
        **_BASE_ARGS, output_schema=None, input_hashes={"doc": "hash-v1"}
    )
    assert stable == same_render_a


def test_input_hash_order_does_not_affect_hash():
    a = compute_prompt_provenance_hash(
        **_BASE_ARGS, output_schema=None, input_hashes={"a": "1", "b": "2"}
    )
    b = compute_prompt_provenance_hash(
        **_BASE_ARGS, output_schema=None, input_hashes={"b": "2", "a": "1"}
    )
    assert a == b


def test_max_tokens_change_invalidates_cache():
    """A lower @max_tokens must not be served the cached full-length response."""
    a = compute_prompt_provenance_hash(**_BASE_ARGS, output_schema=None, max_tokens=4096)
    b = compute_prompt_provenance_hash(**_BASE_ARGS, output_schema=None, max_tokens=256)
    assert a != b


@pytest.mark.asyncio
async def test_a_one_line_answer_is_shown_as_a_longer_one_is(tmp_path):
    """Under a key of its own the page, which reads none such, showed an empty cell."""
    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, "Tell me something.")
    fake, _calls = _fake_llm_returning("short answer")
    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")

    with mock.patch("strata.notebook.prompt_executor.chat_completion", fake):
        source = session.notebook_state.cells[0].source
        first = await execute_prompt_cell(session, "p1", source, cfg)
        second = await execute_prompt_cell(session, "p1", source, cfg)

    assert first["cache_hit"] is False and second["cache_hit"] is True
    shown = {
        "content_type": "text/markdown",
        "preview": "short answer",
        "markdown_text": "short answer",
    }
    assert first["display_output"] == shown
    assert second["display_output"] == shown


class TestAPromptCellsAnswerIsKept:
    """What the cell shows is there after a reopen, as other cells' is."""

    @pytest.fixture
    def answering(self, tmp_path, monkeypatch):
        """Runs the cell with the model *model* giving *reply*, or failing with none."""
        from strata.notebook.executor import CellExecutor
        from strata.notebook.llm import LlmCompletionResult, LlmConfig

        session = _prompt_session(tmp_path, "Tell me something.")

        async def run(reply: str | None, *, model: str = "m", applied: bool = True):
            async def fake(config, messages, **kwargs):
                if reply is None:
                    raise ValueError("no reply")
                return LlmCompletionResult(
                    content=reply, model=model, input_tokens=1, output_tokens=1
                )

            config = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model=model)
            monkeypatch.setattr(
                "strata.notebook.llm.config.llm_config_for_session", lambda session: config
            )
            monkeypatch.setattr("strata.notebook.prompt_executor.chat_completion", fake)
            source = session.notebook_state.cells[0].source
            result = await CellExecutor(session).execute_cell("p1", source)
            if applied:
                session.apply_execution_result_metadata("p1", result)
            return result

        run.path = session.path
        run.session = session
        return run

    @staticmethod
    def _shown_on_reopen(path) -> list[str | None]:
        from strata.notebook.parser import parse_notebook
        from strata.notebook.session import NotebookSession

        session = NotebookSession(parse_notebook(path), path)
        session.compute_staleness()
        cell = session.serialize_cell(session.notebook_state.cells[0])
        return [output["markdown_text"] for output in cell["display_outputs"]]

    @pytest.mark.parametrize("reply", ["short answer", "# Two\n\nlines"])
    async def test_a_reopen_shows_it_and_an_export_does_not(self, answering, reply):
        from strata.notebook.export import export_notebook

        await answering(reply)

        assert self._shown_on_reopen(answering.path) == [reply]
        assert reply not in export_notebook(answering.path)

    async def test_another_models_answer_replaces_it(self, answering):
        """The model is in no key the display is stored under."""
        await answering("from one", model="one")
        await answering("from two", model="two")
        assert self._shown_on_reopen(answering.path) == ["from two"]

        again = await answering("unused", model="one")

        assert again.cache_hit
        assert self._shown_on_reopen(answering.path) == ["from one"]

    async def test_a_failure_clears_it(self, answering):
        from strata.notebook.runtime_state import load_runtime_state

        await answering("an answer")

        result = await answering(None, model="other")

        assert not result.success
        assert load_runtime_state(answering.path).cells["p1"].display_outputs == []

    async def test_a_failure_as_an_upstream_clears_it_too(self, answering):
        """Nothing applies an upstream's result but its own path."""
        await answering("an answer")

        await answering(None, model="other", applied=False)

        cell = answering.session.notebook_state.cells[0]
        assert "no reply" in cell.error
        assert self._shown_on_reopen(answering.path) == []

    async def test_an_answer_whose_display_cannot_be_stored_is_shown(self, answering, monkeypatch):
        from strata.notebook.executor import CellExecutor

        await answering("an older answer", model="one")

        def full(*args, **kwargs):
            raise OSError("No space left on device")

        monkeypatch.setattr(CellExecutor, "_store_inline_display_outputs", full)
        result = await answering("the answer", model="two")

        assert result.success
        assert result.display_outputs[0]["markdown_text"] == "the answer"
        cell = answering.session.notebook_state.cells[0]
        assert cell.display_outputs[0].preview == "the answer"

    async def test_an_answer_with_half_a_character_is_kept(self, answering):
        result = await answering("half \ud83d of one")

        assert result.success
        assert self._shown_on_reopen(answering.path) == ["half ? of one"]


class TestWhatAReopenedPromptCellRestsOn:
    """A prompt cell's model comes from ``[ai]``, outside the staleness triplet.

    A reopen comparing only source, environment and inputs kept the old model's answer as
    ready.
    """

    @staticmethod
    def _identity(tmp_path, source: str, ai_block: str = ""):
        from strata.notebook.models import CellLanguage, CellState
        from strata.notebook.prompt_executor import prompt_reopen_identity

        (tmp_path / "notebook.toml").write_text(ai_block)

        class _Session:
            notebook_state = type("_N", (), {"env": {}})()
            path = tmp_path

        cell = CellState(id="p1", language=CellLanguage.PROMPT, source=source)
        return prompt_reopen_identity(cell, _Session())

    def test_the_same_cell_keeps_the_same_identity(self, tmp_path):
        source = "# @model gpt-5.4\nSummarize {{ data }}"

        assert self._identity(tmp_path, source) == self._identity(tmp_path, source)

    @pytest.mark.parametrize(
        ("first", "second"),
        [
            ("# @model gpt-5.4\nSummarize {{ d }}", "# @model claude-opus-5\nSummarize {{ d }}"),
            ("# @temperature 0.0\nSummarize {{ d }}", "# @temperature 0.9\nSummarize {{ d }}"),
            ("# @max_tokens 100\nSummarize {{ d }}", "# @max_tokens 4000\nSummarize {{ d }}"),
            ("Summarize {{ d }}", "# @output json\nSummarize {{ d }}"),
        ],
    )
    def test_asking_a_different_question_is_a_different_identity(self, tmp_path, first, second):
        assert self._identity(tmp_path, first) != self._identity(tmp_path, second)

    def test_the_notebook_model_counts_even_when_the_cell_names_none(self, tmp_path):
        """Changing an inherited ``[ai] model`` changes the answer as surely as an annotation."""
        source = "Summarize {{ data }}"

        with_one = self._identity(tmp_path, source, '[ai]\nmodel = "gpt-5.4"\n')
        with_other = self._identity(tmp_path, source, '[ai]\nmodel = "claude-opus-5"\n')

        assert with_one != with_other

    def test_the_notebook_base_url_counts(self, tmp_path):
        """Another server for the same model name answers differently (Notebook settings, AI)."""
        source = "Summarize {{ data }}"
        model = 'model = "llama3"\n'

        ollama = self._identity(
            tmp_path, source, f'[ai]\nbase_url = "http://localhost:11434/v1"\n{model}'
        )
        vllm = self._identity(
            tmp_path, source, f'[ai]\nbase_url = "http://localhost:8000/v1"\n{model}'
        )

        assert ollama != vllm


class TestUpstreamScalars:
    """An upstream scalar stored as a one-row Arrow table renders as the scalar."""

    @staticmethod
    def _round_trip(tmp_path, value):
        from strata.notebook.prompt_executor import _parse_output
        from strata.notebook.serializer import serialize_value

        meta = serialize_value(value, tmp_path, "v")
        assert meta["content_type"] == "arrow/ipc"
        return _parse_output((tmp_path / meta["file"]).read_bytes(), meta["content_type"])

    @pytest.mark.parametrize(
        ("value", "text"),
        [
            ("float64", "3.5"),
            ("int64", "7"),
            ("decimal", "1.50"),
            ("datetime", "2026-10-06 12:30:00"),
        ],
    )
    def test_a_scalar_renders_as_itself(self, tmp_path, value, text):
        import datetime
        from decimal import Decimal

        import numpy as np

        from strata.notebook.llm.prompts import render_prompt_template

        values = {
            "float64": np.float64(3.5),
            "int64": np.int64(7),
            "decimal": Decimal("1.50"),
            "datetime": datetime.datetime(2026, 10, 6, 12, 30),
        }
        parsed = self._round_trip(tmp_path, values[value])
        assert render_prompt_template("x={{ v }}", {"v": parsed}) == f"x={text}"

    def test_a_table_still_renders_as_a_table(self, tmp_path):
        import pyarrow as pa

        parsed = self._round_trip(tmp_path, pa.table({"a": [1, 2]}))
        assert list(parsed["a"]) == [1, 2]


@pytest.mark.asyncio
async def test_a_provider_timeout_names_itself(tmp_path):
    """``str(httpx.ReadTimeout(""))`` is empty; the error still says what failed."""
    import httpx

    from strata.notebook.llm import LlmConfig
    from strata.notebook.prompt_executor import execute_prompt_cell

    session = _prompt_session(tmp_path, "Tell me something.")

    async def timing_out(config, messages, **kwargs):
        raise httpx.ReadTimeout("")

    cfg = LlmConfig(base_url="https://api.openai.com/v1", api_key="sk", model="m")
    with mock.patch("strata.notebook.prompt_executor.chat_completion", timing_out):
        result = await execute_prompt_cell(
            session, "p1", session.notebook_state.cells[0].source, cfg
        )

    assert result["success"] is False
    assert result["error"] == "LLM call failed: ReadTimeout"


@pytest.mark.asyncio
async def test_a_cell_after_a_prompt_cell_reads_its_new_answer(tmp_path):
    """``strata run`` keys a cell over the answer its prompt upstream just gave."""
    import argparse
    import contextlib
    import io
    import json
    import shutil
    from pathlib import Path

    from strata.notebook import cli
    from strata.notebook import prompt_executor as module
    from strata.notebook.llm import LlmCompletionResult
    from tests.conftest import prepared_venv

    scenario = Path(__file__).parents[1] / "contract" / "cellgraph" / "scenarios" / "prompt"
    nb_dir = tmp_path / "prompt"
    shutil.copytree(scenario, nb_dir)
    prepared_venv(nb_dir)

    async def echo(config, messages, **kwargs):
        content = f"[{config.model}] {messages[-1]['content']}"
        return LlmCompletionResult(
            content=content, input_tokens=1, output_tokens=1, model=config.model
        )

    async def echo_stream(config, messages, **kwargs):
        yield {"type": "done", "result": await echo(config, messages)}

    async def run() -> dict:
        args = argparse.Namespace(
            path=str(nb_dir), force=False, no_sync=True, timeout=None, format="json", quiet=True
        )
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            await cli._run_async(args)
        return {cell["id"]: cell for cell in json.loads(out.getvalue())["cells"]}

    with (
        mock.patch.object(module, "chat_completion", echo),
        mock.patch.object(module, "chat_completion_stream", echo_stream),
    ):
        first = await run()
        toml = nb_dir / "notebook.toml"
        toml.write_text(toml.read_text().replace('model = "m-one"', 'model = "m-two"'))
        second = await run()

    assert first["d3"]["stdout"] == "[m-one] Tell me about graphs.\n"
    assert second["d3"]["cache_hit"] is False
    assert second["d3"]["stdout"] == "[m-two] Tell me about graphs.\n"
