"""Tests for cell annotation cross-reference validation.

Covers the diagnostics ``validate_cell_annotations`` produces on notebook open, reload and
WS source flush (never while typing); parsing is in ``test_annotations.py``.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from strata.notebook.annotation_validation import validate_cell_annotations
from strata.notebook.models import (
    CellState,
    MountMode,
    MountSpec,
    NotebookState,
    WorkerBackendType,
    WorkerSpec,
)


def _nb(*, workers: list[WorkerSpec] | None = None, mounts: list[MountSpec] | None = None):
    """Build a minimal NotebookState for validation scenarios."""
    return NotebookState(
        id="test-nb",
        name="test",
        workers=workers or [],
        mounts=mounts or [],
    )


def _cell(source: str, cell_id: str = "c1", language: str = "python") -> CellState:
    return CellState(id=cell_id, source=source, language=language)


def _codes(cell: CellState, nb: NotebookState) -> list[str]:
    return [d.code for d in validate_cell_annotations(cell, nb)]


class TestNoDiagnostics:
    """A clean cell with valid annotations should emit no diagnostics."""

    def test_empty_cell(self):
        assert _codes(_cell(""), _nb()) == []

    def test_cell_without_annotations(self):
        assert _codes(_cell("x = 1"), _nb()) == []

    def test_valid_builtin_worker(self):
        cell = _cell("# @worker local\nx = 1")
        assert _codes(cell, _nb()) == []

    def test_valid_declared_worker(self):
        nb = _nb(workers=[WorkerSpec(name="gpu-a100", backend=WorkerBackendType.EXECUTOR)])
        cell = _cell("# @worker gpu-a100\nx = 1")
        assert _codes(cell, nb) == []

    def test_valid_mount_uri(self):
        cell = _cell("# @mount data s3://bucket/prefix ro\nx = 1")
        assert _codes(cell, _nb()) == []

    def test_valid_timeout(self):
        cell = _cell("# @timeout 30\nx = 1")
        assert _codes(cell, _nb()) == []

    def test_valid_env(self):
        cell = _cell("# @env APP_MODE=prod\nx = 1")
        assert _codes(cell, _nb()) == []


class TestWorkerUnknown:
    """`@worker <name>` where <name> isn't in the notebook worker catalog."""

    def test_unknown_worker_name(self):
        cell = _cell("# @worker fake-worker\nx = 1")
        assert _codes(cell, _nb()) == ["worker_unknown"]

    def test_unknown_worker_with_other_workers_declared(self):
        nb = _nb(workers=[WorkerSpec(name="real-worker", backend=WorkerBackendType.EXECUTOR)])
        cell = _cell("# @worker different-worker\nx = 1")
        assert _codes(cell, nb) == ["worker_unknown"]

    def test_diagnostic_carries_line_number(self):
        cell = _cell("# @worker ghost\nx = 1")
        diagnostics = validate_cell_annotations(cell, _nb())
        assert len(diagnostics) == 1
        assert diagnostics[0].line == 1

    def test_diagnostic_message_mentions_name(self):
        cell = _cell("# @worker ghost\nx = 1")
        diagnostics = validate_cell_annotations(cell, _nb())
        assert "ghost" in diagnostics[0].message


class TestWorkerAgainstServerCatalog:
    """The check uses the catalog execution resolves against, not only notebook.toml."""

    @staticmethod
    def _server(monkeypatch, mode: str, *, notebook_workers_editable: bool = True) -> None:
        from types import SimpleNamespace

        catalog = [
            {"name": "gpu-http", "backend": "executor", "config": {"url": "http://w:1"}},
            {
                "name": "off",
                "backend": "executor",
                "config": {"url": "http://w:2"},
                "enabled": False,
            },
        ]
        monkeypatch.setattr(
            "strata.server._state",
            SimpleNamespace(
                config=SimpleNamespace(
                    deployment_mode=mode,
                    transforms_config={"notebook_workers": catalog},
                    notebook_workers_editable=notebook_workers_editable,
                )
            ),
        )

    @pytest.mark.parametrize("mode", ["service", "personal"])
    def test_a_server_catalog_worker_is_known(self, monkeypatch, mode):
        self._server(monkeypatch, mode)
        assert _codes(_cell("# @worker gpu-http\nx = 1"), _nb()) == []

    def test_a_disabled_server_worker_is_unknown(self, monkeypatch):
        self._server(monkeypatch, "service")
        assert _codes(_cell("# @worker off\nx = 1"), _nb()) == ["worker_unknown"]

    def test_a_notebook_worker_is_unknown_in_service_mode(self, monkeypatch):
        """Service mode ignores notebook-declared workers, so execution would fail."""
        self._server(monkeypatch, "service")
        nb = _nb(workers=[WorkerSpec(name="mine", backend=WorkerBackendType.EXECUTOR)])
        assert _codes(_cell("# @worker mine\nx = 1"), nb) == ["worker_unknown"]

    def test_a_notebook_worker_the_server_ignores_says_why(self, monkeypatch):
        """With notebook workers off the entry is right there in notebook.toml, so "not a
        worker this notebook can use" would read as a bug."""
        self._server(monkeypatch, "personal", notebook_workers_editable=False)
        nb = _nb(workers=[WorkerSpec(name="mine", backend=WorkerBackendType.EXECUTOR)])

        (diagnostic,) = validate_cell_annotations(_cell("# @worker mine\nx = 1"), nb)

        assert diagnostic.code == "worker_unknown"
        assert "defined in notebook.toml" in diagnostic.message
        assert "registry" in diagnostic.message


class TestMountUriUnsupported:
    """`@mount` URI scheme not in the supported set."""

    @pytest.mark.parametrize(
        "uri",
        ["ftp://bad/path", "http://bad/path", "://bad"],
    )
    def test_unsupported_scheme(self, uri):
        cell = _cell(f"# @mount data {uri} ro\nx = 1")
        assert "mount_uri_unsupported" in _codes(cell, _nb())

    def test_supported_schemes_pass(self):
        for uri in [
            "file:///tmp/x",
            "/tmp/x",
            "../shared",
            "shared",
            "s3://bucket/prefix",
            "gs://bucket/prefix",
            "gcs://bucket/prefix",
            "az://container/prefix",
            "azure://container/prefix",
        ]:
            cell = _cell(f"# @mount data {uri} ro\nx = 1")
            assert "mount_uri_unsupported" not in _codes(cell, _nb())


class TestMountShadowsNotebook:
    """`@mount <name>` where <name> is already a notebook-level mount."""

    def test_shadowing_existing_mount_emits_info(self):
        nb = _nb(
            mounts=[MountSpec(name="data", uri="s3://nb/path", mode=MountMode.READ_ONLY)],
        )
        cell = _cell("# @mount data s3://cell/path ro\nx = 1")
        diagnostics = validate_cell_annotations(cell, nb)
        codes = [d.code for d in diagnostics]
        assert "mount_shadows_notebook" in codes
        shadow = next(d for d in diagnostics if d.code == "mount_shadows_notebook")
        assert shadow.severity == "info"

    def test_unique_mount_name_not_shadowing(self):
        nb = _nb(
            mounts=[MountSpec(name="data", uri="s3://nb/path", mode=MountMode.READ_ONLY)],
        )
        cell = _cell("# @mount scratch s3://cell/path ro\nx = 1")
        assert "mount_shadows_notebook" not in _codes(cell, nb)


class TestTimeoutNotNumeric:
    """`@timeout` value malformed, missing, non-numeric, or <= 0."""

    def test_non_numeric_value(self):
        cell = _cell("# @timeout abc\nx = 1")
        assert _codes(cell, _nb()) == ["timeout_not_numeric"]

    def test_missing_value(self):
        cell = _cell("# @timeout\nx = 1")
        assert _codes(cell, _nb()) == ["timeout_not_numeric"]

    def test_zero(self):
        cell = _cell("# @timeout 0\nx = 1")
        assert _codes(cell, _nb()) == ["timeout_not_numeric"]

    def test_negative(self):
        cell = _cell("# @timeout -5\nx = 1")
        assert _codes(cell, _nb()) == ["timeout_not_numeric"]

    def test_positive_float(self):
        cell = _cell("# @timeout 3.5\nx = 1")
        assert _codes(cell, _nb()) == []

    def test_diagnostic_carries_line_number(self):
        # Line 2 because line 1 is a different annotation
        cell = _cell("# @worker local\n# @timeout abc\nx = 1")
        diagnostics = validate_cell_annotations(cell, _nb())
        assert any(d.code == "timeout_not_numeric" and d.line == 2 for d in diagnostics)


class TestEnvMalformed:
    """`@env` missing the `KEY=value` format."""

    def test_missing_equals(self):
        cell = _cell("# @env JUST_KEY\nx = 1")
        assert _codes(cell, _nb()) == ["env_malformed"]

    def test_leading_equals_no_key(self):
        cell = _cell("# @env =value\nx = 1")
        assert _codes(cell, _nb()) == ["env_malformed"]

    def test_empty_value_is_allowed(self):
        # `KEY=` with an empty value is a common pattern for clearing
        # an env var; parser accepts it and validator shouldn't flag.
        cell = _cell("# @env CLEAR_ME=\nx = 1")
        assert _codes(cell, _nb()) == []

    def test_value_with_equals_signs(self):
        # Values may contain `=` (e.g. base64, signed URLs).
        cell = _cell("# @env KEY=part1=part2=part3\nx = 1")
        assert _codes(cell, _nb()) == []


class TestRecordedInputsUnreadable:
    """`@fetch` and `@dataset` lines that do not parse report a diagnostic.

    Otherwise the directive is dropped silently and the cell dies on an unexplained NameError.
    """

    @pytest.mark.parametrize(
        "source",
        [
            "# @fetch zones\nx = zones",
            "# @fetch zones http://x.org/a.csv refresh=always\nx = zones",
            "# @fetch zones http://x.org/a.csv sha256=nothex\nx = zones",
            "# @fetch 1bad http://x.org/a.csv\nx = 1",
        ],
    )
    def test_an_unreadable_fetch_is_reported(self, source):
        assert _codes(_cell(source), _nb()) == ["fetch_unreadable"]

    @pytest.mark.parametrize(
        "source",
        [
            "# @dataset trips\nx = trips",
            "# @dataset 1bad rides\nx = rides",
            "# @dataset trips rides extra\nx = trips",
        ],
    )
    def test_an_unreadable_dataset_is_reported(self, source):
        assert _codes(_cell(source), _nb()) == ["dataset_unreadable"]

    @pytest.mark.parametrize(
        "source",
        [
            "# @fetch zones http://x.org/a.csv\nx = zones",
            "# @fetch zones http://x.org/a.csv refetch=never\nx = zones",
            "# @dataset trips rides@v=2\nx = trips",
            "# @dataset trips rides@latest\nx = trips",
        ],
    )
    def test_a_readable_one_is_not(self, source):
        assert _codes(_cell(source), _nb()) == []

    def test_the_diagnostic_points_at_the_line(self):
        cell = _cell("# @worker local\n# @fetch zones\nx = zones")

        (diagnostic,) = [
            d for d in validate_cell_annotations(cell, _nb()) if d.code == "fetch_unreadable"
        ]

        assert diagnostic.line == 2
        assert "so the cell does not run" in diagnostic.message

    def test_markdown_is_prose_not_annotations(self):
        """`# @fetch ...` in a markdown cell is a heading."""
        cell = _cell("# @fetch zones\nsome prose", language="markdown")

        assert _codes(cell, _nb()) == []


class TestMultipleDiagnostics:
    """A cell with multiple issues should report all of them."""

    def test_parallel_says_nothing_of_a_cell_that_is_no_sweep(self):
        assert _codes(_cell("# @parallel 4\nx = 1"), _nb()) == ["parallel_without_each"]

    def test_worker_and_timeout_both_bad(self):
        cell = _cell("# @worker ghost\n# @timeout abc\nx = 1")
        codes = _codes(cell, _nb())
        assert "worker_unknown" in codes
        assert "timeout_not_numeric" in codes

    def test_mount_unsupported_and_shadowing_coexist(self):
        nb = _nb(mounts=[MountSpec(name="data", uri="s3://nb/p", mode=MountMode.READ_ONLY)])
        # Same name as notebook mount + unsupported scheme
        cell = _cell("# @mount data ftp://bad/p ro\nx = 1")
        codes = _codes(cell, nb)
        assert "mount_uri_unsupported" in codes
        assert "mount_shadows_notebook" in codes


class TestAnnotationBlockBoundary:
    """Validation only scans the leading comment block."""

    def test_an_annotation_after_code_is_reported_unread_not_checked(self):
        # The parser stops at the first non-comment line: its value is never read.
        cell = _cell("x = 1\n# @timeout abc")
        assert _codes(cell, _nb()) == ["annotation_outside_block"]

    def test_a_mount_after_an_import_warns_on_its_line(self):
        source = "import os\n# @mount raw /tmp/d18 ro\nprint(sorted(raw.iterdir()))\n"
        (diagnostic,) = validate_cell_annotations(_cell(source), _nb())
        assert (diagnostic.code, diagnostic.severity.value, diagnostic.line) == (
            "annotation_outside_block",
            "warn",
            2,
        )
        assert "`@mount`" in diagnostic.message

    def test_the_same_lines_in_the_leading_block_warn_of_nothing(self):
        source = "# @mount raw /tmp/d18 ro\nimport os\nprint(sorted(raw.iterdir()))\n"
        assert "annotation_outside_block" not in _codes(_cell(source), _nb())

    def test_a_comment_after_code_that_is_no_annotation_is_left_alone(self):
        cell = _cell("x = 1\n# @todo tidy this\n# @property-like note\n")
        assert _codes(cell, _nb()) == []

    @pytest.mark.parametrize(
        "source",
        [
            "import functools\n# @cache\ndef f():\n    return 1\n",
            "app = object()\n# @app.get('/x')\ndef index():\n    return 1\n",
            'HELP = """\n# @mount raw s3://b/p ro\n"""\n',
        ],
        ids=["decorator", "dotted-decorator", "string"],
    )
    def test_a_commented_decorator_or_a_string_is_no_annotation(self, source):
        assert "annotation_outside_block" not in _codes(_cell(source), _nb())

    def test_a_prompt_body_is_prose_but_its_app_line_still_warns(self):
        source = "# @model claude\nSummarize:\n# @output section\n# @app hide\n{{ text }}\n"
        diagnostics = [
            d
            for d in validate_cell_annotations(_cell(source, language="prompt"), _nb())
            if d.code == "annotation_outside_block"
        ]
        assert [d.line for d in diagnostics] == [4]

    def test_blank_lines_inside_comment_block_allowed(self):
        cell = _cell("# @worker local\n\n# @timeout 30\nx = 1")
        assert _codes(cell, _nb()) == []


class TestLoopAnnotationDiagnostics:
    """Validation of ``@loop`` / ``@loop_until`` cross-references."""

    def test_valid_loop_passes(self):
        source = (
            "# @loop max_iter=10 carry=state\n# @loop_until state['done']\nstate = refine(state)\n"
        )
        cell = _cell(source)
        cell.defines = ["state"]
        assert _codes(cell, _nb()) == []

    def test_missing_max_iter_is_error(self):
        source = "# @loop carry=state\nstate = refine(state)\n"
        cell = _cell(source)
        cell.defines = ["state"]
        codes = _codes(cell, _nb())
        assert "loop_missing_max_iter" in codes

    def test_loop_until_without_max_iter_triggers_missing_max_iter(self):
        source = "# @loop_until x > 0\nx = 1\n"
        cell = _cell(source)
        cell.defines = ["x"]
        codes = _codes(cell, _nb())
        assert "loop_missing_max_iter" in codes
        assert "loop_missing_carry" in codes

    def test_missing_carry_is_error(self):
        source = "# @loop max_iter=10\nstate = refine(state)\n"
        cell = _cell(source)
        cell.defines = ["state"]
        codes = _codes(cell, _nb())
        assert "loop_missing_carry" in codes

    def test_carry_not_defined_warns(self):
        source = "# @loop max_iter=5 carry=state\nvalue = 1\n"
        cell = _cell(source)
        cell.defines = ["value"]
        codes = _codes(cell, _nb())
        assert "loop_carry_unknown" in codes

    def test_until_syntax_error(self):
        source = (
            "# @loop max_iter=5 carry=state\n"
            "# @loop_until not a valid = expression\n"
            "state = tick(state)\n"
        )
        cell = _cell(source)
        cell.defines = ["state"]
        codes = _codes(cell, _nb())
        assert "loop_until_syntax_error" in codes

    def test_start_from_unknown_cell(self):
        source = "# @loop max_iter=5 carry=state start_from=ghost@iter=3\nstate = tick(state)\n"
        cell = _cell(source)
        cell.defines = ["state"]
        codes = _codes(cell, _nb())
        assert "loop_start_from_unknown" in codes

    def test_start_from_known_cell_passes(self):
        source = "# @loop max_iter=5 carry=state start_from=donor@iter=2\nstate = tick(state)\n"
        cell = _cell(source, cell_id="c1")
        cell.defines = ["state"]
        donor = _cell("# @loop max_iter=20 carry=state\nstate = tick(state)", cell_id="donor")
        donor.defines = ["state"]
        nb = NotebookState(id="test-nb", name="test", cells=[donor, cell])
        codes = _codes(cell, nb)
        assert "loop_start_from_unknown" not in codes

    def test_start_from_self_is_error(self):
        source = "# @loop max_iter=5 carry=state start_from=c1@iter=0\nstate = tick(state)\n"
        cell = _cell(source, cell_id="c1")
        cell.defines = ["state"]
        nb = NotebookState(id="test-nb", name="test", cells=[cell])
        codes = _codes(cell, nb)
        assert "loop_start_from_unknown" in codes


class TestModuleExportBlockedDiagnostic:
    """Warn when a Python cell mixes defs/classes with non-literal
    runtime logic, since the def/class can't cross the module-export
    boundary downstream."""

    def test_pure_module_cell_is_silent(self):
        cell = _cell("import math\n\ndef add(x, y):\n    return x + y\n")
        assert _codes(cell, _nb()) == []

    def test_literal_constants_with_defs_is_silent(self):
        """``STEP = 0.5`` beside a def does not warn: literal constants are exportable."""
        cell = _cell("STEP = 0.5\n\ndef scale(x):\n    return x * STEP\n")
        assert _codes(cell, _nb()) == []

    def test_def_with_unresolved_runtime_dep_warns_when_consumed(self):
        """``scale`` closes over ``STEP``, bound nowhere in the notebook, a real export blocker.

        A same-cell or upstream ``STEP`` would be hydrated instead.
        """
        cell = _cell("def scale(x):\n    return x * STEP\n")
        downstream = _cell("y = scale(2)", cell_id="c2")
        downstream.references = ["scale"]
        nb = _nb()
        nb.cells = [cell, downstream]
        diags = [
            d for d in validate_cell_annotations(cell, nb) if d.code == "module_export_blocked"
        ]
        assert len(diags) == 1
        message = diags[0].message
        assert "`scale`" in message
        # The diagnostic names the unresolved variable so the user knows what to
        # move or import.
        assert "STEP" in message

    def test_top_level_expression_alongside_self_contained_class_is_silent(self):
        """Slicing drops the top-level expression, and ``Config``'s body references only literals
        and builtins, so it exports cleanly.
        """
        cell = _cell("print('hi')\n\nclass Config:\n    debug = True\n")
        downstream = _cell("c = Config()", cell_id="c2")
        downstream.references = ["Config"]
        nb = _nb()
        nb.cells = [cell, downstream]
        codes = [d.code for d in validate_cell_annotations(cell, nb)]
        assert "module_export_blocked" not in codes

    def test_class_with_unresolved_base_warns_when_consumed(self):
        """A base class bound nowhere in the notebook blocks export.

        The class body runs at module load and would NameError; a same-cell or upstream
        ``Parent`` would be hydrated instead.
        """
        cell = _cell("class Child(Parent):\n    pass\n")
        downstream = _cell("c = Child()", cell_id="c2")
        downstream.references = ["Child"]
        nb = _nb()
        nb.cells = [cell, downstream]
        diags = [
            d for d in validate_cell_annotations(cell, nb) if d.code == "module_export_blocked"
        ]
        assert len(diags) == 1
        assert "Parent" in diags[0].message

    def test_unused_helper_def_is_silent(self):
        """A private helper nobody references is not an export; warning on every such cell would
        drown the real signal.
        """
        cell = _cell("def parse(raw):\n    return raw.strip()\n\nx = parse('abc')\n")
        nb = _nb()
        nb.cells = [cell]
        codes = [d.code for d in validate_cell_annotations(cell, nb)]
        assert "module_export_blocked" not in codes

    def test_pure_runtime_cell_is_silent(self):
        """No defs/classes → nothing to warn about even if runtime."""
        cell = _cell("x = compute()\ny = x + 1\n")
        codes = [d.code for d in validate_cell_annotations(cell, _nb())]
        assert "module_export_blocked" not in codes


class TestVariantDiagnostics:
    """``# @variant`` validation: malformed lines, sibling contract, toml drift."""

    def _group_nb(self, cells: list[CellState], selections: dict[str, str] | None = None):
        nb = _nb()
        nb.cells = cells
        if selections:
            nb.variant_active_selections = dict(selections)
        return nb

    def test_well_formed_solo_variant_no_diagnostic(self):
        cell = _cell(
            "# @variant model gpt4\npreds = run()\n",
            cell_id="c1",
        )
        cell.defines = ["preds"]
        cell.variant_group = "model"
        cell.variant_name = "gpt4"
        nb = self._group_nb([cell])
        assert _codes(cell, nb) == []

    def test_malformed_variant_line(self):
        cell = _cell(
            "# @variant model\npreds = run()\n",
            cell_id="c1",
        )
        codes = _codes(cell, nb := _nb())
        assert "variant_malformed" in codes
        assert nb is not None  # silence unused var warning

    def test_contract_mismatch_surfaces_on_outlier(self):
        a = _cell(
            "# @variant model gpt4\npreds = 1\nextra = 2\n",
            cell_id="a",
        )
        a.defines = ["preds", "extra"]
        a.variant_group = "model"
        a.variant_name = "gpt4"

        b = _cell(
            "# @variant model claude\npreds = 1\n",
            cell_id="b",
        )
        b.defines = ["preds"]
        b.variant_group = "model"
        b.variant_name = "claude"

        nb = self._group_nb([a, b])
        # Outlier a (defines extra) gets the diagnostic when compared to b
        assert "variant_contract_mismatch" in _codes(a, nb)

    def test_active_unknown_when_toml_names_missing_variant(self):
        a = _cell(
            "# @variant model gpt4\npreds = 1\n",
            cell_id="a",
        )
        a.defines = ["preds"]
        a.variant_group = "model"
        a.variant_name = "gpt4"

        nb = self._group_nb([a], selections={"model": "ghost"})
        assert "variant_active_unknown" in _codes(a, nb)

    def test_active_known_emits_no_diagnostic(self):
        a = _cell(
            "# @variant model gpt4\npreds = 1\n",
            cell_id="a",
        )
        a.defines = ["preds"]
        a.variant_group = "model"
        a.variant_name = "gpt4"

        nb = self._group_nb([a], selections={"model": "gpt4"})
        codes = _codes(a, nb)
        assert "variant_active_unknown" not in codes


class TestPromptOutputSchemaDiagnostics:
    """Prompt cells surface malformed ``@output_schema`` as a warning."""

    def _prompt_cell(self, source: str) -> CellState:
        return CellState(id="c1", source=source, language="prompt")

    def test_valid_schema_no_diagnostic(self):
        cell = self._prompt_cell('# @output_schema {"type": "object"}\nSummarize this')
        diags = validate_cell_annotations(cell, _nb())
        assert [d.code for d in diags] == []

    def test_invalid_json_is_an_error(self):
        cell = self._prompt_cell("# @output_schema {nope}\nHi")
        diags = validate_cell_annotations(cell, _nb())
        codes = [d.code for d in diags]
        assert codes == ["prompt_output_schema_invalid"]
        assert diags[0].severity == "error"

    def test_non_object_schema_is_an_error(self):
        cell = self._prompt_cell("# @output_schema [1,2]\nHi")
        diags = validate_cell_annotations(cell, _nb())
        assert [d.code for d in diags] == ["prompt_output_schema_invalid"]

    def test_python_cell_does_not_run_prompt_validator(self):
        """A Python cell with text that looks like @output_schema stays silent."""
        cell = _cell("# @output_schema {bad\nx = 1")
        codes = _codes(cell, _nb())
        assert "prompt_output_schema_invalid" not in codes


class TestTableAnnotationValidation:
    """Diagnostics for the lake table input annotation."""

    def test_valid_table_uri_passes(self):
        cell = _cell("# @table trips file:///data/warehouse#nyc.trips\nx = trips_snapshot")
        assert "table_uri_malformed" not in _codes(cell, _nb())

    def test_missing_fragment_flagged(self):
        cell = _cell("# @table trips file:///data/warehouse\nx = trips_snapshot")
        assert "table_uri_malformed" in _codes(cell, _nb())

    def test_empty_fragment_flagged(self):
        cell = _cell("# @table trips file:///data/warehouse#\nx = trips_snapshot")
        assert "table_uri_malformed" in _codes(cell, _nb())

    @pytest.mark.parametrize(
        "uri",
        ["lake:sales.orders", "nyc.trips", "s3://bucket/wh#nyc.trips"]
        + ["file:///wh#db.sch.events", "lake:a.b.c", "a.b.c"],
    )
    def test_every_form_execution_accepts_passes(self, uri):
        """A named catalog, the default catalog and nested namespaces are valid forms."""
        cell = _cell(f"# @table trips {uri}\nx = trips_snapshot")
        assert "table_uri_malformed" not in _codes(cell, _nb())

    @pytest.mark.parametrize(
        "uri", ["lake:sales", "trips", "file:///wh#trips", "file:///wh#db..t", "wh#", "a.b."]
    )
    def test_a_table_id_without_namespace_and_table_is_flagged(self, uri):
        cell = _cell(f"# @table trips {uri}\nx = trips_snapshot")
        diagnostics = validate_cell_annotations(cell, _nb())
        malformed = [d for d in diagnostics if d.code == "table_uri_malformed"]
        assert malformed, uri
        assert "`<catalog>:<namespace>.<table>`" in malformed[0].message

    def test_a_nested_namespace_resolves_at_execution(self, tmp_path):
        """The validator stays quiet on a nested namespace because execution resolves it."""
        import pyarrow as pa
        from pyiceberg.catalog.sql import SqlCatalog

        from strata.config import StrataConfig
        from strata.notebook.annotation_validation import _table_uri_malformed
        from strata.notebook.models import TableSpec
        from strata.notebook.tables import resolve_table_snapshot

        with SqlCatalog(
            "strata", uri=f"sqlite:///{tmp_path}/catalog.db", warehouse=f"file://{tmp_path}"
        ) as catalog:
            catalog.create_namespace(("db",))
            catalog.create_namespace(("db", "sch"))
            data = pa.table({"x": [1]})
            catalog.create_table("db.sch.events", schema=data.schema).append(data)
        uri = f"file://{tmp_path}#db.sch.events"

        snapshot = resolve_table_snapshot(
            TableSpec(name="events", uri=uri), StrataConfig(cache_dir=tmp_path / "cache")
        )

        assert snapshot > 0
        assert _table_uri_malformed(uri) is False

    def test_shadowed_define_flagged(self):
        cell = _cell("# @table trips file:///wh#db.t\ntrips = 'overwritten'")
        cell.defines = ["trips"]
        assert "table_shadows_define" in _codes(cell, _nb())

    def test_no_shadow_when_only_referenced(self):
        cell = _cell("# @table trips file:///wh#db.t\nx = trips")
        cell.defines = ["x"]
        assert "table_shadows_define" not in _codes(cell, _nb())

    def test_duplicate_table_name_flagged(self):
        cell = _cell(
            "# @table trips file:///wh#a.trips\n# @table trips file:///wh#b.trips\nx = trips"
        )
        assert "table_duplicate_name" in _codes(cell, _nb())


class TestWidgetCellValidation:
    """Widget cells surface structural + semantic diagnostics (advisory)."""

    @staticmethod
    def _widget(source: str) -> CellState:
        return CellState(id="w1", source=source, language="widget")

    def test_clean_widget_cell_has_no_diagnostics(self):
        cell = self._widget("alpha = slider(0, 1, step=0.1, default=0.5)")
        assert _codes(cell, _nb()) == []

    def test_unknown_control_flagged(self):
        cell = self._widget("x = frobnicate(1)")
        assert "widget_invalid" in _codes(cell, _nb())

    def test_slider_bad_range_flagged(self):
        cell = self._widget("x = slider(10, 1)")
        assert "widget_bad_range" in _codes(cell, _nb())

    def test_default_out_of_range_flagged(self):
        cell = self._widget("x = slider(0, 10, default=50)")
        assert "widget_default_out_of_range" in _codes(cell, _nb())

    def test_dropdown_default_not_an_option_flagged(self):
        cell = self._widget('x = dropdown(["a", "b"], default="c")')
        assert "widget_default_not_an_option" in _codes(cell, _nb())

    def test_widget_cell_skips_python_worker_checks(self):
        # A '@worker' line in a widget cell must not trigger the Python
        # worker_unknown check; widget cells take the widget validation path.
        cell = self._widget("# @worker gpu\nalpha = slider(0, 1)")
        assert "worker_unknown" not in _codes(cell, _nb())


class TestSqlTablesTheCacheCannotTrack:
    """A SQL cell whose tables the analyzer cannot all name re-runs every time
    under the default cache, and the header says so."""

    @staticmethod
    def _messages(source: str) -> dict[str, str]:
        from strata.notebook.models import ConnectionSpec

        cell = _cell(source, language="sql")
        nb = _nb()
        nb.connections = [ConnectionSpec(name="db", driver="snowflake")]
        nb.cells = [cell]
        return {d.code: d.message for d in validate_cell_annotations(cell, nb)}

    def test_a_table_named_at_run_time_is_flagged(self):
        messages = self._messages("-- @sql connection=db\nSELECT * FROM IDENTIFIER($tbl)")
        assert "IDENTIFIER($tbl)" in messages["sql_dynamic_table"]
        assert "re-runs every time" in messages["sql_dynamic_table"]

    def test_a_declared_policy_is_not_flagged(self):
        messages = self._messages(
            "-- @sql connection=db\n-- @cache session\nSELECT * FROM IDENTIFIER($tbl)"
        )
        assert "sql_dynamic_table" not in messages

    def test_a_write_cell_is_not_flagged(self):
        messages = self._messages(
            "-- @sql connection=db write=true\nINSERT INTO t SELECT * FROM IDENTIFIER($tbl)"
        )
        assert "sql_dynamic_table" not in messages

    def test_a_literal_identifier_is_not_flagged(self):
        messages = self._messages("-- @sql connection=db\nSELECT * FROM IDENTIFIER('events')")
        assert "sql_dynamic_table" not in messages

    def test_a_parse_error_says_the_cell_does_not_run(self):
        """The executor refuses SQL it cannot parse before any cache logic, so
        the cell does not run at all; it neither re-runs nor reuses a cache."""
        messages = self._messages("-- @sql connection=db\nSELECT * FROM (")
        assert "will not run until its SQL parses" in messages["sql_parse_error"]
        assert "re-runs" not in messages["sql_parse_error"]
        assert "@cache" not in messages["sql_parse_error"]

    def test_a_table_function_is_flagged(self):
        messages = self._messages("-- @sql connection=db\nSELECT * FROM TABLE($tbl)")
        assert "TABLE($tbl)" in messages["sql_dynamic_table"]


class TestUnknownAnnotation:
    def test_a_misspelled_annotation_is_flagged_with_the_one_meant(self):
        cell = _cell("# @wroker gpu\n# @timout 30\nx = 1\n")
        diagnostics = [
            d for d in validate_cell_annotations(cell, _nb()) if d.code == "annotation_unknown"
        ]
        assert [(d.line, d.severity.value) for d in diagnostics] == [(1, "warn"), (2, "warn")]
        assert "Did you mean `@worker`?" in diagnostics[0].message
        assert "Did you mean `@timeout`?" in diagnostics[1].message

    def test_an_unrelated_key_is_flagged_without_a_guess(self):
        (diagnostic,) = [
            d
            for d in validate_cell_annotations(_cell("#@title Load data\nx = 1\n"), _nb())
            if d.code == "annotation_unknown"
        ]
        assert diagnostic.message == "`@title` is not an annotation, so it is ignored."

    def test_a_markdown_heading_is_not_an_annotation(self):
        cell = _cell("# @wroker notes\n", language="markdown")
        assert "annotation_unknown" not in _codes(cell, _nb())

    def test_the_vocabulary_is_every_key_the_parsers_read(self):
        import inspect
        import re

        from strata.notebook.annotations import ANNOTATION_KEYS
        from strata.notebook.prompt_analyzer import analyze_prompt_cell
        from strata.notebook.vocabulary import strata_vocabulary

        read = set(strata_vocabulary().keys) | set(
            re.findall(r'key == "(\w+)"', inspect.getsource(analyze_prompt_cell))
        )
        # Readers that match their own directive, like ``@live`` in WidgetCell.vue.
        root = Path(__file__).resolve().parents[2]
        sources = [
            *(root / "src/strata/notebook").rglob("*.py"),
            *(root / "frontend/src").rglob("*.ts"),
            *(root / "frontend/src").rglob("*.vue"),
        ]
        own_regex = {
            key for source in sources for key in re.findall(r"#\\s\*@(\w+)", source.read_text())
        }
        assert "live" in own_regex
        assert read | own_regex == ANNOTATION_KEYS

    def test_app_hide_is_not_flagged(self):
        assert "annotation_unknown" not in _codes(_cell("# @app hide\nx = 1\n"), _nb())


class TestJupyterLines:
    """A magic or shell escape is named, not left a bare ``SyntaxError`` (#1873)."""

    @pytest.mark.parametrize(
        ("source", "line", "says"),
        [
            ("x = 1\n%debug\n", 2, "Inspect inputs"),
            ("%pdb on\n", 1, "Inspect inputs"),
            ("%timeit sum(range(9))\n", 1, "`%timeit` is an IPython magic"),
            ("%%time\nx = 1\n", 1, "`%%time` is an IPython magic"),
            ("!pip install pandas\n", 1, "shell escape"),
        ],
    )
    def test_the_line_is_named(self, source, line, says):
        nb = _nb()
        cell = _cell(source)
        nb.cells = [cell]

        (found,) = [d for d in validate_cell_annotations(cell, nb) if d.code == "jupyter_magic"]

        assert found.severity == "error"
        assert found.line == line
        assert says in found.message

    @pytest.mark.parametrize("source", ["x = 10 % 3\n", "s = '!x'\n", "def f(:\n    pass\n"])
    def test_python_or_another_syntax_error_is_not_one(self, source):
        nb = _nb()
        cell = _cell(source)
        nb.cells = [cell]

        assert "jupyter_magic" not in _codes(cell, nb)
