"""Tests for the ``strata artifact`` inspection CLI."""

from __future__ import annotations

import argparse
import json

import pyarrow as pa
import pyarrow.ipc as ipc
import pytest
from vestigo.provenance import TransformSpec
from vestigo.store import ArtifactStore, reset_artifact_store

from strata.artifact.cli import cmd_lineage, cmd_list, cmd_pull, cmd_show


def _ipc_bytes(num_rows: int) -> bytes:
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, pa.schema([("id", pa.int64())])) as writer:
        writer.write_batch(pa.RecordBatch.from_pydict({"id": list(range(num_rows))}))
    return sink.getvalue().to_pybytes()


@pytest.fixture
def chain_store(tmp_path):
    """Store with a 3-level chain: model <- features <- scan <- table."""
    artifact_dir = tmp_path / "artifacts"
    artifact_dir.mkdir()
    store = ArtifactStore(artifact_dir)

    def make(artifact_id, provenance, executor, inputs, input_versions, rows, name=None):
        store.create_artifact(
            artifact_id,
            provenance,
            transform_spec=TransformSpec(executor=executor, params={}, inputs=inputs),
            input_versions=input_versions,
        )
        store.write_blob(artifact_id, 1, _ipc_bytes(rows))
        store.finalize_artifact(artifact_id, 1, "{}", rows, 100)
        if name:
            store.set_name(name, artifact_id, 1)

    make(
        "scan-1",
        "prov-scan",
        "scan@v1",
        ["file:///wh#db.events"],
        {"file:///wh#db.events": "111222333"},
        100,
        name="demo/raw",
    )
    make(
        "feat-1",
        "prov-feat",
        "feature_eng@v1",
        ["strata://artifact/scan-1@v=1"],
        {"strata://artifact/scan-1@v=1": "scan-1@v=1"},
        50,
    )
    make(
        "model-1",
        "prov-model",
        "train@v1",
        ["strata://artifact/feat-1@v=1"],
        {"strata://artifact/feat-1@v=1": "feat-1@v=1"},
        1,
        name="demo/model",
    )

    yield {"dir": str(artifact_dir), "store": store}
    reset_artifact_store()


def _args(**kwargs) -> argparse.Namespace:
    defaults = {"artifact_dir": None, "format": "human"}
    defaults.update(kwargs)
    return argparse.Namespace(**defaults)


class TestList:
    def test_human_listing(self, chain_store, capsys):
        rc = cmd_list(_args(artifact_dir=chain_store["dir"], state=None, limit=50))
        out = capsys.readouterr().out
        assert rc == 0
        assert "model-1" in out
        assert "demo/model" in out
        assert "scan-1" in out

    def test_json_listing(self, chain_store, capsys):
        rc = cmd_list(_args(artifact_dir=chain_store["dir"], state=None, limit=50, format="json"))
        assert rc == 0
        payload = json.loads(capsys.readouterr().out)
        ids = {a["artifact_id"] for a in payload}
        assert {"scan-1", "feat-1", "model-1"} <= ids

    def test_missing_dir_exits_two(self, tmp_path):
        assert cmd_list(_args(artifact_dir=str(tmp_path / "nope"), state=None, limit=5)) == 2

    def test_a_notebook_store_leaves_out_its_run_placeholders(self, tmp_path, capsys):
        """A run's placeholder is its build's bookkeeping, failed even when it succeeds (#1731)."""
        notebook_dir = tmp_path / "nb"
        artifact_dir = notebook_dir / ".strata" / "artifacts"
        artifact_dir.mkdir(parents=True)
        (notebook_dir / "notebook.toml").write_text('notebook_id = "n1"\n')
        store = ArtifactStore(artifact_dir)
        for artifact_id, provenance in (("nb_n1_run_c1", "p-run"), ("nb_n1_cell_c1_var_x", "p")):
            spec = TransformSpec(executor="local@v1", params={}, inputs=[])
            store.create_artifact(artifact_id, provenance, transform_spec=spec)
        reset_artifact_store()

        rc = cmd_list(_args(artifact_dir=str(artifact_dir), state=None, limit=50))

        out = capsys.readouterr().out
        assert rc == 0
        assert "nb_n1_cell_c1_var_x" in out
        assert "nb_n1_run_c1" not in out

    def test_a_default_notebook_store_leaves_them_out_too(self, tmp_path, capsys):
        artifact_dir = tmp_path / "notebook_artifacts" / "n1"
        artifact_dir.mkdir(parents=True)
        store = ArtifactStore(artifact_dir)
        spec = TransformSpec(executor="local@v1", params={}, inputs=[])
        store.create_artifact("nb_n1_run_c1", "p-run", transform_spec=spec)
        reset_artifact_store()

        assert cmd_list(_args(artifact_dir=str(artifact_dir), state=None, limit=50)) == 0
        assert "nb_n1_run_c1" not in capsys.readouterr().out

        # Asked for by state, a stuck run's placeholder is listed.
        assert cmd_list(_args(artifact_dir=str(artifact_dir), state="building", limit=50)) == 0
        assert "nb_n1_run_c1" in capsys.readouterr().out


class TestShow:
    def test_show_by_name(self, chain_store, capsys):
        rc = cmd_show(_args(ref="demo/model", artifact_dir=chain_store["dir"]))
        out = capsys.readouterr().out
        assert rc == 0
        assert "model-1@v=1" in out
        assert "train@v1" in out
        assert "demo/model" in out

    def test_show_by_id_version(self, chain_store, capsys):
        rc = cmd_show(_args(ref="feat-1@v=1", artifact_dir=chain_store["dir"]))
        assert rc == 0
        assert "feat-1@v=1" in capsys.readouterr().out

    def test_show_by_bare_id_latest(self, chain_store, capsys):
        rc = cmd_show(_args(ref="scan-1", artifact_dir=chain_store["dir"]))
        assert rc == 0
        assert "scan-1@v=1" in capsys.readouterr().out

    def test_unknown_ref_exits_one(self, chain_store):
        assert cmd_show(_args(ref="ghost", artifact_dir=chain_store["dir"])) == 1


class TestLineage:
    def test_renders_full_chain_to_snapshot(self, chain_store, capsys):
        rc = cmd_lineage(_args(ref="demo/model", artifact_dir=chain_store["dir"], max_depth=10))
        out = capsys.readouterr().out
        assert rc == 0
        # model -> features -> scan -> table @ snapshot, in order
        assert out.index("model-1@v=1") < out.index("feat-1@v=1") < out.index("scan-1@v=1")
        assert "table file:///wh#db.events  @ snapshot 111222333" in out

    def test_json_tree(self, chain_store, capsys):
        rc = cmd_lineage(
            _args(ref="demo/model", artifact_dir=chain_store["dir"], max_depth=10, format="json")
        )
        assert rc == 0
        tree = json.loads(capsys.readouterr().out)
        assert tree["artifact_id"] == "model-1"
        leaf = tree["inputs"][0]["inputs"][0]["inputs"][0]
        assert leaf == {"uri": "file:///wh#db.events", "version": "111222333"}

    def test_max_depth_cuts_recursion(self, chain_store, capsys):
        rc = cmd_lineage(
            _args(ref="demo/model", artifact_dir=chain_store["dir"], max_depth=1, format="json")
        )
        assert rc == 0
        tree = json.loads(capsys.readouterr().out)
        # depth 1: features expanded, scan stays a URI leaf
        feat = tree["inputs"][0]
        assert feat["artifact_id"] == "feat-1"
        assert feat["inputs"][0]["uri"] == "strata://artifact/scan-1@v=1"


class TestPull:
    def test_pull_by_name_to_path(self, chain_store, tmp_path, capsys):
        out_file = tmp_path / "model.arrow"
        rc = cmd_pull(_args(ref="demo/model", artifact_dir=chain_store["dir"], to=str(out_file)))
        assert rc == 0
        table = ipc.open_stream(out_file.read_bytes()).read_all()
        assert table.num_rows == 1

    def test_pull_reads_a_build_attempts_bytes(self, tmp_path):
        """A transform build's output lives under its attempt's key, not the id."""
        artifact_dir = tmp_path / "artifacts"
        artifact_dir.mkdir()
        store = ArtifactStore(artifact_dir)
        store.create_artifact("built-1", "prov-built")
        store.write_blob("built-1", 1, _ipc_bytes(3), attempt="ab" * 16)
        store.finalize_artifact("built-1", 1, "{}", 3, 100, blob_attempt="ab" * 16)

        out_file = tmp_path / "built.arrow"
        rc = cmd_pull(_args(ref="built-1@v=1", artifact_dir=str(artifact_dir), to=str(out_file)))
        assert rc == 0
        assert ipc.open_stream(out_file.read_bytes()).read_all().num_rows == 3
        reset_artifact_store()

    def test_pull_unknown_exits_one(self, chain_store, tmp_path):
        rc = cmd_pull(_args(ref="ghost", artifact_dir=chain_store["dir"], to=str(tmp_path / "x")))
        assert rc == 1


class TestTheStoreItOpens:
    def test_it_finds_the_store_through_strata_artifact_dir(self, chain_store, monkeypatch, capsys):
        """A server's STRATA_ARTIFACT_DIR is honoured without --artifact-dir."""
        monkeypatch.setenv("STRATA_ARTIFACT_DIR", chain_store["dir"])

        assert cmd_show(_args(ref="demo/model", artifact_dir=None)) == 0
        assert "model-1@v=1" in capsys.readouterr().out


class TestWhichStoreACommandReads:
    def test_artifact_dir_names_one_local_store_whatever_the_environment_says(
        self, chain_store, monkeypatch
    ):
        """With server settings in the shell, --artifact-dir must not pair a local store's rows with
        the team bucket's bytes.
        """
        from vestigo.blob_store import LocalBlobStore

        from strata.artifact.cli import _open_store

        monkeypatch.setenv("STRATA_ARTIFACT_BLOB_BACKEND", "s3")
        monkeypatch.setenv("STRATA_ARTIFACT_S3_BUCKET", "team-bucket")
        store = _open_store(chain_store["dir"])

        assert store is not None
        assert isinstance(store.blob_store, LocalBlobStore)
        assert store.get_latest_version("model-1") is not None

    def test_artifact_dir_opens_even_when_the_environment_is_incoherent(
        self, chain_store, monkeypatch
    ):
        from strata.artifact.cli import _open_store

        monkeypatch.setenv("STRATA_MULTI_TENANT_ENABLED", "true")  # personal mode refuses it

        assert _open_store(chain_store["dir"]) is not None

    def test_without_artifact_dir_it_reads_tool_strata_in_pyproject(
        self, chain_store, tmp_path, monkeypatch
    ):
        """The CLI reads [tool.strata] like the server, not only the environment."""
        from strata.artifact.cli import _open_store

        project = tmp_path / "project"
        project.mkdir()
        (project / "pyproject.toml").write_text(
            # A literal string: a Windows path's backslashes are not escapes.
            f"[tool.strata]\nartifact_dir = '{chain_store['dir']}'\n"
        )
        monkeypatch.chdir(project)
        monkeypatch.delenv("STRATA_ARTIFACT_DIR", raising=False)

        store = _open_store(None)
        assert store is not None
        assert str(store.db_path).startswith(chain_store["dir"])

    def test_a_missing_store_is_reported_and_not_created(self, tmp_path, monkeypatch, capsys):
        """Loading config creates a personal-mode artifact_dir, so a typo must not leave an empty
        store.
        """
        from strata.artifact.cli import _open_store

        typo = tmp_path / "artifcats"
        monkeypatch.setenv("STRATA_ARTIFACT_DIR", str(typo))
        monkeypatch.chdir(tmp_path)

        assert _open_store(None) is None
        assert "no artifact store" in capsys.readouterr().err
        assert not (typo / "artifacts.sqlite").exists()


class TestTenantAgnosticResolution:
    def test_legacy_default_tenant_name_resolves(self, tmp_path, capsys):
        """A name written under legacy '_default' is still findable by the CLI."""
        artifact_dir = tmp_path / "artifacts"
        artifact_dir.mkdir()
        store = ArtifactStore(artifact_dir)
        store.create_artifact("legacy-1", "prov-x", tenant="_default")
        store.write_blob("legacy-1", 1, _ipc_bytes(2))
        store.finalize_artifact("legacy-1", 1, "{}", 2, 100)
        store.set_name("old/model", "legacy-1", 1, tenant="_default")

        rc = cmd_show(_args(ref="old/model", artifact_dir=str(artifact_dir)))
        out = capsys.readouterr().out
        assert rc == 0
        assert "legacy-1@v=1" in out
        reset_artifact_store()

    def _two_tenant_store(self, tmp_path):
        """A store where two tenants publish the same name 'shared/model'."""
        artifact_dir = tmp_path / "artifacts"
        artifact_dir.mkdir()
        store = ArtifactStore(artifact_dir)
        for tenant, aid in (("team-a", "a-1"), ("team-b", "b-1")):
            store.create_artifact(aid, f"prov-{aid}", tenant=tenant)
            store.write_blob(aid, 1, _ipc_bytes(1))
            store.finalize_artifact(aid, 1, "{}", 1, 10)
            store.set_name("shared/model", aid, 1, tenant=tenant)
        return str(artifact_dir)

    def test_ambiguous_name_without_tenant_errors(self, tmp_path, capsys):
        artifact_dir = self._two_tenant_store(tmp_path)
        rc = cmd_show(_args(ref="shared/model", artifact_dir=artifact_dir))
        err = capsys.readouterr().err
        assert rc == 1
        assert "multiple tenants" in err
        reset_artifact_store()

    def test_tenant_flag_disambiguates(self, tmp_path, capsys):
        artifact_dir = self._two_tenant_store(tmp_path)
        rc = cmd_show(_args(ref="shared/model", artifact_dir=artifact_dir, tenant="team-a"))
        out = capsys.readouterr().out
        assert rc == 0
        assert "a-1@v=1" in out
        assert "tenant:    team-a" in out
        reset_artifact_store()

    def test_json_payload_includes_tenant(self, tmp_path, capsys):
        artifact_dir = self._two_tenant_store(tmp_path)
        rc = cmd_show(
            _args(ref="shared/model", artifact_dir=artifact_dir, tenant="team-b", format="json")
        )
        payload = json.loads(capsys.readouterr().out)
        assert rc == 0
        assert payload["tenant"] == "team-b"
        assert "principal" in payload
        reset_artifact_store()


class TestAliasRefsAndAudit:
    """CLI alias refs (name@alias) and the audit command."""

    def test_show_resolves_alias_ref(self, chain_store, capsys):
        store = chain_store["store"]
        store.set_alias("demo/model", "champion", "model-1", 1)

        rc = cmd_show(_args(ref="demo/model@champion", artifact_dir=chain_store["dir"]))
        out = capsys.readouterr().out
        assert rc == 0
        assert "model-1@v=1" in out
        assert "demo/model@champion" in out  # rendered in aliases line

    def test_audit_renders_moves(self, chain_store, capsys):
        from strata.artifact.cli import cmd_audit

        store = chain_store["store"]
        store.set_alias("demo/model", "champion", "feat-1", 1)
        store.set_alias("demo/model", "champion", "model-1", 1)

        rc = cmd_audit(
            _args(ref=None, artifact_dir=chain_store["dir"], name="demo/model", limit=50)
        )
        out = capsys.readouterr().out
        assert rc == 0
        assert "alias_set" in out
        assert "demo/model@champion" in out
        # cross-artifact move shows both sides: feat-1@v1 -> model-1@v1
        assert "feat-1@v1 -> model-1@v1" in out

    def test_audit_json(self, chain_store, capsys):
        from strata.artifact.cli import cmd_audit

        store = chain_store["store"]
        store.set_tag("model-1", 1, "auc", "0.9")
        rc = cmd_audit(
            _args(ref=None, artifact_dir=chain_store["dir"], name=None, limit=50, format="json")
        )
        assert rc == 0
        entries = json.loads(capsys.readouterr().out)
        assert any(e["action"] == "tag_set" and e["key"] == "auc" for e in entries)


class TestPending:
    """``strata artifact pending``: protected-alias changes awaiting approval."""

    def test_an_empty_queue_says_so(self, chain_store, capsys):
        from strata.artifact.cli import cmd_pending

        assert cmd_pending(_args(artifact_dir=chain_store["dir"])) == 0

        assert capsys.readouterr().out == "no pending changes\n"

    def test_each_change_names_its_target_and_requester(self, chain_store, capsys):
        from strata.artifact.cli import cmd_pending

        store = chain_store["store"]
        store.set_alias("demo/model", "champion", "feat-1", 1)
        store.request_alias_change(
            "demo/model", "champion", "set", artifact_id="model-1", version=1, actor="ana"
        )
        store.request_alias_change("demo/raw", "stable", "delete")

        assert cmd_pending(_args(artifact_dir=chain_store["dir"])) == 0

        # Ordered by request time, which two quick requests can share: found by target.
        lines = capsys.readouterr().out.splitlines()
        assert len(lines) == 2
        (set_line,) = [line for line in lines if "demo/model@champion" in line]
        (delete_line,) = [line for line in lines if "demo/raw@stable" in line]
        assert "demo/model@champion" in set_line
        assert set_line.endswith("set -> model-1@v=1  [ana]")
        assert "demo/raw@stable" in delete_line
        # No requester recorded: a dash, not "None".
        assert delete_line.endswith("delete  [-]")

    def test_json_is_the_queue(self, chain_store, capsys):
        from strata.artifact.cli import cmd_pending

        chain_store["store"].request_alias_change(
            "demo/model", "champion", "set", artifact_id="model-1", version=1, actor="ana"
        )

        assert cmd_pending(_args(artifact_dir=chain_store["dir"], format="json")) == 0

        (entry,) = json.loads(capsys.readouterr().out)
        assert (entry["name"], entry["alias"], entry["action"]) == ("demo/model", "champion", "set")
        assert (entry["artifact_id"], entry["version"], entry["requested_by"]) == (
            "model-1",
            1,
            "ana",
        )


class TestPublish:
    """``strata artifact publish`` and the disclosure it prints first."""

    def test_publish_lists_every_step_the_link_will_expose(self, chain_store, capsys):
        """Publishing exposes the whole ancestry, so the disclosure must name every step.

        Upstream cell source can name private dataset paths.
        """
        from strata.artifact.cli import cmd_publish

        rc = cmd_publish(
            _args(
                ref="demo/model",
                artifact_dir=chain_store["dir"],
                title=None,
                max_depth=10,
                here=False,
            )
        )

        assert rc == 0
        out = capsys.readouterr().out
        assert "/p/" in out
        for step in ("model-1@v=1", "feat-1@v=1", "scan-1@v=1"):
            assert step in out, f"{step} is exposed by the link but was not disclosed"

    @pytest.mark.parametrize(
        ("env", "prefix"),
        [
            ({}, "/p/"),
            ({"STRATA_PUBLIC_BASE_PATH": "/strata"}, "/strata/p/"),
            (
                {
                    "STRATA_PUBLIC_BASE_URL": "https://lab.example/",
                    "STRATA_PUBLIC_BASE_PATH": "/strata",
                },
                "https://lab.example/strata/p/",
            ),
        ],
    )
    def test_the_printed_link_carries_the_servers_base(
        self, chain_store, capsys, monkeypatch, env, prefix
    ):
        """The link must resolve where the server is reached, as the page's own links do."""
        from strata.artifact.cli import cmd_publish

        for name, value in env.items():
            monkeypatch.setenv(name, value)
        rc = cmd_publish(
            _args(ref="demo/model", artifact_dir=chain_store["dir"], title=None, max_depth=10)
        )

        assert rc == 0
        line = next(x for x in capsys.readouterr().out.splitlines() if "is public at" in x)
        assert line.split(" is public at ")[1].startswith(prefix), line

    def test_a_shared_upstream_is_disclosed_once(self, chain_store, capsys):
        """A diamond's shared step is listed once.

        ``_walk_lineage`` renders a tree, so a shared step appears expanded and again as a bare
        leaf; the disclosure must be the actual set of steps.
        """
        from strata.artifact.cli import cmd_publish

        store = chain_store["store"]
        # Make it a diamond: the model reads the scan directly as well as
        # through the features.
        store.create_artifact(
            "diamond-1",
            "prov-diamond",
            transform_spec=TransformSpec(executor="train@v1", params={}, inputs=[]),
            input_versions={
                "strata://artifact/feat-1@v=1": "feat-1@v=1",
                "strata://artifact/scan-1@v=1": "scan-1@v=1",
            },
        )
        store.write_blob("diamond-1", 1, _ipc_bytes(1))
        store.finalize_artifact("diamond-1", 1, schema_json="", row_count=1, byte_size=1)

        cmd_publish(
            _args(
                ref="diamond-1",
                artifact_dir=chain_store["dir"],
                title=None,
                max_depth=10,
                here=False,
            )
        )

        listed = [
            line.strip("  - ").strip()
            for line in capsys.readouterr().out.splitlines()
            if line.startswith("  - ")
        ]

        assert len(listed) == len(set(listed)), f"a step was disclosed twice: {listed}"
        assert not any(s.startswith("strata://") for s in listed), (
            f"steps must be named one way, not two: {listed}"
        )
        assert "scan-1@v=1" in listed

    def test_unpublish_withdraws_and_is_not_repeatable(self, chain_store, capsys):
        from strata.artifact.cli import cmd_publish, cmd_unpublish

        cmd_publish(
            _args(
                ref="demo/model",
                artifact_dir=chain_store["dir"],
                title=None,
                max_depth=10,
                here=False,
            )
        )
        token = chain_store["store"].list_publications()[0].id

        assert cmd_unpublish(_args(token=token, artifact_dir=chain_store["dir"])) == 0
        assert "Withdrawn" in capsys.readouterr().out

        assert cmd_unpublish(_args(token=token, artifact_dir=chain_store["dir"])) == 1


class TestPublishAuthor:
    def test_republishing_says_the_author_did_not_take(self, chain_store, capsys):
        """Publishing is idempotent, so a later --author is dropped and must not be reported as
        applied.
        """
        from strata.artifact.cli import cmd_publish

        base = {
            "ref": "demo/model",
            "artifact_dir": chain_store["dir"],
            "max_depth": 10,
            "here": False,
        }
        cmd_publish(_args(title=None, author=None, **base))
        capsys.readouterr()

        cmd_publish(_args(title=None, author="F. Li", **base))

        out = capsys.readouterr().out
        assert "already published" in out
        assert "does not change that" in out


class TestArchive:
    """``strata artifact archive``: the copy that needs no server."""

    @staticmethod
    def _archive(chain_store, tmp_path, **overrides):
        from strata.artifact.cli import cmd_archive

        dest = tmp_path / "bundle"
        args = {
            "ref": "demo/model",
            "artifact_dir": chain_store["dir"],
            "to": str(dest),
            "title": "Figure 3",
            "author": "F. Li",
            "max_depth": 10,
        }
        args.update(overrides)
        assert cmd_archive(_args(**args)) == 0
        return dest

    def test_the_bundle_opens_without_a_server(self, chain_store, tmp_path):
        """No route references: the page has to work from a Zenodo download."""
        dest = self._archive(chain_store, tmp_path)
        html = (dest / "index.html").read_text()

        assert "/p/" not in html, "an archived page must not link at a server"
        assert (dest / "manifest.json").exists()
        assert (dest / "README.md").exists()

    def test_the_recorded_digest_is_the_one_a_reader_computes(self, chain_store, tmp_path):
        """The README tells readers to sha256sum and compare, so the recorded digest must come from
        the bytes written.
        """
        import hashlib
        import json as jsonlib

        dest = self._archive(chain_store, tmp_path)
        manifest = jsonlib.loads((dest / "manifest.json").read_text())
        # The record names its payload: a tabular bundle also carries a Parquet rendering,
        # so "the artifact file" would be ambiguous.
        payload = dest / manifest["content_file"]

        assert manifest["content_sha256"] == hashlib.sha256(payload.read_bytes()).hexdigest()
        assert manifest["content_sha256"] in (dest / "README.md").read_text()

    def test_archiving_grants_nobody_access_to_the_server(self, chain_store, tmp_path):
        """Archiving is not publishing: it must not mint a live public link."""
        self._archive(chain_store, tmp_path)

        assert chain_store["store"].list_publications() == []

    def test_it_carries_the_whole_chain_not_just_the_artifact(self, chain_store, tmp_path):
        import json as jsonlib

        dest = self._archive(chain_store, tmp_path)
        manifest = jsonlib.loads((dest / "manifest.json").read_text())

        uris = {n["uri"] for n in manifest["lineage"]["nodes"]}
        assert any("feat-1" in u for u in uris)
        assert any("scan-1" in u for u in uris)

    def test_it_does_not_date_itself_as_a_publication(self, chain_store, tmp_path):
        """Archiving publishes nothing, so the bundle must not report a ``published_at``."""
        import json as jsonlib

        dest = self._archive(chain_store, tmp_path)
        manifest = jsonlib.loads((dest / "manifest.json").read_text())

        assert "publication" not in manifest
        assert "archived_at" in manifest["archive"]
        assert "Archived" in (dest / "index.html").read_text()

    def test_a_payload_is_referenced_not_embedded(self, chain_store, tmp_path):
        """The file sits beside the page; base64 would double it and can break index.html."""
        dest = self._archive(chain_store, tmp_path)

        assert "data:image/png;base64," not in (dest / "index.html").read_text()

    def test_it_refuses_a_non_empty_destination(self, chain_store, tmp_path):
        """`--to .` must not clobber someone's README."""
        from strata.artifact.cli import cmd_archive

        dest = tmp_path / "occupied"
        dest.mkdir()
        (dest / "README.md").write_text("someone else's work")

        rc = cmd_archive(
            _args(
                ref="demo/model",
                artifact_dir=chain_store["dir"],
                to=str(dest),
                title=None,
                author=None,
                max_depth=10,
            )
        )

        assert rc == 1
        assert (dest / "README.md").read_text() == "someone else's work"

    def test_an_unfinished_artifact_is_not_archivable(self, chain_store, tmp_path):
        """A half-written blob digests like any other, so it must not become a deposit record."""
        from strata.artifact.cli import cmd_archive

        store = chain_store["store"]
        store.create_artifact("halfway", "f" * 64)
        with store.open_blob_writer("halfway", 1) as writer:
            writer.write(b"partial")

        rc = cmd_archive(
            _args(
                ref="halfway",
                artifact_dir=chain_store["dir"],
                to=str(tmp_path / "bundle"),
                title=None,
                author=None,
                max_depth=10,
            )
        )

        assert rc == 1
        assert not (tmp_path / "bundle").exists()

    def test_the_author_is_credited_when_given(self, chain_store, tmp_path):
        """A local run has no authenticated identity, so this is the only way a name reaches the
        page.
        """
        dest = self._archive(chain_store, tmp_path)

        assert "F. Li" in (dest / "index.html").read_text()


class TestReadOnlyCommandsDoNotMigrate:
    """Inspecting a backup, or a store older nodes still serve, must leave it as it was."""

    @pytest.fixture
    def old_store(self, chain_store):
        """The chain store stamped as schema 5, the version 0.8.0 wrote; the later
        migrations are idempotent, so they re-run cleanly on it."""
        import sqlite3

        db_path = chain_store["store"].db_path
        conn = sqlite3.connect(db_path)
        conn.execute("UPDATE schema_version SET version = 5")
        conn.commit()
        conn.close()
        return chain_store["dir"], db_path

    @staticmethod
    def _versions(db_path) -> list[int]:
        import sqlite3

        conn = sqlite3.connect(db_path)
        try:
            return [row[0] for row in conn.execute("SELECT version FROM schema_version")]
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("command", "extra"),
        [
            ("cmd_list", {"state": None, "limit": 5}),
            ("cmd_show", {"ref": "demo/model", "tenant": None}),
            ("cmd_lineage", {"ref": "demo/model", "tenant": None, "max_depth": 5}),
            ("cmd_verify", {"tenant": None}),
            ("cmd_audit", {"name": None, "limit": 5}),
            ("cmd_pending", {}),
        ],
    )
    def test_an_older_store_is_refused_and_left_at_its_version(
        self, old_store, capsys, command, extra
    ):
        from strata.artifact import cli as artifact_cli

        artifact_dir, db_path = old_store

        rc = getattr(artifact_cli, command)(_args(artifact_dir=artifact_dir, **extra))

        assert rc == 2
        assert max(self._versions(db_path)) == 5
        err = capsys.readouterr().err
        assert "version 5, older than this vestigo" in err
        assert "open it once with a writer of this version" in err

    def test_a_write_command_still_migrates(self, old_store):
        from vestigo.store import _LATEST_SCHEMA_VERSION

        from strata.artifact.cli import _open_store

        artifact_dir, db_path = old_store

        assert _open_store(artifact_dir) is not None
        assert max(self._versions(db_path)) == _LATEST_SCHEMA_VERSION

    def test_a_current_store_reads_without_writing_a_version(self, chain_store):
        before = self._versions(chain_store["store"].db_path)

        assert cmd_list(_args(artifact_dir=chain_store["dir"], state=None, limit=5)) == 0
        assert self._versions(chain_store["store"].db_path) == before
