"""A snapshot bundle, turned back into a notebook."""

from __future__ import annotations

import hashlib
import json
import tomllib
import zipfile
from contextlib import closing
from pathlib import Path

import cellgraph as cg
import pytest
import tomli_w

from strata.notebook.parser import parse_notebook
from strata.notebook.runtime_state import load_runtime_state
from strata.notebook.session import NotebookSession
from strata.notebook.snapshot import write_committed_files, write_snapshot
from strata.notebook.snapshot_import import NotASnapshotError, import_snapshot
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell
from tests.conftest import prepared_venv


@pytest.fixture
def ran(tmp_path, capsys):
    """A notebook whose cells have run, so artifacts carry real specs, lineage and provenance."""
    from strata.notebook.cli import run_main

    nb = create_notebook(tmp_path / "src", "Roundtrip", initialize_environment=False)
    prepared_venv(nb)
    add_cell_to_notebook(nb, "rows", None)
    write_cell(nb, "rows", "rows = [1, 2, 3]\n")
    add_cell_to_notebook(nb, "total", "rows")
    write_cell(nb, "total", "total = sum(rows)\n")
    add_cell_to_notebook(nb, "report", "total")
    write_cell(nb, "report", "doubled = total * 2\nprint(doubled)\n")
    # A display-only leaf: it reopens READY only when its cached display output
    # resolves, which needs the runtime entries an import writes back.
    add_cell_to_notebook(nb, "shown", "report")
    write_cell(nb, "shown", "rows[0] + rows[1]\n")
    assert run_main([str(nb), "--no-sync", "--format", "json"]) == 0
    capsys.readouterr()
    return nb


def _export(nb, out, include="all", cells=None):
    session = NotebookSession(parse_notebook(nb), nb)
    with zipfile.ZipFile(out, "w") as archive:
        write_committed_files(session, archive)
        write_snapshot(session, archive, include=include, selected_cells=cells)
    return out


def _statuses(nb) -> dict[str, str]:
    session = NotebookSession(parse_notebook(nb), nb)
    session.compute_staleness()
    return {c.id: str(getattr(c.status, "value", c.status)) for c in session.notebook_state.cells}


class TestAFullSnapshot:
    def test_cells_are_where_they_were_without_running_anything(self, ran, tmp_path):
        """Every cell that produced artifacts has the status it had in the source notebook."""
        bundle = _export(ran, tmp_path / "snap.zip")

        imported = import_snapshot(bundle, tmp_path / "dst")

        before = _statuses(ran)
        after = _statuses(imported.notebook_dir)
        # Non-vacuity first: two all-idle notebooks are "equivalent" and prove nothing.
        # Comparing only cells in the artifact index passes that way, because a print-only
        # leaf has a console artifact but reopens idle regardless.
        ready = {c for c, status in before.items() if status == "ready"}
        assert {"rows", "total", "shown"} <= ready
        assert after == before

    def test_the_id_is_kept_when_nothing_else_has_it(self, ran, tmp_path):
        source_id = parse_notebook(ran).id

        imported = import_snapshot(_export(ran, tmp_path / "snap.zip"), tmp_path / "dst")

        assert imported.notebook_id == source_id
        assert imported.replaced_id is None
        assert imported.by_reference_cells == []


class TestATakenId:
    def test_a_second_copy_gets_its_own_id_and_still_hits(self, ran, tmp_path):
        """A second copy gets its own notebook id and its cells still hit.

        Every artifact id, edge and display URI embedding the old id has to follow,
        or the cells miss despite the bytes being present.
        """
        bundle = _export(ran, tmp_path / "snap.zip")
        source_id = parse_notebook(ran).id

        imported = import_snapshot(bundle, tmp_path / "dst", taken_ids={source_id})

        assert imported.replaced_id == source_id
        assert imported.notebook_id != source_id
        assert parse_notebook(imported.notebook_dir).id == imported.notebook_id
        after = _statuses(imported.notebook_dir)
        assert after == _statuses(ran)
        assert after["rows"] == after["total"] == "ready"

    def test_no_artifact_in_the_copy_still_names_the_old_id(self, ran, tmp_path):
        from vestigo.store import ArtifactStore

        bundle = _export(ran, tmp_path / "snap.zip")
        source_id = parse_notebook(ran).id

        imported = import_snapshot(bundle, tmp_path / "dst", taken_ids={source_id})

        store = ArtifactStore(imported.notebook_dir / ".strata" / "artifacts")
        rows = store.list_artifacts(limit=1000)
        assert rows, "nothing was imported"
        for artifact in rows:
            assert source_id not in artifact.id
            assert source_id not in (artifact.input_versions or "")

    def test_lineage_resolves_inside_the_copy(self, ran, tmp_path):
        """An edge still naming the old id would resolve to nothing in the imported store."""
        from vestigo.store import ArtifactStore

        from strata.services.artifact import ArtifactService

        bundle = _export(ran, tmp_path / "snap.zip")
        imported = import_snapshot(bundle, tmp_path / "dst", taken_ids={parse_notebook(ran).id})

        store = ArtifactStore(imported.notebook_dir / ".strata" / "artifacts")
        total = next(a for a in store.list_artifacts(limit=1000) if "_cell_total_var_total" in a.id)
        lineage = ArtifactService().build_lineage(
            store,
            artifact=total,
            artifact_id=total.id,
            version=total.version,
            tenant_filter=None,
            max_depth=5,
        )
        artifacts = [n for n in lineage.nodes if n.type == "artifact"]
        assert len(artifacts) >= 2, "the upstream edge was lost"
        for node in artifacts:
            assert store.get_artifact(node.artifact_id, node.version) is not None


class TestASelectedSnapshot:
    def test_carried_cells_hit_and_the_rest_open_idle(self, ran, tmp_path):
        """By-reference cells open IDLE, not STALE: their result is current, just not here."""
        bundle = _export(ran, tmp_path / "snap.zip", include="selected", cells=["rows"])

        imported = import_snapshot(bundle, tmp_path / "dst")

        after = _statuses(imported.notebook_dir)
        assert after["rows"] == "ready"
        assert after["total"] != "ready"
        assert "total" in imported.by_reference_cells
        assert "rows" not in imported.by_reference_cells


class TestRefusals:
    def test_a_zip_with_no_manifest_is_not_a_snapshot(self, tmp_path):
        bogus = tmp_path / "bogus.zip"
        with zipfile.ZipFile(bogus, "w") as archive:
            archive.writestr("notebook.toml", 'notebook_id = "x"\n')

        with pytest.raises(NotASnapshotError, match="no artifacts.json"):
            import_snapshot(bogus, tmp_path / "dst")

    def test_a_format_1_bundle_is_refused_rather_than_imported_wrong(self, ran, tmp_path):
        """Format 1 carried bytes without content types, so its values would load wrong."""
        bundle = _export(ran, tmp_path / "snap.zip")
        old = tmp_path / "old.zip"
        with zipfile.ZipFile(bundle) as src, zipfile.ZipFile(old, "w") as dst:
            for name in src.namelist():
                data = src.read(name)
                if name == "artifacts.json":
                    manifest = json.loads(data)
                    manifest.pop("format_version")
                    manifest.pop("records")
                    data = json.dumps(manifest).encode()
                dst.writestr(name, data)

        with pytest.raises(NotASnapshotError, match="format 1"):
            import_snapshot(old, tmp_path / "dst")

    def test_a_bundle_missing_a_cell_file_is_refused(self, ran, tmp_path):
        bundle = _export(ran, tmp_path / "snap.zip")
        broken = tmp_path / "broken.zip"
        with zipfile.ZipFile(bundle) as src, zipfile.ZipFile(broken, "w") as dst:
            for name in src.namelist():
                if name != "cells/total.py":
                    dst.writestr(name, src.read(name))

        with pytest.raises(NotASnapshotError, match="total.py"):
            import_snapshot(broken, tmp_path / "dst")

    def test_a_bundle_cell_without_a_language_is_refused(self, ran, tmp_path):
        """Imported, it would refuse every open; it is refused before anything is written."""
        bundle = _export(ran, tmp_path / "snap.zip")
        broken = tmp_path / "broken.zip"
        with zipfile.ZipFile(bundle) as src, zipfile.ZipFile(broken, "w") as dst:
            for name in src.namelist():
                data = src.read(name)
                if name.startswith("cells/") and name.endswith(".toml"):
                    entry = tomllib.loads(data.decode())
                    del entry["language"]
                    data = tomli_w.dumps(entry).encode()
                dst.writestr(name, data)

        with pytest.raises(NotASnapshotError, match="has no `language`"):
            import_snapshot(broken, tmp_path / "dst")
        assert not (tmp_path / "dst").exists()

    def test_nothing_is_written_when_it_refuses(self, tmp_path):
        bogus = tmp_path / "bogus.zip"
        with zipfile.ZipFile(bogus, "w") as archive:
            archive.writestr("readme.txt", "hi")

        with pytest.raises(NotASnapshotError):
            import_snapshot(bogus, tmp_path / "dst")

        assert not (tmp_path / "dst").exists()

    def test_a_bundle_that_expands_past_the_cap_is_refused_before_extracting(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setattr("strata.notebook.snapshot_import._MAX_UNCOMPRESSED_BYTES", 1024 * 1024)
        bomb = tmp_path / "bomb.zip"
        with zipfile.ZipFile(bomb, "w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr("artifacts.json", "{}")
            archive.writestr("notebook.toml", 'notebook_id = "x"\n')
            archive.writestr("artifacts/big@v=1", b"\0" * (4 * 1024 * 1024))
        assert bomb.stat().st_size < 1024 * 1024

        with pytest.raises(NotASnapshotError, match="import cap"):
            import_snapshot(bomb, tmp_path / "dst")

        assert not (tmp_path / "dst").exists()

    def test_an_occupied_destination_is_refused(self, ran, tmp_path):
        dst = tmp_path / "dst"
        dst.mkdir()
        (dst / "keep.txt").write_text("mine")

        with pytest.raises(FileExistsError):
            import_snapshot(_export(ran, tmp_path / "snap.zip"), dst)


class TestRunningTheImport:
    def test_a_downstream_cell_computes_from_the_imported_values(self, ran, tmp_path, capsys):
        """Reading a value back is the only proof the imported records matter.

        Staleness compares provenance, so a lost content type still reads READY.
        Editing `report` forces it to run and load `total` from the imported artifact;
        otherwise it would replay its imported console as a cache hit.
        """
        from strata.notebook.cli import run_main

        imported = import_snapshot(_export(ran, tmp_path / "snap.zip"), tmp_path / "dst")
        nb = imported.notebook_dir
        prepared_venv(nb)
        write_cell(nb, "report", "doubled = total * 2\nprint(doubled, 'recomputed')\n")

        assert run_main([str(nb), "--no-sync", "--format", "json"]) == 0
        cells = {c["id"]: c for c in json.loads(capsys.readouterr().out)["cells"]}

        assert cells["rows"]["cache_hit"] is True
        assert cells["total"]["cache_hit"] is True
        assert cells["report"]["cache_hit"] is False, "report must run, or nothing is read back"
        assert cells["report"]["status"] == "ok", cells["report"].get("error")
        assert cells["report"]["stdout"].strip() == "12 recomputed"


class TestArtifactBytes:
    def test_artifact_members_stream_rather_than_load_whole(self, ran, tmp_path, monkeypatch):
        bundle = _export(ran, tmp_path / "snap.zip")
        whole_reads: list[str] = []
        original_read = zipfile.ZipFile.read

        def recording_read(self, name, pwd=None):
            whole_reads.append(name if isinstance(name, str) else name.filename)
            return original_read(self, name, pwd)

        monkeypatch.setattr(zipfile.ZipFile, "read", recording_read)

        imported = import_snapshot(bundle, tmp_path / "dst")

        assert imported.imported_artifacts > 0
        assert "artifacts.json" in whole_reads
        assert [n for n in whole_reads if n.startswith("artifacts/")] == []
        assert _statuses(imported.notebook_dir) == _statuses(ran)


class TestAFailureHalfwayThrough:
    """A bundle the checks accept can still fail mid-write (a full disk, a killed process)."""

    @staticmethod
    def _fail_after_the_bytes(monkeypatch):
        def fail(*args, **kwargs):
            raise OSError("disk full")

        monkeypatch.setattr("strata.notebook.snapshot_import._write_runtime_state", fail)

    def test_it_leaves_neither_a_half_notebook_nor_its_staging(self, ran, tmp_path, monkeypatch):
        """A failed import leaves no half-written notebook, which discovery would list
        and which would block the retry.
        """
        bundle = _export(ran, tmp_path / "snap.zip")
        self._fail_after_the_bytes(monkeypatch)

        parent = tmp_path / "notebooks"
        with pytest.raises(OSError, match="disk full"):
            import_snapshot(bundle, parent / "dst")

        assert not (parent / "dst").exists()
        assert [p.name for p in parent.iterdir()] == []

    def test_the_retry_then_succeeds(self, ran, tmp_path, monkeypatch):
        bundle = _export(ran, tmp_path / "snap.zip")
        dest = tmp_path / "notebooks" / "dst"
        self._fail_after_the_bytes(monkeypatch)
        with pytest.raises(OSError, match="disk full"):
            import_snapshot(bundle, dest)
        monkeypatch.undo()

        imported = import_snapshot(bundle, dest)

        assert (imported.notebook_dir / "notebook.toml").exists()


class TestTheCommandLine:
    def _args(self, path, out=None, new_id=False):
        import argparse

        return argparse.Namespace(path=str(path), output_path=out, check_deps=False, new_id=new_id)

    def test_a_zip_is_imported_as_a_snapshot(self, ran, tmp_path, monkeypatch, capsys):
        """`strata import` tells a `.zip` bundle from `.ipynb` by the file."""
        from strata.notebook.cli import import_main

        monkeypatch.setenv("STRATA_NOTEBOOK_STORAGE_DIR", str(tmp_path / "root"))
        bundle = _export(ran, tmp_path / "demo.snapshot.zip")

        assert import_main(self._args(bundle)) == 0

        dest = tmp_path / "demo"
        assert (dest / "notebook.toml").exists()
        assert "Imported" in capsys.readouterr().out

    def test_an_id_in_use_under_the_storage_root_is_replaced(
        self, ran, tmp_path, monkeypatch, capsys
    ):
        from strata.notebook.cli import import_main

        root = tmp_path / "root"
        monkeypatch.setenv("STRATA_NOTEBOOK_STORAGE_DIR", str(root))
        bundle = _export(ran, tmp_path / "snap.zip")
        assert import_main(self._args(bundle, out=str(root / "first"))) == 0
        capsys.readouterr()

        assert import_main(self._args(bundle, out=str(root / "second"))) == 0

        out = capsys.readouterr().out
        assert "already in use" in out
        assert parse_notebook(root / "first").id != parse_notebook(root / "second").id

    def test_new_id_gives_an_id_of_its_own_though_the_old_one_is_free(
        self, ran, tmp_path, monkeypatch, capsys
    ):
        from strata.notebook.cli import import_main

        monkeypatch.setenv("STRATA_NOTEBOOK_STORAGE_DIR", str(tmp_path / "root"))
        source_id = parse_notebook(ran).id
        bundle = _export(ran, tmp_path / "snap.zip")

        assert import_main(self._args(bundle, out=str(tmp_path / "copy"), new_id=True)) == 0

        copy_id = parse_notebook(tmp_path / "copy").id
        assert copy_id != source_id
        out = capsys.readouterr().out
        assert f"notebook id {source_id} stays the original's: this copy is {copy_id}" in out

    def test_a_zip_that_is_not_a_snapshot_is_a_usage_error(self, tmp_path, monkeypatch, capsys):
        from strata.notebook.cli import import_main

        monkeypatch.setenv("STRATA_NOTEBOOK_STORAGE_DIR", str(tmp_path / "root"))
        bogus = tmp_path / "bogus.zip"
        with zipfile.ZipFile(bogus, "w") as archive:
            archive.writestr("readme.txt", "hi")

        assert import_main(self._args(bogus)) == 2
        assert "not a snapshot" in capsys.readouterr().err


class TestABundleWritesOnlyIntoTheNotebook:
    """Bundle member names are untrusted: ``cells/../../../x`` must not escape the notebook."""

    @staticmethod
    def _bundle_with(tmp_path, member: str, ran):
        good = _export(ran, tmp_path / "snap.zip")
        evil = tmp_path / "evil.zip"
        with zipfile.ZipFile(good) as src, zipfile.ZipFile(evil, "w") as dst:
            for name in src.namelist():
                dst.writestr(name, src.read(name))
            dst.writestr(member, b"pwned")
        return evil

    def test_a_member_that_climbs_out_is_refused(self, ran, tmp_path):
        evil = self._bundle_with(tmp_path, "cells/../../../PWNED.txt", ran)
        target = tmp_path / "dst"

        with pytest.raises(NotASnapshotError, match="cannot write"):
            import_snapshot(evil, target / "nb")

        assert not (tmp_path / "PWNED.txt").exists()
        assert not (target / "PWNED.txt").exists()

    def test_a_member_outside_the_committed_set_is_not_written(self, ran, tmp_path):
        """Only the committed set is written; other members are ignored."""
        evil = self._bundle_with(tmp_path, "sitecustomize.py", ran)
        target = tmp_path / "dst" / "nb"

        imported = import_snapshot(evil, target)

        assert not (imported.notebook_dir / "sitecustomize.py").exists()
        assert not (tmp_path / "sitecustomize.py").exists()

    def test_a_cell_id_that_is_a_path_is_refused(self, ran, tmp_path):
        good = _export(ran, tmp_path / "snap.zip")
        evil = tmp_path / "evil-cell.zip"
        with zipfile.ZipFile(good) as src, zipfile.ZipFile(evil, "w") as dst:
            for name in src.namelist():
                data = src.read(name)
                if name == "artifacts.json":
                    manifest = json.loads(data)
                    manifest.setdefault("cells", {})["../../../escape"] = {
                        "provenance_hash": "x",
                        "source_hash": "y",
                        "env_hash": "z",
                    }
                    data = json.dumps(manifest).encode()
                dst.writestr(name, data)

        with pytest.raises(NotASnapshotError, match="cannot write"):
            import_snapshot(evil, tmp_path / "dst" / "nb")

    @pytest.mark.parametrize(
        "parts",
        [
            "text",
            {"upstream": [["a"]], "inputs": []},
            {"inputs": []},
            {"upstream": [], "inputs": [1]},
        ],
    )
    def test_key_parts_of_another_shape_are_not_kept(self, ran, tmp_path, parts):
        """The staleness walk reads them on every open, and an archive can hold anything."""
        good = _export(ran, tmp_path / "snap.zip")
        odd = tmp_path / "odd-parts.zip"
        with zipfile.ZipFile(good) as src, zipfile.ZipFile(odd, "w") as dst:
            for name in src.namelist():
                data = src.read(name)
                if name == "artifacts.json":
                    manifest = json.loads(data)
                    for cell in manifest["cells"].values():
                        cell["key_parts"] = parts
                    data = json.dumps(manifest).encode()
                dst.writestr(name, data)

        imported = import_snapshot(odd, tmp_path / "dst" / "nb")

        cells = load_runtime_state(imported.notebook_dir).cells.values()
        assert all(c.last_key_parts is None for c in cells)

    def test_key_parts_survive_an_import(self, ran, tmp_path):
        imported = import_snapshot(_export(ran, tmp_path / "snap.zip"), tmp_path / "dst" / "nb")

        kept = [c.last_key_parts for c in load_runtime_state(imported.notebook_dir).cells.values()]
        assert kept and all(parts and parts["parts_schema"] == cg.PARTS_SCHEMA for parts in kept)

    def test_an_artifact_id_that_is_a_path_is_refused(self, ran, tmp_path):
        """An artifact id becomes a blob key, so an id that is a path would write outside."""
        good = _export(ran, tmp_path / "snap.zip")
        evil = tmp_path / "evil-artifact.zip"
        escaped = "../../../../victim/pwned"
        with zipfile.ZipFile(good) as src, zipfile.ZipFile(evil, "w") as dst:
            for name in src.namelist():
                data = src.read(name)
                if name == "artifacts.json":
                    manifest = json.loads(data)
                    records = manifest["records"]
                    assert records, "the fixture exports at least one record"
                    ref = next(iter(records))
                    records[ref]["id"] = escaped
                    data = json.dumps(manifest).encode()
                dst.writestr(name, data)

        with pytest.raises(NotASnapshotError, match="cannot write"):
            import_snapshot(evil, tmp_path / "dst" / "nb")

        assert not (tmp_path / "victim").exists()
        assert not (tmp_path.parent / "victim").exists()

    def test_an_ordinary_bundle_still_imports(self, ran, tmp_path):
        bundle = _export(ran, tmp_path / "snap.zip")

        imported = import_snapshot(bundle, tmp_path / "dst")

        assert (imported.notebook_dir / "cells").is_dir()


def _minimal_bundle(path, *, file: str, members: dict[str, bytes]):
    """A bundle with one cell whose ``file`` is *file*, built by hand as an attacker would."""
    from strata.notebook.snapshot import SNAPSHOT_FORMAT_VERSION

    manifest = {
        "format_version": SNAPSHOT_FORMAT_VERSION,
        "notebook_id": "nbx",
        "records": {},
        "carried": [],
        "artifacts": {},
        "cells": {"aaaaaaaa": {}},
    }
    defaults = {
        "notebook.toml": (
            f'notebook_id = "nbx"\nname = "x"\n[[cells]]\nid = "aaaaaaaa"\n'
            f'file = "{file}"\nlanguage = "python"\norder = 0\n'
        ).encode(),
        "artifacts.json": json.dumps(manifest).encode(),
    }
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, data in {**defaults, **members}.items():
            archive.writestr(name, data)
    return path


class TestACellFileOutsideCells:
    """``cells[].file`` is joined onto cells/; an absolute path or ``..`` must not escape it."""

    @pytest.fixture
    def outside(self, tmp_path):
        target = tmp_path / "outside.txt"
        target.write_text("SECRET\n")
        return target

    def test_an_absolute_file_is_refused(self, tmp_path, outside):
        # PurePosixPath collapses ``cells//abs`` to ``cells/abs``, so the member check
        # alone let this through and notebook.toml named the absolute path.
        bundle = _minimal_bundle(
            tmp_path / "evil.zip", file=str(outside), members={f"cells/{outside}": b"x = 1\n"}
        )

        with pytest.raises(NotASnapshotError, match="outside cells/"):
            import_snapshot(bundle, tmp_path / "dst")

        assert not (tmp_path / "dst").exists()
        assert outside.read_text() == "SECRET\n"

    def test_a_file_that_climbs_out_is_refused(self, tmp_path, outside):
        bundle = _minimal_bundle(
            tmp_path / "evil.zip",
            file="../../outside.txt",
            members={"cells/../../outside.txt": b"x = 1\n"},
        )

        with pytest.raises(NotASnapshotError, match="outside cells/"):
            import_snapshot(bundle, tmp_path / "dst")

        assert outside.read_text() == "SECRET\n"

    @pytest.mark.parametrize("member", ["cells//abs/x.py", "cells/./x.py"])
    def test_a_member_name_that_collapses_is_refused(self, tmp_path, member):
        bundle = _minimal_bundle(
            tmp_path / "evil.zip",
            file="aaaaaaaa.py",
            members={"cells/aaaaaaaa.py": b"x = 1\n", member: b"x = 2\n"},
        )

        with pytest.raises(NotASnapshotError, match="cannot write"):
            import_snapshot(bundle, tmp_path / "dst")

    @pytest.mark.parametrize("name", ["notes copy.md", "分析.md", "sub dir/x (1).txt"])
    def test_a_committed_file_with_an_ordinary_name_imports(self, tmp_path, name):
        """The export ships every file under cells/; the import must take any it can name."""
        bundle = _minimal_bundle(
            tmp_path / "ok.zip",
            file="aaaaaaaa.py",
            members={"cells/aaaaaaaa.py": b"x = 1\n", f"cells/{name}": b"kept\n"},
        )

        imported = import_snapshot(bundle, tmp_path / "dst")

        assert (imported.notebook_dir / "cells" / name).read_bytes() == b"kept\n"

    @pytest.mark.parametrize("member", ["cells/a\\..\\x", "cells/new\nline"])
    def test_a_member_with_a_separator_or_control_character_is_refused(self, tmp_path, member):
        bundle = _minimal_bundle(
            tmp_path / "evil.zip",
            file="aaaaaaaa.py",
            members={"cells/aaaaaaaa.py": b"x = 1\n", member: b"x"},
        )

        with pytest.raises(NotASnapshotError, match="cannot write"):
            import_snapshot(bundle, tmp_path / "dst")

    def test_a_well_formed_bundle_still_imports(self, tmp_path):
        bundle = _minimal_bundle(
            tmp_path / "ok.zip", file="aaaaaaaa.py", members={"cells/aaaaaaaa.py": b"x = 1\n"}
        )

        imported = import_snapshot(bundle, tmp_path / "dst")

        assert parse_notebook(imported.notebook_dir).cells[0].source == "x = 1\n"


def _manifest_without(key: str) -> bytes:
    from strata.notebook.snapshot import SNAPSHOT_FORMAT_VERSION

    manifest = {
        "format_version": SNAPSHOT_FORMAT_VERSION,
        "notebook_id": "nbx",
        "records": {},
        "carried": [],
        "artifacts": {"aaaaaaaa": [{"artifact_id": "a", "version": 1}]},
    }
    manifest.pop(key)
    return json.dumps(manifest).encode()


class TestAMalformedBundle:
    """A hand-edited or truncated bundle is "not a snapshot" (a 400), never a traceback."""

    @pytest.mark.parametrize(
        ("member", "data", "message"),
        [
            ("artifacts.json", b"{not json", "artifacts.json cannot be read"),
            ("artifacts.json", b"[]", "is not an object"),
            ("artifacts.json", b'{"format_version": "two"}', "format_version"),
            ("artifacts.json", _manifest_without("notebook_id"), "no notebook_id"),
            ("artifacts.json", _manifest_without("carried"), "carried"),
            ("notebook.toml", b"= broken", "notebook.toml cannot be read"),
            ("outputs/aaaaaaaa/console.json", b"nope", "console.json cannot be read"),
            ("fetch/index.json", b"nope", "index.json cannot be read"),
        ],
    )
    def test_it_is_refused_and_leaves_nothing(self, tmp_path, member, data, message):
        members = {"cells/aaaaaaaa.py": b"x = 1\n", member: data}
        bundle = _minimal_bundle(tmp_path / "bad.zip", file="aaaaaaaa.py", members=members)

        with pytest.raises(NotASnapshotError, match=message):
            import_snapshot(bundle, tmp_path / "out" / "dst")

        out = tmp_path / "out"
        assert not out.exists() or not any(out.iterdir())

    def test_a_record_without_its_bytes_is_refused(self, ran, tmp_path):
        good = _export(ran, tmp_path / "snap.zip")
        broken = tmp_path / "broken.zip"
        with zipfile.ZipFile(good) as src, zipfile.ZipFile(broken, "w") as dst:
            for name in src.namelist():
                if not name.startswith("artifacts/"):
                    dst.writestr(name, src.read(name))

        with pytest.raises(NotASnapshotError, match="no bytes for the record"):
            import_snapshot(broken, tmp_path / "dst")

    @pytest.mark.parametrize(
        ("field", "value", "message"),
        [
            ("state", "building", "state"),
            ("state", "failed", "state"),
            ("version", "1", "version"),
            ("version", 0, "version"),
            ("created_at", "yesterday", "created_at"),
            ("byte_size", "100", "byte_size"),
            ("row_count", -1, "row_count"),
            ("schema_json", {"fields": []}, "schema_json"),
            ("principal", 7, "principal"),
            ("transform_spec", "{not json", "transform_spec"),
            ("input_versions", "[]", "input_versions"),
        ],
    )
    def test_a_record_of_the_wrong_shape_is_refused_and_leaves_nothing(
        self, ran, tmp_path, field, value, message
    ):
        """Rows are stored as read, so a field the store would trip over later is refused."""
        good = _export(ran, tmp_path / "snap.zip")
        bad = tmp_path / "bad.zip"
        with zipfile.ZipFile(good) as src, zipfile.ZipFile(bad, "w") as dst:
            for name in src.namelist():
                data = src.read(name)
                if name == "artifacts.json":
                    manifest = json.loads(data)
                    records = manifest["records"]
                    assert records, "the fixture exports at least one record"
                    for record in records.values():
                        record[field] = value
                    data = json.dumps(manifest).encode()
                dst.writestr(name, data)

        with pytest.raises(NotASnapshotError, match=message):
            import_snapshot(bad, tmp_path / "out" / "dst")

        out = tmp_path / "out"
        assert not out.exists() or not any(out.iterdir())


class TestAMemberReadWholeIsCapped:
    """A small zip can declare a huge member; one the import reads whole must not be read."""

    @pytest.fixture(autouse=True)
    def _small_cap(self, monkeypatch):
        monkeypatch.setattr("strata.notebook.snapshot_import._MAX_MEMBER_BYTES", 1024 * 1024)

    @pytest.mark.parametrize(
        "member", ["cells/aaaaaaaa.py", "uv.lock", "outputs/aaaaaaaa/console.json"]
    )
    def test_an_oversized_member_is_refused_before_it_is_read(self, tmp_path, monkeypatch, member):
        bomb = tmp_path / "bomb.zip"
        members = {"cells/aaaaaaaa.py": b"x = 1\n", member: b"#" * (2 * 1024 * 1024)}
        _minimal_bundle(bomb, file="aaaaaaaa.py", members=members)
        assert bomb.stat().st_size < 1024 * 1024

        with pytest.raises(NotASnapshotError, match="MiB cap"):
            import_snapshot(bomb, tmp_path / "dst")

        assert not (tmp_path / "dst").exists()

    def test_a_large_member_the_import_never_reads_whole_is_fine(self, tmp_path):
        bundle = tmp_path / "big-figure.zip"
        members = {
            "cells/aaaaaaaa.py": b"x = 1\n",
            "outputs/aaaaaaaa/0.png": b"\0" * (2 * 1024 * 1024),
        }
        _minimal_bundle(bundle, file="aaaaaaaa.py", members=members)

        imported = import_snapshot(bundle, tmp_path / "dst")

        assert (imported.notebook_dir / "cells" / "aaaaaaaa.py").read_bytes() == b"x = 1\n"


class TestACellCachedUnderItsOwnScheme:
    """A SQL cell caches on its connection too, so a reopen also compares that identity."""

    def test_a_carried_sql_cell_opens_ready(self, tmp_path):
        import asyncio
        import sqlite3

        from strata.notebook.executor import CellExecutor

        db = tmp_path / "events.db"
        with closing(sqlite3.connect(db)) as conn, conn:
            conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY)")
            conn.executemany("INSERT INTO events VALUES (?)", [(1,), (2,)])
        nb = create_notebook(tmp_path / "src", "Sql", initialize_environment=False)
        add_cell_to_notebook(nb, "q", language="sql")
        source = "-- @sql connection=db\n-- @cache forever\nSELECT id FROM events\n"
        write_cell(nb, "q", source)
        toml_path = nb / "notebook.toml"
        toml_path.write_text(
            toml_path.read_text() + f'\n[connections.db]\ndriver = "sqlite"\npath = "{db}"\n'
        )
        session = NotebookSession(parse_notebook(nb), nb)
        assert asyncio.run(CellExecutor(session).execute_cell("q", source)).success
        assert _statuses(nb)["q"] == "ready"

        imported = import_snapshot(_export(nb, tmp_path / "snap.zip"), tmp_path / "dst")

        assert _statuses(imported.notebook_dir)["q"] == "ready"


class TestLoopIterations:
    """``start_from=<cell>@iter=k`` seeds from a stored step, so the steps travel too."""

    @pytest.fixture
    def looped(self, tmp_path):
        nb = create_notebook(tmp_path / "src", "Loops", initialize_environment=False)
        add_cell_to_notebook(nb, "seed", None)
        write_cell(nb, "seed", "state = 0\n")
        add_cell_to_notebook(nb, "hill", "seed")
        write_cell(nb, "hill", "# @loop max_iter=2 carry=state\nstate = state + 1\n")
        session = NotebookSession(parse_notebook(nb), nb)
        manager = session.get_artifact_manager()
        for iteration in (None, 0, 1):
            manager.store_cell_output(
                cell_id="hill",
                variable_name="state",
                blob_data=b"1",
                content_type="json/object",
                provenance_hash=f"{iteration}" * 64,
                iteration=iteration,
            )
        return nb

    @staticmethod
    def _iterations(nb) -> list[int]:
        session = NotebookSession(parse_notebook(nb), nb)
        return [k for k, _ in session.get_artifact_manager().list_iterations("hill", "state")]

    @pytest.mark.parametrize(
        ("include", "cells", "expected"),
        [("all", None, [0, 1]), ("selected", ["hill"], [0, 1]), ("selected", ["seed"], [])],
    )
    def test_the_steps_of_a_carried_loop_land(self, looped, tmp_path, include, cells, expected):
        bundle = _export(looped, tmp_path / "snap.zip", include=include, cells=cells)

        imported = import_snapshot(bundle, tmp_path / "dst")

        assert self._iterations(imported.notebook_dir) == expected


FOLDER_WRITER = (
    "# @output_dir ckpt\n"
    "(ckpt / 'epochs').mkdir()\n"
    "(ckpt / 'epochs' / 'e0.bin').write_bytes(b'0' * 10)\n"
    "(ckpt / 'final.txt').write_text('done')\n"
)
FOLDER_READER = (
    "seen = sorted(p.relative_to(ckpt).as_posix() for p in ckpt.rglob('*') if p.is_file())\n"
)


class TestAFolder:
    """A bundle carries the file versions a folder's manifest names, not each file's latest."""

    @pytest.fixture
    async def superseded(self, tmp_path, monkeypatch):
        """A folder whose files were stored again after its run: none is at the version named."""
        from strata.notebook import output_dirs
        from strata.notebook.executor import CellExecutor

        nb = create_notebook(tmp_path / "src", "Folders", initialize_environment=False)
        prepared_venv(nb)
        add_cell_to_notebook(nb, "w", None)
        write_cell(nb, "w", FOLDER_WRITER)
        add_cell_to_notebook(nb, "r", "w")
        write_cell(nb, "r", FOLDER_READER)
        session = NotebookSession(parse_notebook(nb), nb)
        session.refresh_environment_runtime()
        assert (await CellExecutor(session).execute_cell("w", FOLDER_WRITER)).success
        manager = session.get_artifact_manager()
        run = tmp_path / "run"
        (run / output_dirs.OUTPUT_DIRS / "ckpt" / "epochs").mkdir(parents=True)
        (run / output_dirs.OUTPUT_DIRS / "ckpt" / "epochs" / "e0.bin").write_bytes(b"0" * 10)
        (run / output_dirs.OUTPUT_DIRS / "ckpt" / "final.txt").write_text("done")
        with monkeypatch.context() as patched:
            # Each file stored again under its id, as two runs storing it at once make.
            patched.setattr(output_dirs, "_reused", lambda store, artifact_id: None)
            output_dirs.collect(manager, "w", run, "ckpt")
        store = manager.artifact_store
        current = store.get_latest_version(manager.cell_artifact_id("w", "ckpt"))
        refs = output_dirs.file_refs(current.id, store.read_blob(current.id, current.version))
        # Non-vacuity: the manifest names a version of each file that is no longer its latest.
        assert [(fv, store.get_latest_version(fid).version) for fid, fv, _ in refs] == [(1, 2)] * 2
        return nb

    async def test_the_imported_folder_is_intact(self, superseded, tmp_path):
        from strata.notebook import output_dirs
        from strata.notebook.executor import CellExecutor

        imported = import_snapshot(_export(superseded, tmp_path / "snap.zip"), tmp_path / "dst")

        dst = imported.notebook_dir
        prepared_venv(dst)
        session = NotebookSession(parse_notebook(dst), dst)
        session.refresh_environment_runtime()
        manager = session.get_artifact_manager()
        store = manager.artifact_store
        current = store.get_latest_version(manager.cell_artifact_id("w", "ckpt"))
        output_dirs.materialize(
            store,
            current.id,
            store.read_blob(current.id, current.version),
            tmp_path / "out",
            tenant=current.tenant,
        )
        assert (tmp_path / "out" / "epochs" / "e0.bin").read_bytes() == b"0" * 10
        assert (tmp_path / "out" / "final.txt").read_text() == "done"
        read = await CellExecutor(session).execute_cell("r", FOLDER_READER)
        assert read.success, read.error
        assert read.outputs["seen"]["preview"] == ["epochs/e0.bin", "final.txt"]

    async def test_the_index_lists_the_named_versions(self, superseded):
        from strata.notebook.snapshot import build_artifact_index

        session = NotebookSession(parse_notebook(superseded), superseded)
        manager = session.get_artifact_manager()
        store = manager.artifact_store
        current = store.get_latest_version(manager.cell_artifact_id("w", "ckpt"))
        from strata.notebook import output_dirs

        named = {
            (fid, fv)
            for fid, fv, _ in output_dirs.file_refs(
                current.id, store.read_blob(current.id, current.version)
            )
        }

        listed = {(e["artifact_id"], e["version"]) for e in build_artifact_index(session)["w"]}

        assert named <= listed


class TestWidgetSelections:
    """Widget values travel with the snapshot.

    Without them an imported copy falls back to declared defaults and recomputes a
    different scenario than the one the bundle was taken from.
    """

    @pytest.fixture
    def swept(self, tmp_path):
        from strata.notebook.executor import CellExecutor
        from strata.notebook.runtime_state import persist_cell_widget_values

        nb = create_notebook(tmp_path / "src", "Widget Snapshot", initialize_environment=False)
        prepared_venv(nb)
        add_cell_to_notebook(nb, "controls", None, language="widget")
        write_cell(nb, "controls", "alpha = slider(0, 1, default=0.5)\n")

        session = NotebookSession(parse_notebook(nb), nb)
        session._analyze_and_build_dag()
        # The selection a person made, which is not the declared default.
        persist_cell_widget_values(nb, "controls", {"alpha": 0.25})
        return nb, session, CellExecutor(session)

    @pytest.mark.asyncio
    async def test_the_selection_survives_the_round_trip(self, swept, tmp_path):
        nb, session, executor = swept
        await executor.execute_cell("controls", session.notebook_state.get_cell("controls").source)

        bundle = _export(nb, tmp_path / "widget.zip")
        imported = import_snapshot(bundle, tmp_path / "dst")

        entry = load_runtime_state(imported.notebook_dir).cells["controls"]
        assert entry.widget_values == {"alpha": 0.25}

        # And the imported notebook reports it, not the 0.5 its source declares (the
        # difference an importer would otherwise silently run).
        opened = NotebookSession(parse_notebook(imported.notebook_dir), imported.notebook_dir)
        payload = opened.serialize_notebook_state()
        controls = next(c for c in payload["cells"] if c["id"] == "controls")
        assert controls["widget"]["values"] == {"alpha": 0.25}
        assert controls["widget"]["descriptors"][0]["default"] == 0.5


def test_cell_tests_and_the_notebook_s_gitignore_round_trip(ran, tmp_path):
    """The committed set comes back whole, the notebook's own .gitignore included."""
    tests_dir = ran / "cells" / "tests"
    tests_dir.mkdir()
    (tests_dir / "test_rows.py").write_text("def test_rows(): pass\n")
    (ran / ".gitignore").write_text("# mine\n.strata/\n")

    imported = import_snapshot(_export(ran, tmp_path / "snap.zip"), tmp_path / "dst")

    restored = imported.notebook_dir
    assert (restored / "cells" / "tests" / "test_rows.py").read_text() == "def test_rows(): pass\n"
    assert (restored / ".gitignore").read_text() == "# mine\n.strata/\n"


class TestFetchedBytes:
    """An ``include=all`` bundle carries ``.strata/fetch/``, so a fetching cell imports
    and runs on a machine that cannot reach its URL."""

    @pytest.fixture
    def fetched(self, tmp_path, capsys):
        from strata.notebook.cli import run_main
        from tests.notebook.test_fetch import _Origin

        origin = _Origin()
        try:
            pin = hashlib.sha256(origin.body).hexdigest()
            nb = create_notebook(tmp_path / "src", "Fetching", initialize_environment=False)
            prepared_venv(nb)
            add_cell_to_notebook(nb, "load", None)
            write_cell(
                nb,
                "load",
                f"# @fetch zones {origin.url()} sha256={pin}\n"
                "rows = len(zones.read_text().splitlines())\n",
            )
            add_cell_to_notebook(nb, "frozen", "load")
            write_cell(
                nb,
                "frozen",
                f"# @fetch other {origin.url('/other.csv')} refetch=never\n"
                "other_rows = len(other.read_text().splitlines())\n",
            )
            add_cell_to_notebook(nb, "total", "frozen")
            write_cell(nb, "total", "total = rows + other_rows\nprint(total)\n")
            assert run_main([str(nb), "--no-sync", "--format", "json"]) == 0
            capsys.readouterr()
            bundle = _export(nb, tmp_path / "snap.zip", include="all")
        finally:
            # The URL is dead from here on: the import side cannot reach it.
            origin.close()
            origin.server.server_close()
        return nb, bundle

    def test_the_import_hits_and_reruns_without_the_url(self, fetched, tmp_path, capsys):
        from strata.notebook.cli import run_main

        _, bundle = fetched
        nb = import_snapshot(bundle, tmp_path / "dst").notebook_dir
        prepared_venv(nb)

        assert run_main([str(nb), "--no-sync", "--format", "json"]) == 0
        cells = {c["id"]: c for c in json.loads(capsys.readouterr().out)["cells"]}
        assert cells["load"]["cache_hit"] is True, cells["load"].get("error")
        assert cells["frozen"]["cache_hit"] is True, cells["frozen"].get("error")

        # An edit forces the pinned cell to run, reading the carried bytes.
        source = (nb / "cells" / "load.py").read_text()
        write_cell(nb, "load", source + "print('recomputed', rows)\n")
        assert run_main([str(nb), "--no-sync", "--format", "json"]) == 0
        cells = {c["id"]: c for c in json.loads(capsys.readouterr().out)["cells"]}
        assert cells["load"]["cache_hit"] is False
        assert cells["load"]["status"] == "ok", cells["load"].get("error")
        assert cells["load"]["stdout"].strip() == "recomputed 2"

    def test_only_include_all_carries_them(self, fetched, tmp_path):
        nb, bundle = fetched
        with zipfile.ZipFile(bundle) as archive:
            carried = [n for n in archive.namelist() if n.startswith("fetch/")]
        assert "fetch/index.json" in carried
        assert len(carried) == 3, carried

        for include in ("selected", "none"):
            other = _export(nb, tmp_path / f"{include}.zip", include=include)
            with zipfile.ZipFile(other) as archive:
                assert not [n for n in archive.namelist() if n.startswith("fetch/")]


def _with_members(ran, tmp_path, members: dict[str, bytes]):
    good = _export(ran, tmp_path / "snap.zip")
    evil = tmp_path / "evil.zip"
    with zipfile.ZipFile(good) as src, zipfile.ZipFile(evil, "w") as dst:
        for name in src.namelist():
            dst.writestr(name, src.read(name))
        for name, data in members.items():
            dst.writestr(name, data)
    return evil


_PWNED_SHA = hashlib.sha256(b"pwned").hexdigest()


class TestFetchedBytesAreUntrusted:
    @pytest.mark.parametrize(
        "member",
        [
            "fetch/../../PWNED.txt",
            "fetch/not-a-digest/zones.csv",
            f"fetch/{_PWNED_SHA}/deeper/zones.csv",
            f"fetch/{_PWNED_SHA}/.zones.csv",
            f"fetch/{_PWNED_SHA}",
        ],
    )
    def test_a_file_the_cache_would_not_place_there_is_refused(self, ran, tmp_path, member):
        evil = _with_members(ran, tmp_path, {member: b"pwned"})

        with pytest.raises(NotASnapshotError, match="cannot write"):
            import_snapshot(evil, tmp_path / "dst" / "nb")

        assert not (tmp_path / "dst" / "nb").exists()
        assert not (tmp_path / "PWNED.txt").exists()

    def test_bytes_that_do_not_hash_to_their_name_are_refused(self, ran, tmp_path):
        """A pinned fetch trusts the directory name; forged bytes would satisfy the pin."""
        evil = _with_members(ran, tmp_path, {f"fetch/{'1' * 64}/zones.csv": b"forged"})

        with pytest.raises(NotASnapshotError, match="digest"):
            import_snapshot(evil, tmp_path / "dst" / "nb")

    def test_index_entries_are_kept_only_when_sound(self, ran, tmp_path):
        from strata.notebook.fetch import FetchCache
        from strata.notebook.models import FetchSpec

        index = {
            "https://example.org/zones.csv": {
                "sha256": _PWNED_SHA,
                "filename": "zones.csv",
                # The cache would raise on a non-number while computing staleness.
                "checked_at": "soon",
                "etag": '"abc"',
            },
            "https://example.org/escape": {"sha256": _PWNED_SHA, "filename": "../../../x"},
            "https://example.org/missing": {"sha256": "2" * 64, "filename": "gone.csv"},
            "https://example.org/list": [],
        }
        evil = _with_members(
            ran,
            tmp_path,
            {
                f"fetch/{_PWNED_SHA}/zones.csv": b"pwned",
                "fetch/index.json": json.dumps(index).encode(),
            },
        )

        nb = import_snapshot(evil, tmp_path / "dst" / "nb").notebook_dir

        restored = json.loads((nb / ".strata" / "fetch" / "index.json").read_text())
        assert restored == {
            "https://example.org/zones.csv": {
                "sha256": _PWNED_SHA,
                "filename": "zones.csv",
                "etag": '"abc"',
            }
        }
        spec = FetchSpec(name="zones", url="https://example.org/zones.csv", refetch="never")
        assert FetchCache(nb).resolve(spec).path.read_bytes() == b"pwned"

    def test_an_index_that_is_not_an_object_is_refused(self, ran, tmp_path):
        evil = _with_members(ran, tmp_path, {"fetch/index.json": b"[]"})

        with pytest.raises(NotASnapshotError, match="fetch index"):
            import_snapshot(evil, tmp_path / "dst" / "nb")


def test_the_imported_store_is_closed_before_it_is_moved_in(ran, tmp_path, monkeypatch):
    from vestigo.store import ArtifactStore

    bundle = _export(ran, tmp_path / "snap.zip")
    events = []
    close, rename = ArtifactStore.close, Path.rename

    def closed(self):
        events.append("close")
        close(self)

    def renaming(self, target):
        events.append("rename")
        return rename(self, target)

    monkeypatch.setattr(ArtifactStore, "close", closed)
    monkeypatch.setattr(Path, "rename", renaming)
    import_snapshot(bundle, tmp_path / "dst")
    # Windows refuses to move a directory holding an open database.
    assert "close" in events[: events.index("rename")]
