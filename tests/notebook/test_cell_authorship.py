"""Which cells an agent wrote, and which a person did.

Each cell records who added it and who last changed it, so on a server where an agent
and a person both write cells the agent's work can be told apart.
"""

from __future__ import annotations

import pathlib
import tomllib

import pytest

from strata.notebook.authorship import LOCAL_AUTHOR, clean_author, resolve_author
from strata.notebook.parser import load_cell_entries, load_cell_metas
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell


@pytest.fixture
def notebook(tmp_path):
    return create_notebook(tmp_path, "Authored", initialize_environment=False)


def _cells(notebook):
    return {c["id"]: c for c in load_cell_entries(notebook)}


class TestResolving:
    def test_a_declared_author_is_taken_when_nobody_is_authenticated(self):
        """A personal server authenticates nobody, so the client's claim is all there is, and a
        claim is the honest amount of trust there.
        """
        assert resolve_author("agent:claude/1") == "agent:claude/1"

    def test_declaring_nothing_is_local(self):
        assert resolve_author(None) == LOCAL_AUTHOR

    def test_an_authenticated_principal_wins_over_a_claim(self, monkeypatch):
        """A client that could name itself where the server authenticates would
        be claiming an identity rather than presenting one."""
        from types import SimpleNamespace

        from strata.auth import principal as auth_module

        monkeypatch.setattr(auth_module, "get_principal", lambda: SimpleNamespace(id="alice"))

        assert resolve_author("agent:pretending-to-be-alice") == "alice"

    def test_a_newline_never_reaches_the_byline(self):
        """This lands in TOML and in a cell view; a control character in the
        middle of a name is not something a caller meant."""
        assert clean_author("ag\nent\t") == "agent"

    def test_an_empty_claim_is_no_claim(self):
        assert clean_author("   ") is None


class TestAdding:
    def test_a_new_cell_records_who_added_it(self, notebook):
        add_cell_to_notebook(notebook, "c1", None, author="agent:claude")

        cell = _cells(notebook)["c1"]
        assert cell["created_by"] == "agent:claude"

    def test_it_also_counts_as_the_last_change(self, notebook):
        """A cell added and not yet edited was last changed by whoever added
        it; an empty ``updated_by`` would read as nobody having touched it."""
        add_cell_to_notebook(notebook, "c1", None, author="agent:claude")

        assert _cells(notebook)["c1"]["updated_by"] == "agent:claude"

    def test_adding_without_an_author_records_nobody(self, notebook):
        add_cell_to_notebook(notebook, "c1", None)

        assert "created_by" not in _cells(notebook)["c1"]


class TestEditing:
    def test_an_edit_by_someone_else_moves_updated_by(self, notebook):
        add_cell_to_notebook(notebook, "c1", None, author="agent:claude")

        write_cell(notebook, "c1", "x = 1", author="local")

        cell = _cells(notebook)["c1"]
        assert cell["created_by"] == "agent:claude"
        assert cell["updated_by"] == "local"

    def test_editing_your_own_cell_does_not_rewrite_its_entry(self, notebook):
        """Recording the author on every debounced flush would turn typing into commit-worthy
        diffs, so the cell's entry is written only when the author changes.
        """
        add_cell_to_notebook(notebook, "c1", None, author="local")
        toml_path = notebook / "cells" / "c1.toml"
        before = toml_path.stat().st_mtime_ns
        original = toml_path.read_bytes()

        for i in range(5):
            write_cell(notebook, "c1", f"x = {i}", author="local")

        assert toml_path.read_bytes() == original
        assert toml_path.stat().st_mtime_ns == before

    def test_the_first_edit_by_a_new_author_writes_once(self, notebook):
        add_cell_to_notebook(notebook, "c1", None, author="local")
        toml_path = notebook / "cells" / "c1.toml"

        write_cell(notebook, "c1", "x = 1", author="agent:claude")
        after_first = toml_path.read_bytes()
        write_cell(notebook, "c1", "x = 2", author="agent:claude")

        assert _cells(notebook)["c1"]["updated_by"] == "agent:claude"
        assert toml_path.read_bytes() == after_first

    def test_a_move_made_while_the_source_is_written_stays(self, notebook, monkeypatch):
        """The author goes into the entry as it is then, not as it was read first."""
        from strata.notebook import writer

        for cell, after in (("c1", None), ("c2", "c1"), ("c3", "c2")):
            add_cell_to_notebook(notebook, cell, after, author="local")
        write_source = writer._write_text_atomic

        def and_a_move(path, text):
            write_source(path, text)
            if path.suffix == ".py":
                # c1 is the one a move to the end gives a new key.
                writer.reorder_cells(notebook, ["c2", "c3", "c1"])

        monkeypatch.setattr(writer, "_write_text_atomic", and_a_move)
        write_cell(notebook, "c1", "x = 1", author="agent:claude")

        assert [c["id"] for c in load_cell_entries(notebook)] == ["c2", "c3", "c1"]
        assert _cells(notebook)["c1"]["updated_by"] == "agent:claude"

    def test_an_edit_with_no_author_leaves_the_record_alone(self, notebook):
        """A caller with no opinion must not erase one someone else recorded."""
        add_cell_to_notebook(notebook, "c1", None, author="agent:claude")

        write_cell(notebook, "c1", "x = 1")

        assert _cells(notebook)["c1"]["updated_by"] == "agent:claude"


class TestItReachesTheView:
    def test_a_cell_added_through_mcp_shows_its_author(self, tmp_path, monkeypatch):
        """An agent's edits are distinguishable on a server that authenticates nobody."""
        import asyncio

        from strata.notebook.mcp_server import _add_cell
        from strata.notebook.parser import parse_notebook
        from strata.notebook.session import NotebookSession, SessionManager

        nb = create_notebook(tmp_path, "Authored", initialize_environment=False)
        sm = SessionManager()
        session = NotebookSession(parse_notebook(nb), nb)
        sm._sessions[session.id] = session

        view = asyncio.run(_add_cell(sm, session.id, "x = 1", author="agent:claude/sub"))

        assert view["created_by"] == "agent:claude/sub"
        assert view["updated_by"] == "agent:claude/sub"
        assert _cells(nb)[view["id"]]["created_by"] == "agent:claude/sub"


class TestRoundTrip:
    def test_write_notebook_toml_keeps_the_fields(self, notebook):
        """It rebuilds each cell entry field by field, so a field it does not list is erased."""
        from strata.notebook.models import NotebookToml
        from strata.notebook.writer import write_notebook_toml

        add_cell_to_notebook(notebook, "c1", None, author="agent:claude")

        with open(notebook / "notebook.toml", "rb") as f:
            raw = tomllib.load(f)
        round_tripped = NotebookToml(
            notebook_id=raw["notebook_id"],
            name=raw["name"],
            created_at=raw["created_at"],
            cells=load_cell_metas(notebook),
        )
        write_notebook_toml(notebook, round_tripped)

        cell = _cells(notebook)["c1"]
        assert cell["created_by"] == "agent:claude"
        assert cell["updated_by"] == "agent:claude"


class TestAddingAVariant:
    """Who added the variant, not who wrote the cell it was cloned from.

    `created_by` records who added a cell, so a person's variant of an assistant's cell
    reads as the person's.
    """

    def _variant_notebook(self, tmp_path, origin_author: str):
        from strata.notebook.parser import parse_notebook
        from strata.notebook.session import NotebookSession
        from strata.notebook.writer import set_variant_mode

        nb = create_notebook(tmp_path, "Variants", initialize_environment=False)
        add_cell_to_notebook(nb, "m1", None, author=origin_author)
        write_cell(nb, "m1", "# @variant model base\npreds = 1\n", author=origin_author)
        set_variant_mode(nb, "model", "sweep")
        return NotebookSession(parse_notebook(nb), nb)

    def test_the_caller_is_credited_not_the_cloned_cell(self, tmp_path):
        session = self._variant_notebook(tmp_path, "agent:claude")

        _name, new_cell_id = session.add_variant("model", author="local")

        cell = _cells(session.path)[new_cell_id]
        assert cell["created_by"] == "local"
        assert cell["updated_by"] == "local"

    def test_a_human_variant_of_an_assistant_cell_reads_as_human(self, tmp_path):
        session = self._variant_notebook(tmp_path, "assistant")

        _name, new_cell_id = session.add_variant("model", author="local")

        assert _cells(session.path)[new_cell_id]["created_by"] != "assistant"

    def test_the_origin_cell_is_left_alone(self, tmp_path):
        session = self._variant_notebook(tmp_path, "agent:claude")

        session.add_variant("model", author="local")

        assert _cells(session.path)["m1"]["created_by"] == "agent:claude"


class TestConcurrentStructuralEdit:
    def test_a_cell_added_while_a_flush_is_in_flight_survives(self, notebook, monkeypatch):
        """A structural edit landing inside `write_cell` survives it.

        The window is between reading notebook.toml and stamping the author, so the concurrent
        add lands there; adding before the call would leave the snapshot fresh and pass against
        a lost-update bug.
        """
        import builtins

        add_cell_to_notebook(notebook, "c1", None, author="assistant")
        cell_file = notebook / "cells" / "c1.py"
        real_open = builtins.open
        landed = []

        def _open(file, mode="r", *args, **kwargs):
            handle = real_open(file, mode, *args, **kwargs)
            # Another process adds a cell just after the source write (to a temp
            # sibling, then replaced), while this call still holds its pre-write
            # view of notebook.toml.
            path = pathlib.Path(str(file))
            if (
                not landed
                and ("w" in mode or "x" in mode)
                and path.parent == cell_file.parent
                and cell_file.name in path.name
            ):
                landed.append(True)
                add_cell_to_notebook(notebook, "c2", "c1", author="local")
            return handle

        monkeypatch.setattr(builtins, "open", _open)
        write_cell(notebook, "c1", "x = 1", author="local")
        monkeypatch.undo()

        assert landed, "the concurrent add never fired; the window was not opened"
        cells = _cells(notebook)
        assert set(cells) == {"c1", "c2"}
        assert cells["c1"]["updated_by"] == "local"


class TestAnAuthorChangeStaysInTheCellsEntry:
    def test_notebook_toml_is_untouched(self, notebook):
        """The browser and an agent taking turns on a cell change no file the notebook
        shares, so two branches doing it merge."""
        add_cell_to_notebook(notebook, "c1", None, author="local")
        before = (notebook / "notebook.toml").read_bytes()

        write_cell(notebook, "c1", "x = 1", author="agent:claude")

        assert _cells(notebook)["c1"]["updated_by"] == "agent:claude"
        assert (notebook / "notebook.toml").read_bytes() == before


class TestTheEditFrameCarriesIt:
    def test_dag_update_names_the_author(self):
        """The browser hears about an edit only through `dag_update`, and the payload model drops
        keys it does not declare; without the fields the header keeps the previous author.
        """
        from strata.notebook.ws_payloads import dag_update_payload

        wire = dag_update_payload(
            {
                "cells": [
                    {
                        "id": "c1",
                        "is_leaf": True,
                        "created_by": "agent:claude",
                        "updated_by": "local",
                    }
                ]
            }
        )

        assert wire["cells"][0]["created_by"] == "agent:claude"
        assert wire["cells"][0]["updated_by"] == "local"
