"""Each cell's settings in its own file: two people adding a cell touch nothing in common."""

from __future__ import annotations

import random
import shutil
import tomllib
from pathlib import Path

import pytest

from strata.notebook import order_keys
from strata.notebook.parser import parse_notebook
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell


def _files(root: Path) -> dict[str, bytes]:
    return {
        str(p.relative_to(root)): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file() and ".strata" not in p.parts and ".venv" not in p.parts
    }


def _changed(before: dict[str, bytes], after: dict[str, bytes]) -> set[str]:
    return {name for name in before.keys() | after.keys() if before.get(name) != after.get(name)}


@pytest.mark.parametrize("where", [{}, {"after_cell_id": "a"}, {"before_cell_id": "a"}])
def test_two_branches_that_each_add_a_cell_change_no_file_in_common(tmp_path, where):
    base = create_notebook(tmp_path / "base", "Shared", initialize_environment=False)
    for cell_id, source in (("a", "x = 1\n"), ("b", "y = x + 1\n")):
        add_cell_to_notebook(base, cell_id)
        write_cell(base, cell_id, source)
    alice, bob = tmp_path / "alice", tmp_path / "bob"
    shutil.copytree(base, alice)
    shutil.copytree(base, bob)
    committed = _files(base)

    add_cell_to_notebook(alice, "alice1", **where)
    add_cell_to_notebook(bob, "bob1", **where)

    ours, theirs = _changed(committed, _files(alice)), _changed(committed, _files(bob))
    assert ours and theirs and not ours & theirs
    assert "notebook.toml" not in ours | theirs

    # The merge: each side's new files, as git would bring them in.
    for name in theirs:
        (alice / name).write_bytes((bob / name).read_bytes())
    ids = [cell.id for cell in parse_notebook(alice).cells]
    assert sorted(ids) == ["a", "alice1", "b", "bob1"]
    # Not tied: a cell placed between the two later moves neither.
    keys = [tomllib.loads((alice / "cells" / f"{i}.toml").read_text())["order"] for i in ids]
    assert len(set(keys)) == 4
    if where.get("after_cell_id") == "a":
        assert ids[0] == "a" and ids[-1] == "b"
    elif where.get("before_cell_id") == "a":
        assert ids[-2:] == ["a", "b"]
    else:
        assert ids[:2] == ["a", "b"]


_LEGACY = """\
notebook_id = "nb-1"
name = "Legacy"
created_at = 2026-04-04 00:00:00+00:00
updated_at = 2026-04-05 00:00:00+00:00

# What the mount is for, which a migration must keep.
[[mounts]]
name = "raw"
uri = "file:///data"
mode = "ro"

[[cells]]
id = "load"
file = "load.py"
language = "python"
order = 2.0
updated_by = "alice"

[[cells]]
id = "query"
file = "query.sql"
language = "sql"
order = 1.0

[[cells]]
id = "tied"
file = "tied.py"
language = "python"
order = 2.0
env = { OPENAI_API_KEY = "" }

# What the worker is, which a migration must keep too.
[[workers]]
name = "gpu"
backend = "executor"
"""


def _legacy(directory: Path) -> Path:
    (directory / "cells").mkdir(parents=True)
    (directory / "notebook.toml").write_text(_LEGACY)
    for name in ("load.py", "query.sql", "tied.py"):
        (directory / "cells" / name).write_text("")
    return directory


def test_a_listed_notebook_moves_each_cell_to_its_own_file_on_open(tmp_path):
    nb = _legacy(tmp_path / "nb")

    state = parse_notebook(nb)

    # As the list ordered them, a tie in file order.
    assert [c.id for c in state.cells] == ["query", "load", "tied"]
    text = (nb / "notebook.toml").read_text()
    assert "# What the mount is for, which a migration must keep." in text
    data = tomllib.loads(text)
    assert "cells" not in data and "updated_at" not in data
    assert data["mounts"] == [{"name": "raw", "uri": "file:///data", "mode": "ro"}]
    assert "# What the worker is, which a migration must keep too." in text
    # As written: a blanked secret still names what the cell needs.
    tied = tomllib.loads((nb / "cells" / "tied.toml").read_text())
    assert tied["env"] == {"OPENAI_API_KEY": ""}
    load = tomllib.loads((nb / "cells" / "load.toml").read_text())
    assert load == {"file": "load.py", "language": "python", "order": "a1", "updated_by": "alice"}


def test_two_people_migrating_one_commit_write_the_same_files(tmp_path):
    first, second = _legacy(tmp_path / "first"), _legacy(tmp_path / "second")

    parse_notebook(first)
    parse_notebook(second)
    migrated = _files(first)
    parse_notebook(first)  # and opening it again changes nothing

    assert migrated == _files(second) == _files(first)


def test_a_bad_entry_refuses_the_migration_before_anything_is_written(tmp_path):
    nb = _legacy(tmp_path / "nb")
    # The last in order: the ones before it are not written either.
    (nb / "notebook.toml").write_text(
        _LEGACY.replace('file = "tied.py"\nlanguage = "python"\n', 'file = "tied.py"\n')
    )
    before = _files(nb)

    with pytest.raises(ValueError, match="cell 'tied' has no `language`"):
        parse_notebook(nb)

    assert _files(nb) == before


def test_a_cell_that_has_its_own_file_keeps_it(tmp_path):
    """A merge of a migrated branch and one that still lists the cell."""
    nb = _legacy(tmp_path / "nb")
    (nb / "cells" / "load.toml").write_text('file = "load.py"\nlanguage = "python"\norder = "Zz"\n')

    assert [c.id for c in parse_notebook(nb).cells][0] == "load"


def test_a_listed_notebook_reads_as_migrated_with_nothing_written(tmp_path):
    """``strata validate`` makes static checks: a read-only checkout must not fail it."""
    nb = _legacy(tmp_path / "nb")
    (nb / "cells" / "load.toml").write_text('file = "load.py"\nlanguage = "python"\norder = "Zz"\n')
    before = _files(nb)

    state = parse_notebook(nb, migrate=False)

    assert _files(nb) == before
    assert [c.id for c in state.cells] == ["load", "query", "tied"]
    assert [c.id for c in state.cells] == [c.id for c in parse_notebook(nb).cells]


def test_a_listed_notebook_still_names_its_cells_for_a_sweep(tmp_path):
    """A checkout of an older commit, before a reload migrates it: no cell is gone."""
    from strata.notebook.parser import cell_ids_on_disk
    from strata.notebook.session import _cell_ids_on_disk

    nb = _legacy(tmp_path / "nb")
    (nb / "cells" / "extra.toml").write_text('file = "e.py"\nlanguage = "python"\norder = "a0"\n')

    assert sorted(cell_ids_on_disk(nb)) == ["extra", "load", "query", "tied"]
    # What a server's prune keeps: it runs before a reused session reloads.
    assert _cell_ids_on_disk(nb) == cell_ids_on_disk(nb)


def test_an_entry_with_a_numeric_order_opens_in_that_order(tmp_path):
    """As the ``[[cells]]`` list taught: placed again at the next move, not refused."""
    nb = create_notebook(tmp_path, "Numbers", initialize_environment=False)
    for cell, order in (("a", 10), ("b", 2), ("c", 0.5)):
        (nb / "cells" / f"{cell}.toml").write_text(
            f'file = "{cell}.py"\nlanguage = "python"\norder = {order}\n'
        )

    assert [c.id for c in parse_notebook(nb).cells] == ["c", "b", "a"]


def test_a_dot_file_in_cells_is_no_entry(tmp_path):
    """macOS writes ``._<name>`` beside a file copied to a filesystem without xattrs."""
    nb = create_notebook(tmp_path, "Dots", initialize_environment=False)
    add_cell_to_notebook(nb, "a", None)
    (nb / "cells" / "._a.toml").write_bytes(b"\x00\x05\x16\x07\xff")

    assert [c.id for c in parse_notebook(nb).cells] == ["a"]


def test_an_entry_that_is_not_utf8_is_named(tmp_path):
    nb = create_notebook(tmp_path, "Bytes", initialize_environment=False)
    (nb / "cells" / "a.toml").write_bytes(b'file = "a.py"\xff\n')

    with pytest.raises(ValueError, match=r"cells/a\.toml"):
        parse_notebook(nb)


def test_an_edit_in_place_moves_updated_at(tmp_path):
    """Editors that save in place change the file's time, not the folder's."""
    import os

    from strata.notebook.layout import notebook_updated_at

    nb = create_notebook(tmp_path, "Times", initialize_environment=False)
    add_cell_to_notebook(nb, "a", None)
    for path in [nb / "notebook.toml", nb / "cells", *(nb / "cells").iterdir()]:
        os.utime(path, (1_000_000, 1_000_000))
    os.utime(nb / "cells" / "a.py", (2_000_000, 2_000_000))

    assert notebook_updated_at(nb).timestamp() == 2_000_000


def test_keys_placed_anywhere_stay_in_order_and_distinct():
    rng = random.Random(7)
    for _ in range(100):
        keys = order_keys.sequential(rng.randint(0, 4))
        for _ in range(40):
            wanted: list[str | None] = list(keys)
            if keys and rng.random() < 0.4:
                moved = wanted.pop(rng.randrange(len(wanted)))
            else:
                moved = None
            wanted.insert(rng.randint(0, len(wanted)), moved)
            placed = order_keys.reassign(wanted)
            keys = [placed.get(i, key) for i, key in enumerate(wanted)]  # type: ignore[misc]
            assert keys == sorted(keys) and len(set(keys)) == len(keys)
            assert all(order_keys.is_valid(key) for key in keys)


def test_a_move_keeps_every_key_it_can():
    keys = order_keys.sequential(5)
    wanted = [keys[0], keys[2], keys[3], keys[4], keys[1]]

    assert list(order_keys.reassign(wanted)) == [4]


def test_ties_and_hand_edited_keys_are_placed_again():
    wanted = ["a0", "a0", "!", None, "a1"]
    placed = order_keys.reassign(wanted)

    # One of the tied pair keeps its key; the invalid one and the new one get one.
    assert len(placed) == 3 and {2, 3} <= set(placed)
    keys = [placed.get(i, key) for i, key in enumerate(wanted)]
    assert keys == sorted(keys) and len(set(keys)) == 5  # type: ignore[arg-type]


@pytest.mark.parametrize("end", ["first", "last"])
def test_keys_stay_short_when_cells_pile_up_at_one_end(end):
    keys: list[str] = []
    for _ in range(500):
        if end == "last":
            keys.append(order_keys.placed_between(keys[-1] if keys else None, None))
        else:
            keys.insert(0, order_keys.placed_between(None, keys[0] if keys else None))

    assert keys == sorted(keys)
    assert max(map(len, keys)) <= 12


@pytest.mark.parametrize(("below", "above"), [("a0", "a1"), ("a0", None), (None, "a0")])
def test_cells_placed_at_one_spot_on_many_branches_get_distinct_keys(below, above):
    keys = {order_keys.placed_between(below, above) for _ in range(2000)}

    assert len(keys) == 2000
