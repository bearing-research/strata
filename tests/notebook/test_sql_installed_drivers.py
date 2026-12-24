"""A driver in a package of its own, installed as ``docs/reference/sql-drivers.md`` says."""

from __future__ import annotations

import logging
import re
import sys
from pathlib import Path

import pytest

from strata.notebook.parser import parse_notebook
from strata.notebook.session import NotebookSession
from strata.notebook.sql import get_adapter, known_drivers
from strata.notebook.sql.cell_executor import execute_sql_cell
from strata.notebook.sql.drivers import builtin_driver_names
from strata.notebook.sql.registry import _restore_defaults_for_tests
from strata.notebook.writer import add_cell_to_notebook, create_notebook, write_cell

pytest.importorskip("duckdb")

GUIDE = Path(__file__).parents[2] / "docs" / "reference" / "sql-drivers.md"


def _guide_file(title: str) -> str:
    """The code block of the guide under *title*."""
    found = re.search(
        rf'^```\w+ title="{re.escape(title)}"\n(.*?)^```', GUIDE.read_text("utf-8"), re.M | re.S
    )
    assert found, f"no {title} in {GUIDE}"
    return found.group(1)


@pytest.fixture
def install(tmp_path, monkeypatch):
    """Installs a one-module package whose entry point is a driver, then registers drivers."""
    site = tmp_path / "site"
    site.mkdir()
    monkeypatch.syspath_prepend(str(site))
    modules = []

    def run(module: str, source: str, target: str) -> None:
        modules.append(module)
        (site / f"{module}.py").write_text(source, "utf-8")
        info = site / f"{module}-0.1.0.dist-info"
        info.mkdir()
        (info / "METADATA").write_text(f"Metadata-Version: 2.1\nName: {module}\nVersion: 0.1.0\n")
        (info / "entry_points.txt").write_text(f"[strata.sql_drivers]\ndriver = {target}\n")
        _restore_defaults_for_tests()

    yield run
    monkeypatch.undo()
    for module in modules:
        sys.modules.pop(module, None)
    _restore_defaults_for_tests()


@pytest.mark.asyncio
async def test_the_guides_driver_runs_a_cell_and_sees_a_change(install, tmp_path):
    target = re.search(r'^csvdir = "(.*)"$', _guide_file("pyproject.toml"), re.M).group(1)
    install("strata_csvdir", _guide_file("strata_csvdir.py"), target)
    data = tmp_path / "data"
    data.mkdir()
    (data / "orders.csv").write_text("id,amount\n1,10\n")
    nb_dir = create_notebook(tmp_path, "nb")
    add_cell_to_notebook(nb_dir, "c1", language="sql")
    source = "-- @sql connection=sales\nSELECT sum(amount) AS total FROM orders\n"
    write_cell(nb_dir, "c1", source)
    toml = nb_dir / "notebook.toml"
    toml.write_text(
        f'{toml.read_text()}\n[connections.sales]\ndriver = "csvdir"\npath = "{data.as_posix()}"\n'
    )
    session = NotebookSession(parse_notebook(nb_dir), nb_dir)

    first = await execute_sql_cell(session, "c1", source)
    unchanged = await execute_sql_cell(session, "c1", source)
    (data / "orders.csv").write_text("id,amount\n1,10\n2,20\n")
    changed = await execute_sql_cell(session, "c1", source)

    assert first["success"], first["error"]
    assert unchanged["cache_hit"]
    assert not changed["cache_hit"]
    assert changed["display_output"]["preview"].endswith("| 30 |")


def test_the_guides_own_test_passes(install, tmp_path):
    install("strata_csvdir", _guide_file("strata_csvdir.py"), "strata_csvdir:CsvDirAdapter")
    scope: dict = {}
    exec(_guide_file("test_strata_csvdir.py"), scope)
    folder = tmp_path / "orders"
    folder.mkdir()

    scope["test_a_new_row_is_seen"](folder)


@pytest.mark.parametrize(
    ("source", "logged"),
    [
        ("raise ImportError('no client library')", "no client library"),
        ("class Driver:\n    name = 'sqlite'", "the name is taken"),
    ],
    ids=["fails-to-load", "takes-a-built-in-name"],
)
def test_a_bad_driver_is_left_out_and_logged(install, caplog, source, logged):
    with caplog.at_level(logging.ERROR, logger="strata.notebook.sql.drivers"):
        install("strata_bad", source, "strata_bad:Driver")

    assert known_drivers() == sorted(builtin_driver_names())
    assert type(get_adapter("sqlite")).__name__ == "SqliteAdapter"
    assert logged in caplog.text
