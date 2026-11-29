"""Tests for ``strata.notebook.jupyter_import``.

Covers cell conversion and ``;``-suppression, magic and ``!shell`` translation,
dependency capture, and the import report.
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from strata.notebook.jupyter_import import (
    _SUPPRESSED_COMMENT,
    format_import_report,
    import_notebook,
)
from strata.notebook.parser import parse_notebook


def _make_ipynb(
    tmp_path: Path,
    cells: list[dict],
    name: str = "input.ipynb",
) -> Path:
    """Write a minimal nbformat-4 notebook with the supplied cells."""
    nb = {
        "cells": cells,
        "metadata": {
            "kernelspec": {"name": "python3", "display_name": "Python 3"},
            "language_info": {"name": "python"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }
    path = tmp_path / name
    path.write_text(json.dumps(nb), encoding="utf-8")
    return path


def _code_cell(source: str | list[str]) -> dict:
    return {
        "cell_type": "code",
        "source": source,
        "outputs": [],
        "execution_count": None,
        "metadata": {},
    }


def _md_cell(source: str | list[str]) -> dict:
    return {"cell_type": "markdown", "source": source, "metadata": {}}


def test_import_creates_notebook_dir_with_pyproject_and_toml(tmp_path: Path) -> None:
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")])

    result = import_notebook(ipynb)

    assert result.notebook_dir.is_dir()
    assert (result.notebook_dir / "notebook.toml").is_file()
    assert (result.notebook_dir / "pyproject.toml").is_file()
    assert (result.notebook_dir / "cells").is_dir()


def test_import_converts_markdown_and_code_cells_in_source_order(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [
            _md_cell("# Intro\n\nFirst cell.\n"),
            _code_cell("import numpy as np\n"),
            _md_cell("## Next step\n"),
            _code_cell("x = np.arange(5)\n"),
        ],
    )

    result = import_notebook(ipynb)

    assert result.markdown_cells == 2
    assert result.code_cells == 2
    assert result.skipped_cells == []

    nb = parse_notebook(result.notebook_dir)
    assert len(nb.cells) == 4
    languages = [c.language for c in nb.cells]
    assert languages == ["markdown", "python", "markdown", "python"]
    # Source survives intact through the round-trip.
    assert "# Intro" in nb.cells[0].source
    assert "import numpy as np" in nb.cells[1].source
    assert "## Next step" in nb.cells[2].source
    assert "x = np.arange(5)" in nb.cells[3].source


def test_import_preserves_trailing_semicolon_display_suppression(tmp_path: Path) -> None:
    """``df;`` suppresses Jupyter's auto-display, but Strata's harness displays any final bare
    expression, so the converter must make the last statement something other than an
    ``ast.Expr``.
    """
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("import pandas as pd\ndf = pd.DataFrame()\ndf;")],
    )

    result = import_notebook(ipynb)

    assert result.suppressed_outputs == 1
    nb = parse_notebook(result.notebook_dir)
    source = nb.cells[0].source
    # Trailing ; gone, replaced with an explicit pass so harness skips display.
    assert source.rstrip().endswith("pass")
    assert "df;" not in source
    assert _SUPPRESSED_COMMENT in source


def test_import_detects_suppression_followed_by_inline_comment(tmp_path: Path) -> None:
    """``df;  # don't print`` is still suppression; the comment is commentary."""
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("import pandas as pd\ndf = pd.DataFrame()\ndf;  # quiet\n")],
    )

    result = import_notebook(ipynb)
    assert result.suppressed_outputs == 1
    nb = parse_notebook(result.notebook_dir)
    assert nb.cells[0].source.rstrip().endswith("pass")


def test_import_passes_through_non_suppressed_last_expression(tmp_path: Path) -> None:
    """The harness handles auto-display natively; we should not wrap
    bare last expressions in ``display(...)``."""
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\nx + 1\n")])

    result = import_notebook(ipynb)
    assert result.suppressed_outputs == 0
    nb = parse_notebook(result.notebook_dir)
    assert "display(" not in nb.cells[0].source
    assert nb.cells[0].source.rstrip().endswith("x + 1")


@pytest.mark.parametrize(
    "source",
    ["df = 1\ndf\n# shown;\n", "df = 1\ndf  # shown;\n", 'df = 1\ndf\ns = """a;"""\n'],
    ids=["comment line", "inline comment", "string"],
)
def test_import_ignores_a_semicolon_that_does_not_end_the_last_statement(
    tmp_path: Path, source: str
) -> None:
    """IPython only suppresses on a ``;`` token ending the cell, not one inside a comment."""
    ipynb = _make_ipynb(tmp_path, [_code_cell(source)])

    result = import_notebook(ipynb)

    assert result.suppressed_outputs == 0
    assert parse_notebook(result.notebook_dir).cells[0].source == source


def _write_r_ipynb(tmp_path: Path, cells: list[dict]) -> Path:
    nb = {
        "cells": cells,
        "metadata": {
            "kernelspec": {"name": "ir", "display_name": "R", "language": "R"},
            "language_info": {"name": "R"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }
    path = tmp_path / "analysis.ipynb"
    path.write_text(json.dumps(nb), encoding="utf-8")
    return path


def test_import_r_kernel_notebook_as_r_cells(tmp_path: Path) -> None:
    """IRkernel code is R: no IPython magic or shell translation, no Python deps."""
    r_source = "library(dplyr)\ndf <- data.frame(a = c(1, NA))\n!is.na(df$a);\n"
    ipynb = _write_r_ipynb(tmp_path, [_md_cell("# Notes\n"), _code_cell(r_source)])

    result = import_notebook(ipynb)

    nb = parse_notebook(result.notebook_dir)
    assert [c.language for c in nb.cells] == ["markdown", "r"]
    assert nb.cells[1].source == r_source
    assert result.code_cells == 1
    assert result.dropped_shells == []
    assert result.suppressed_outputs == 0
    assert result.captured_deps == []
    assert any("R kernel" in w for w in result.warnings)


def test_import_strips_envelope_whitespace_around_source(tmp_path: Path) -> None:
    """Hand-edited .ipynb files can store source with a leading space, which the module-level
    parser rejects, so the converter strips envelope whitespace.
    """
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell(" Image(filename='./img.png', width=600) ")],
    )
    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert not src.startswith(" ")
    import ast as _ast

    _ast.parse(src)


def test_import_handles_source_as_list_of_lines(tmp_path: Path) -> None:
    """nbformat canonical shape is a list of lines (each ending with \\n
    except possibly the last). Hand-edited notebooks sometimes use a
    plain string. Both have to work."""
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell(["import numpy as np\n", "x = np.zeros(3)\n", "x"])],
    )

    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "import numpy as np" in src
    assert "x = np.zeros(3)" in src
    assert src.rstrip().endswith("x")


def test_import_skips_raw_cells_and_records_them(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("x = 1\n"),
            {"cell_type": "raw", "source": "raw latex here", "metadata": {}},
            _code_cell("y = 2\n"),
        ],
    )

    result = import_notebook(ipynb)
    assert result.code_cells == 2
    assert result.skipped_cells == ["raw"]
    nb = parse_notebook(result.notebook_dir)
    # The raw cell is dropped; the two code cells survive in order.
    assert len(nb.cells) == 2


def test_import_returns_error_for_missing_file(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        import_notebook(tmp_path / "does-not-exist.ipynb")


def test_import_rejects_non_dict_top_level_json(tmp_path: Path) -> None:
    """A top-level JSON list, scalar or null raises ValueError (a clean 400), not AttributeError."""
    for bad in ("[]", '"a string"', "null", "42"):
        bad_path = tmp_path / f"bad-{hash(bad)}.ipynb"
        bad_path.write_text(bad, encoding="utf-8")
        with pytest.raises(ValueError, match="expected JSON object"):
            import_notebook(bad_path)


def test_import_rejects_non_dict_cell_entries(tmp_path: Path) -> None:
    """A non-dict cell entry raises ValueError before any directory exists, so no orphan
    notebook dir is left on disk.
    """
    bad = tmp_path / "bad_cells.ipynb"
    bad.write_text(
        '{"cells":[1, {"cell_type":"code","source":"x=1"}], "metadata":{}, '
        '"nbformat":4, "nbformat_minor":5}',
        encoding="utf-8",
    )
    out_dir = tmp_path / "out"
    with pytest.raises(ValueError, match=r"cells\[0\] must be a JSON object"):
        import_notebook(bad, out_dir=out_dir)
    # No partial notebook dir: validation runs before create_notebook.
    assert not out_dir.exists()


def test_import_rejects_non_list_cells_field(tmp_path: Path) -> None:
    """``cells`` present but not a list (a dict, a scalar, a string)
    is also caught early with a clean ValueError."""
    for bad_cells in ('"not a list"', '{"k": "v"}', "42"):
        bad = tmp_path / f"bad_cells_{hash(bad_cells)}.ipynb"
        bad.write_text(
            f'{{"cells":{bad_cells}, "metadata":{{}}, "nbformat":4, "nbformat_minor":5}}',
            encoding="utf-8",
        )
        with pytest.raises(ValueError, match="'cells' must be a list"):
            import_notebook(bad)


def test_import_writes_to_explicit_out_dir_when_provided(tmp_path: Path) -> None:
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")], name="source.ipynb")
    target = tmp_path / "my-imports" / "custom-name"

    result = import_notebook(ipynb, out_dir=target)
    assert result.notebook_dir.name == "custom-name"
    assert (result.notebook_dir / "notebook.toml").is_file()


def test_an_explicit_out_dir_is_used_as_typed(tmp_path: Path) -> None:
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")], name="source.ipynb")

    result = import_notebook(ipynb, out_dir=tmp_path / "x" / "03.09-Pivot Tables")

    assert result.notebook_dir == tmp_path / "x" / "03.09-Pivot Tables"
    assert (result.notebook_dir / "notebook.toml").is_file()


def test_import_default_out_dir_uses_ipynb_stem(tmp_path: Path) -> None:
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")], name="my_analysis.ipynb")

    result = import_notebook(ipynb)
    # create_notebook slugifies (lower + spaces→underscores) so the
    # already-snake_case stem comes through unchanged.
    assert result.notebook_dir.name == "my_analysis"
    assert result.notebook_dir.parent == tmp_path


def test_strata_import_cli_writes_notebook_dir(tmp_path: Path) -> None:
    """End-to-end smoke through the ``strata import`` CLI subcommand."""
    ipynb = _make_ipynb(
        tmp_path,
        [_md_cell("# Title\n"), _code_cell("x = 1\nprint(x)\n")],
        name="cli_test.ipynb",
    )

    result = subprocess.run(
        [sys.executable, "-m", "strata.cli", "import", str(ipynb)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "Imported" in result.stdout
    assert "1 code, 1 markdown" in result.stdout

    nb_dir = tmp_path / "cli_test"
    assert (nb_dir / "notebook.toml").is_file()
    nb = parse_notebook(nb_dir)
    assert len(nb.cells) == 2


def test_strata_import_cli_rejects_missing_file(tmp_path: Path) -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "strata.cli",
            "import",
            str(tmp_path / "missing.ipynb"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 2


# Magic translation


def test_drops_matplotlib_inline_magic(tmp_path: Path) -> None:
    """%matplotlib inline is decorative in Strata; figures are captured by the display protocol."""
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("%matplotlib inline\nimport matplotlib.pyplot as plt\n")],
    )
    result = import_notebook(ipynb)
    assert "%matplotlib" in " ".join(result.translated_magics)
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "%matplotlib" not in src
    assert "import matplotlib.pyplot as plt" in src


def test_drops_load_ext_and_autoreload(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("%load_ext autoreload\n%autoreload 2\nx = 1\n")],
    )
    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "%load_ext" not in src
    assert "%autoreload" not in src
    assert "x = 1" in src
    assert len(result.translated_magics) >= 2


def test_translates_env_magic_to_cell_annotation(tmp_path: Path) -> None:
    ipynb = _make_ipynb(tmp_path, [_code_cell("%env DEBUG=1\nx = 1\n")])
    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "# @env DEBUG=1" in src
    assert "%env" not in src


def test_strips_line_timeit_keeps_body(tmp_path: Path) -> None:
    ipynb = _make_ipynb(tmp_path, [_code_cell("%timeit sum(range(100))\n")])
    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "sum(range(100))" in src
    assert "%timeit" not in src


def test_cell_magic_bash_is_dropped_with_body_preserved(tmp_path: Path) -> None:
    """%%bash matches the !cmd policy: never auto-run shell from an import.
    The body survives as comments so re-enabling is a deliberate edit."""
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("%%bash\necho hello\nls -la\n")],
    )
    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    # No live shell in the imported cell.
    assert "subprocess" not in src
    assert "shell=True" not in src
    # Body preserved, commented out.
    assert "# echo hello" in src
    assert "# ls -la" in src
    assert "%%bash" in result.dropped_shells


def test_translates_cell_magic_writefile(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("%%writefile output.txt\nline 1\nline 2\n")],
    )
    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "write_text" in src
    assert "output.txt" in src
    assert "line 1" in src


def test_cell_magic_timeit_recurses_on_body(tmp_path: Path) -> None:
    """%%timeit\\n<body> → just <body>. The body itself goes through
    the regular line-magic pass so a `%env` inside it would also
    translate."""
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("%%timeit -n 1\nx = sum(range(100))\nx\n")],
    )
    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "%%timeit" not in src
    assert "x = sum(range(100))" in src
    # bare `x` still pass-throughs (not display-wrapped)
    assert src.rstrip().endswith("x")


def test_drops_javascript_and_html_cell_magics(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("%%javascript\nalert('hi')\n"),
            _code_cell("%%html\n<b>bold</b>\n"),
        ],
    )
    result = import_notebook(ipynb)
    assert len(result.dropped_magics) == 2
    # Each entry names the actual magic, so the import report can say which one
    # was where.
    assert "%%javascript" in result.dropped_magics
    assert "%%html" in result.dropped_magics
    nb = parse_notebook(result.notebook_dir)
    assert "alert" not in nb.cells[0].source
    assert "<b>bold</b>" not in nb.cells[1].source


def test_inspection_magics_dropped(tmp_path: Path) -> None:
    """``%who``, ``%whos``, ``%lsmagic``, ``%history``, ``%alias`` and ``%magic`` have no Strata
    equivalent and drop with marker comments, so the rest of the cell still parses.
    """
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("%who\n%whos\n%lsmagic\nx = 1\n"),
            _code_cell("%history -n 1-5\n%alias my_ls ls\ny = 2\n"),
        ],
    )
    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    for cell in nb.cells:
        for line in cell.source.splitlines():
            assert not line.lstrip().startswith("%"), (cell.source, line)
    # Translated_magics carries the per-magic record (every entry above
    # is in _LINE_MAGIC_TABLE → _lm_drop, which counts as translated).
    assert any("who" in m for m in result.translated_magics)
    assert any("history" in m for m in result.translated_magics)


def test_set_env_alias_translated_like_env(tmp_path: Path) -> None:
    """``%set_env`` is the IPython alias for ``%env``. Both should
    translate to a ``# @env`` annotation."""
    ipynb = _make_ipynb(tmp_path, [_code_cell("%set_env DEBUG=1\nx = 1\n")])
    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    assert "# @env DEBUG=1" in nb.cells[0].source


def test_conda_install_captures_packages_like_pip(tmp_path: Path) -> None:
    """``%conda install pkg`` is treated the same as ``%pip install pkg``,
    since the user's intent is "I need this package available"."""
    ipynb = _make_ipynb(tmp_path, [_code_cell("%conda install matplotlib pandas\n")])
    result = import_notebook(ipynb)
    deps = set(result.captured_deps)
    assert "matplotlib" in deps
    assert "pandas" in deps


def test_more_cell_magics_routed_correctly(tmp_path: Path) -> None:
    """Extended cell-magic coverage: ``%%R``, ``%%cython``, ``%%js``
    drop; ``%%file`` (alias for %%writefile) translates."""
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("%%R\nlibrary(ggplot2)\n"),
            _code_cell("%%cython\ndef fast_fn(int x): return x * 2\n"),
            _code_cell("%%js\nconsole.log('hi')\n"),
            _code_cell("%%file out.txt\nhello world\n"),
            _code_cell("%%sql\nSELECT * FROM users\n"),
        ],
    )
    result = import_notebook(ipynb)
    assert any("%%R" in m for m in result.dropped_magics)
    assert any("%%cython" in m for m in result.dropped_magics)
    assert any("%%js" in m for m in result.dropped_magics)
    assert any("%%sql" in m for m in result.dropped_magics)
    nb = parse_notebook(result.notebook_dir)
    # %%file → write_text path (same handler as %%writefile)
    file_cell = nb.cells[3]
    assert "write_text" in file_cell.source
    assert "out.txt" in file_cell.source


def test_unsupported_line_magic_dropped_with_comment(tmp_path: Path) -> None:
    """``%pastebin`` is not in the translation table, so it drops with a marker comment and the
    cell still parses.
    """
    ipynb = _make_ipynb(tmp_path, [_code_cell("%pastebin foo\nx = 1\n")])
    result = import_notebook(ipynb)
    assert "%pastebin" in " ".join(result.dropped_magics)
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "# strata: unsupported magic '%pastebin' dropped" in src
    assert "%pastebin" not in src.replace("'%pastebin'", "")
    assert "x = 1" in src


# Shell commands + pip-install dep capture


def test_pip_install_magic_captures_packages(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("%pip install requests pandas==2.0\nimport requests\n")],
    )
    result = import_notebook(ipynb)
    assert "requests" in result.captured_deps
    assert "pandas==2.0" in result.captured_deps
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "%pip install" not in src
    assert "import requests" in src


def test_pip_install_shell_form_captures_packages(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("!pip install httpx\nimport httpx\n")],
    )
    result = import_notebook(ipynb)
    assert "httpx" in result.captured_deps
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "!pip install" not in src
    assert "import httpx" in src


def test_pip_install_does_not_capture_subcommand_word(tmp_path: Path) -> None:
    """``%pip install httpx`` captures ``httpx``, not the subcommand word ``install``."""
    ipynb = _make_ipynb(tmp_path, [_code_cell("%pip install httpx\n")])
    result = import_notebook(ipynb)
    assert result.captured_deps == ["httpx"]
    assert "install" not in result.captured_deps


def test_pip_list_and_uninstall_are_dropped(tmp_path: Path) -> None:
    """Only ``%pip install`` captures deps; other subcommands surface
    as dropped magics rather than getting their args treated as packages."""
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("%pip list\n%pip uninstall pandas -y\n")],
    )
    result = import_notebook(ipynb)
    assert result.captured_deps == []
    assert any("list" in m for m in result.dropped_magics)
    assert any("uninstall" in m for m in result.dropped_magics)


def test_pip_install_strips_flags(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("!pip install -U --quiet requests scikit-learn>=1.0\n")],
    )
    result = import_notebook(ipynb)
    assert result.captured_deps == ["requests", "scikit-learn>=1.0"]


def test_pip_install_skips_flag_value_pairs(tmp_path: Path) -> None:
    """``-r req.txt`` consumes its following arg, so the next token
    is NOT a package name."""
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("!pip install -r requirements-extra.txt requests\n")],
    )
    result = import_notebook(ipynb)
    # ``requirements-extra.txt`` got consumed by -r, ``requests`` stays
    assert result.captured_deps == ["requests"]


def test_other_shell_commands_dropped_with_comment(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("!ls /data\n!apt-get install foo\nimport sys\n")],
    )
    result = import_notebook(ipynb)
    assert len(result.dropped_shells) == 2
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "# strata: shell command dropped: !ls" in src
    assert "import sys" in src


# Sibling-file dep capture


def test_captures_deps_from_sibling_requirements_txt(tmp_path: Path) -> None:
    (tmp_path / "requirements.txt").write_text(
        "# pinned for repro\nrequests==2.31.0\npandas\n-e ./local\n",
        encoding="utf-8",
    )
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")])

    result = import_notebook(ipynb)
    assert "requests==2.31.0" in result.captured_deps
    assert "pandas" in result.captured_deps
    # -e ./local is editable install, skipped
    assert "-e ./local" not in result.captured_deps

    # Deps land in the new notebook's pyproject.toml so first `uv sync`
    # picks them up. We don't run `uv add` ourselves.
    pyproject = (result.notebook_dir / "pyproject.toml").read_text()
    assert "requests==2.31.0" in pyproject
    assert "pandas" in pyproject


def test_captures_deps_from_sibling_pyproject_toml(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text(
        '[project]\nname = "x"\nversion = "0"\n'
        'dependencies = ["scikit-learn", "matplotlib>=3.8"]\n',
        encoding="utf-8",
    )
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")])

    result = import_notebook(ipynb)
    assert "scikit-learn" in result.captured_deps
    assert "matplotlib>=3.8" in result.captured_deps


def test_deduplicates_deps_across_sources(tmp_path: Path) -> None:
    (tmp_path / "requirements.txt").write_text("requests\n", encoding="utf-8")
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("!pip install requests pandas\n")],
    )
    result = import_notebook(ipynb)
    assert result.captured_deps.count("requests") == 1
    assert "pandas" in result.captured_deps


def test_shell_assignment_form_does_not_produce_invalid_python(tmp_path: Path) -> None:
    """``files = !ls`` passed through would be invalid Python, so the command drops with a stub
    binding; the cell parses and downstream references resolve.
    """
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("files = !ls /data\nfor f in files:\n    print(f)\n"),
        ],
    )
    result = import_notebook(ipynb)

    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    # Raw '!ls' would be a SyntaxError.
    assert "= !" not in src
    import ast as _ast

    _ast.parse(src)
    # files is bound to something downstream code can iterate.
    assert "files = []" in src or "files=[]" in src
    assert any("!ls" in s for s in result.dropped_shells)


def test_shell_assignment_with_pip_install_captures_deps_and_stubs_target(
    tmp_path: Path,
) -> None:
    """``out = !pip install requests`` is rare but legal: capture the package, stub the lhs
    with [].
    """
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("out = !pip install requests\nprint(out)\n")],
    )
    result = import_notebook(ipynb)
    assert "requests" in result.captured_deps
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    import ast as _ast

    _ast.parse(src)
    assert "out = []" in src or "out=[]" in src


def test_run_magic_generates_self_contained_path_import(tmp_path: Path) -> None:
    """%run script.py expands to an exec(Path(...).read_text()) call;
    the generated code has to import Path itself or the cell raises
    NameError at runtime."""
    ipynb = _make_ipynb(tmp_path, [_code_cell("%run setup.py\nx = 1\n")])
    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    # No bare Path: either an import or an alias.
    assert "from pathlib import Path" in src
    assert "exec(" in src
    import ast as _ast

    _ast.parse(src)


def test_pyproject_serialization_handles_specs_with_quotes(tmp_path: Path) -> None:
    """Specs with quotes (``importlib-metadata; python_version < "3.10"``) break manual string
    interpolation; a tomllib / tomli_w round trip escapes them.
    """
    (tmp_path / "requirements.txt").write_text(
        'importlib-metadata; python_version < "3.10"\nrequests\n',
        encoding="utf-8",
    )
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")])

    result = import_notebook(ipynb)
    pyproject_text = (result.notebook_dir / "pyproject.toml").read_text()
    # Resulting TOML must parse: manual interpolation would have produced
    # `"importlib-metadata; python_version < "3.10""` which is invalid.
    parsed = tomllib.loads(pyproject_text)
    deps = parsed["project"]["dependencies"]
    assert any("importlib-metadata" in d for d in deps)
    assert "requests" in deps


def test_pyproject_skips_pip_only_specs(tmp_path: Path) -> None:
    """``-e .`` and bare ``git+https://...`` are not PEP 508 specifiers, so they are filtered
    rather than written as invalid TOML that fails uv sync later.
    """
    (tmp_path / "requirements.txt").write_text(
        "-e .\ngit+https://github.com/psf/requests\nrequests==2.31.0\n",
        encoding="utf-8",
    )
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("!pip install git+https://example.com/pkg ./local-pkg\n")],
    )
    result = import_notebook(ipynb)

    assert "requests==2.31.0" in result.captured_deps
    for bad in (
        "-e .",
        "git+https://github.com/psf/requests",
        "git+https://example.com/pkg",
        "./local-pkg",
    ):
        assert bad not in result.captured_deps

    pyproject_text = (result.notebook_dir / "pyproject.toml").read_text()
    assert "requests==2.31.0" in pyproject_text
    assert "-e ." not in pyproject_text
    assert "git+https" not in pyproject_text

    assert any("pip-only" in w for w in result.warnings)


# Import-name → pip-name auto-capture (source 3 of dep capture)


def test_captures_deps_from_bare_import_statements(tmp_path: Path) -> None:
    """Third-party imports are added to pyproject.toml, so a notebook that only does ``import
    pandas`` does not land with an empty pyproject and crash at run time.
    """
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("import numpy as np\nimport pandas as pd\n"),
            _code_cell("from matplotlib import pyplot as plt\n"),
        ],
    )
    result = import_notebook(ipynb)
    deps = set(result.captured_deps)
    assert "numpy" in deps
    assert "pandas" in deps
    assert "matplotlib" in deps


def test_import_name_to_pip_name_override(tmp_path: Path) -> None:
    """Import names that differ from the PyPI name (``cv2``, ``sklearn``, ``PIL``) map through a
    hand-maintained dict; anything else passes through unchanged.
    """
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("import cv2\nfrom PIL import Image\n"),
            _code_cell("from sklearn.linear_model import LogisticRegression\n"),
            _code_cell("from bs4 import BeautifulSoup\nimport yaml\n"),
        ],
    )
    result = import_notebook(ipynb)
    deps = set(result.captured_deps)
    assert "opencv-python" in deps
    assert "Pillow" in deps
    assert "scikit-learn" in deps
    assert "beautifulsoup4" in deps
    assert "PyYAML" in deps
    assert "cv2" not in deps
    assert "sklearn" not in deps


def test_import_name_pip_overrides_extended(tmp_path: Path) -> None:
    """Pins the whole ``_IMPORT_TO_PIP`` table; a new entry grows this test."""
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("import skimage\nimport attr\n"),
            _code_cell("from Crypto.Cipher import AES\n"),
            _code_cell("import OpenSSL\nimport jwt\n"),
            _code_cell("import MySQLdb\nimport psycopg2\n"),
            _code_cell("import git\nfrom dateutil import parser\n"),
            _code_cell("from dotenv import load_dotenv\n"),
            _code_cell("import Bio\nimport gym\n"),
        ],
    )
    result = import_notebook(ipynb)
    deps = set(result.captured_deps)
    expected = {
        "scikit-image",
        "attrs",
        "pycryptodome",
        "pyOpenSSL",
        "PyJWT",
        "mysqlclient",
        "psycopg2-binary",
        "GitPython",
        "python-dateutil",
        "python-dotenv",
        "biopython",
        "gymnasium",
    }
    missing = expected - deps
    assert not missing, f"missing pip-name mappings: {missing}"
    leaked = {"skimage", "attr", "Crypto", "OpenSSL", "MySQLdb", "Bio", "gym"} & deps
    assert not leaked, f"raw import names leaked into deps: {leaked}"


def test_a_google_cloud_import_names_its_own_distribution(tmp_path: Path) -> None:
    """Each ``google.cloud.<x>`` is the ``google-cloud-<x>`` distribution, not the
    Discovery API client the bare ``google`` namespace maps to."""
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("import google.cloud.bigquery\n"),
            _code_cell("from google.cloud import storage, bigquery_storage\n"),
            _code_cell("from google.cloud.pubsub_v1 import PublisherClient\n"),
            _code_cell("from google.cloud import speech_v1p1beta1\n"),
        ],
    )
    result = import_notebook(ipynb)
    deps = set(result.captured_deps)
    assert {
        "google-cloud-bigquery",
        "google-cloud-storage",
        "google-cloud-bigquery-storage",
        "google-cloud-pubsub",
        "google-cloud-speech",
    } <= deps
    assert "google-api-python-client" not in deps


@pytest.mark.parametrize(
    ("source", "distribution"),
    [
        ("from google.cloud.sql.connector import Connector", "cloud-sql-python-connector"),
        ("import google.cloud.sql.connector", "cloud-sql-python-connector"),
        ("from google.cloud.alloydb.connector import Connector", "google-cloud-alloydb-connector"),
        ("from google.cloud import secretmanager", "google-cloud-secret-manager"),
        ("from google.cloud import resourcemanager_v3", "google-cloud-resource-manager"),
        ("from google.cloud import dataflow_v1beta3", "google-cloud-dataflow-client"),
        ("from google.cloud.devtools import cloudbuild_v1", "google-cloud-build"),
        ("from google.cloud.billing import budgets_v1", "google-cloud-billing-budgets"),
        ("from google.cloud import dialogflowcx_v3", "google-cloud-dialogflow-cx"),
        ("from google.cloud import artifactregistry_v1", "google-cloud-artifact-registry"),
        ("from google.cloud.spanner_dbapi import connect", "google-cloud-spanner"),
        ("from google.cloud import iam_admin_v1", "google-cloud-iam"),
    ],
)
def test_a_google_cloud_import_whose_distribution_is_named_differently(
    tmp_path: Path, source: str, distribution: str
) -> None:
    """The ``google-cloud-<x>`` guess is missing from PyPI, or another project, for these."""
    result = import_notebook(_make_ipynb(tmp_path, [_code_cell(source + "\n")]))
    assert result.captured_deps == [distribution]


def test_stdlib_imports_not_captured(tmp_path: Path) -> None:
    """Standard-library imports are never PyPI deps; ``sys.stdlib_module_names`` covers them."""
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("import os\nimport json\nimport re\nfrom pathlib import Path\n")],
    )
    result = import_notebook(ipynb)
    deps = set(result.captured_deps)
    assert "os" not in deps
    assert "json" not in deps
    assert "re" not in deps
    assert "pathlib" not in deps


def test_local_module_imports_not_captured(tmp_path: Path) -> None:
    """``import my_helpers`` next to ``my_helpers.py`` is not a PyPI dep; capturing it would
    make ``uv sync`` fail with 'package not found'.
    """
    (tmp_path / "my_helpers.py").write_text("def helper(): pass\n", encoding="utf-8")
    (tmp_path / "my_package").mkdir()
    (tmp_path / "my_package" / "__init__.py").write_text("", encoding="utf-8")

    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("import my_helpers\nfrom my_package import x\nimport numpy\n")],
    )
    result = import_notebook(ipynb)
    deps = set(result.captured_deps)
    # numpy is not a sibling file, so it survives.
    assert "numpy" in deps
    assert "my_helpers" not in deps
    assert "my_package" not in deps
    assert "my-helpers" not in deps


def test_explicit_version_pin_shadows_inferred_bare_name(tmp_path: Path) -> None:
    """A pin like ``pandas==2.0.1`` in requirements.txt shadows the bare name inferred from
    ``import pandas``.
    """
    (tmp_path / "requirements.txt").write_text("pandas==2.0.1\n", encoding="utf-8")
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("import pandas as pd\nimport numpy\n")],
    )
    result = import_notebook(ipynb)
    deps = result.captured_deps
    assert "pandas==2.0.1" in deps
    assert "pandas" not in deps  # bare version got deduped out
    # numpy survives; only source 3 supplied it.
    assert "numpy" in deps


def test_pep503_normalization_dedupes_underscore_dash_variants(tmp_path: Path) -> None:
    """PEP 503 treats ``scikit_learn`` and ``scikit-learn`` as one package, so dedup normalizes."""
    (tmp_path / "requirements.txt").write_text("scikit-learn\n", encoding="utf-8")
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("from sklearn.linear_model import LogisticRegression\n")],
    )
    result = import_notebook(ipynb)
    deps = result.captured_deps
    assert deps.count("scikit-learn") == 1
    # The import-mapped name shouldn't have produced a duplicate.
    assert "sklearn" not in deps


def test_relative_imports_not_captured(tmp_path: Path) -> None:
    """``from . import foo`` is a relative import, never a PyPI dep."""
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("from . import helpers\nfrom ..pkg import thing\nimport numpy\n")],
    )
    result = import_notebook(ipynb)
    deps = set(result.captured_deps)
    assert "numpy" in deps
    assert "helpers" not in deps
    assert "pkg" not in deps


# Import report


def test_report_is_written_next_to_notebook_toml(tmp_path: Path) -> None:
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")])
    result = import_notebook(ipynb)

    assert result.report_path is not None
    assert result.report_path == result.notebook_dir / "import_report.md"
    assert result.report_path.is_file()
    assert result.report_text  # also exposed on the result
    on_disk = result.report_path.read_text(encoding="utf-8")
    assert on_disk == result.report_text


def test_report_includes_counts_section(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [
            _md_cell("# Intro\n"),
            _code_cell("x = 1\n"),
            _code_cell("y = x\n"),
        ],
    )
    result = import_notebook(ipynb)
    text = result.report_text
    assert "## Counts" in text
    assert "Markdown cells: 1" in text
    assert "Code cells: 2" in text


def test_report_lists_translated_and_dropped_magics(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("%matplotlib inline\nx = 1\n"),
            _code_cell("%%javascript\nalert('x')\n"),
            _code_cell("%who\ny = 2\n"),
        ],
    )
    result = import_notebook(ipynb)
    text = result.report_text
    assert "## Magics translated" in text
    assert "%matplotlib" in text
    assert "## Magics dropped" in text
    assert "%who" in text


def test_report_lists_dropped_shells(tmp_path: Path) -> None:
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("!ls /data\nfiles = !find . -name '*.py'\nx = 1\n")],
    )
    result = import_notebook(ipynb)
    text = result.report_text
    assert "## Shell commands dropped" in text
    assert "!ls /data" in text
    assert "files = !find" in text or "= !find" in text


def test_report_lists_captured_deps(tmp_path: Path) -> None:
    (tmp_path / "requirements.txt").write_text("requests==2.31.0\n", encoding="utf-8")
    ipynb = _make_ipynb(tmp_path, [_code_cell("!pip install pandas\n")])
    result = import_notebook(ipynb)
    text = result.report_text
    assert "## Dependencies captured" in text
    assert "requests==2.31.0" in text
    assert "pandas" in text


def test_report_lists_warnings(tmp_path: Path) -> None:
    """A `git+https://...` spec passes the leading-`-` filter in the
    requirements parser but gets rejected later by the PEP 508 check,
    so it produces a user-visible warning in the report."""
    (tmp_path / "requirements.txt").write_text(
        "git+https://github.com/psf/requests\nrequests\n",
        encoding="utf-8",
    )
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")])
    result = import_notebook(ipynb)
    text = result.report_text
    assert "## Warnings" in text
    assert "pip-only" in text


def test_report_omits_empty_sections_for_clean_notebook(tmp_path: Path) -> None:
    """A clean notebook's report has only the counts section."""
    ipynb = _make_ipynb(
        tmp_path,
        [_md_cell("# Hello\n"), _code_cell("x = 1\n")],
    )
    result = import_notebook(ipynb)
    text = result.report_text
    assert "## Counts" in text
    assert "## Magics translated" not in text
    assert "## Magics dropped" not in text
    assert "## Shell commands dropped" not in text
    assert "## Dependencies captured" not in text
    assert "## Warnings" not in text


def test_format_import_report_is_callable_directly(tmp_path: Path) -> None:
    """The formatter is exposed so the REST endpoint can call it without re-running conversion."""
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")])
    result = import_notebook(ipynb)
    rendered = format_import_report(result, ipynb)
    # Same prose layout: deterministic from the result.
    assert rendered == result.report_text


def test_strata_import_cli_points_to_report(tmp_path: Path) -> None:
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")], name="cli_report.ipynb")
    result = subprocess.run(
        [sys.executable, "-m", "strata.cli", "import", str(ipynb)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "import_report.md" in result.stdout


def test_suppression_still_works_after_magic_translation(tmp_path: Path) -> None:
    """A magic above a ``;``-suppressed expression shouldn't break
    the suppression rewrite."""
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("%matplotlib inline\nimport pandas as pd\ndf = pd.DataFrame()\ndf;\n")],
    )
    result = import_notebook(ipynb)
    assert result.suppressed_outputs == 1
    nb = parse_notebook(result.notebook_dir)
    src = nb.cells[0].source
    assert "%matplotlib" not in src
    assert src.rstrip().endswith("pass")


def test_import_openable_check_passes_for_clean_notebook(tmp_path: Path) -> None:
    """The default openable check (parse → analyze → DAG) leaves a
    well-formed notebook with no warnings beyond magic / dep noise."""
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("import pandas as pd\n"),
            _code_cell("x = 1\n"),
            _code_cell("y = x + 1\n"),
        ],
    )
    result = import_notebook(ipynb)
    assert not any(
        "fails to analyze" in w or "DAG build fails" in w or "fails to parse" in w
        for w in result.warnings
    )


def test_import_openable_check_flags_cells_that_fail_to_analyze(tmp_path: Path) -> None:
    """Syntax-broken cells surface as openable-check warnings."""
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("def broken(:\n    pass\n")],
    )
    result = import_notebook(ipynb)
    assert any("fails to analyze" in w for w in result.warnings)


@pytest.mark.parametrize("end", ["\n", ";\n"])
def test_import_flags_a_cell_nested_past_the_parser(tmp_path: Path, end: str) -> None:
    """A chain of 50,000 additions overflows the parser; the import warns, not crashes.

    A trailing ``;`` takes the display-suppression rewrite, which parses too.
    """
    deep = "s = " + " + ".join(['"a"'] * 50_000) + end
    ipynb = _make_ipynb(tmp_path, [_code_cell("import pandas as pd\n"), _code_cell(deep)])
    result = import_notebook(ipynb)
    assert result.code_cells == 2
    assert any("nests deeper than the analyzer can walk" in w for w in result.warnings)
    # The other cell's imports are still captured.
    assert any(d.startswith("pandas") for d in result.captured_deps)


def test_import_replaces_a_lone_surrogate_and_warns(tmp_path: Path) -> None:
    """Half an emoji in a cell's JSON imports as U+FFFD; a whole one is left alone."""
    ipynb = _make_ipynb(
        tmp_path,
        [
            _md_cell("# Results \ud83d\ude00\n"),
            _code_cell('label = "done \ud83d"\n'),
            _md_cell("note \udc00\n"),
        ],
    )
    result = import_notebook(ipynb)
    nb = parse_notebook(result.notebook_dir)
    assert [cell.source.strip() for cell in nb.cells] == [
        "# Results \U0001f600",
        'label = "done \ufffd"',
        "note \ufffd",
    ]
    assert [w for w in result.warnings if "lone surrogate" in w] == [
        "cell 2: 1 lone surrogate(s), not text, replaced with U+FFFD",
        "cell 3: 1 lone surrogate(s), not text, replaced with U+FFFD",
    ]
    assert not any("fails to analyze" in w for w in result.warnings)


def test_import_check_deps_skipped_when_uv_missing(tmp_path: Path, monkeypatch) -> None:
    """``check_deps=True`` records a skip warning if no uv is found."""
    ipynb = _make_ipynb(tmp_path, [_code_cell("import pandas as pd\n")])
    monkeypatch.setattr("strata._uv_runtime.resolve_uv", lambda: None)
    result = import_notebook(ipynb, check_deps=True)
    assert any("uv not found" in w for w in result.warnings)


def test_import_check_deps_off_by_default(tmp_path: Path) -> None:
    """The default path doesn't shell out to uv lock."""
    ipynb = _make_ipynb(tmp_path, [_code_cell("import pandas as pd\n")])
    result = import_notebook(ipynb)
    # No uv-lock-related warning surfaces unless --check-deps was passed.
    assert not any("dependency resolution" in w for w in result.warnings)
    assert not any("uv not found" in w for w in result.warnings)


def test_strata_import_cli_accepts_check_deps_flag(tmp_path: Path) -> None:
    """``--check-deps`` is wired through to the importer."""
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")], name="check_deps.ipynb")
    result = subprocess.run(
        [sys.executable, "-m", "strata.cli", "import", str(ipynb), "--check-deps"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_requirement_lines_lose_comments_and_pip_options(tmp_path: Path) -> None:
    """pip accepts these lines; pyproject needs bare PEP 508, or ``uv lock`` refuses them."""
    from packaging.requirements import Requirement

    (tmp_path / "requirements.txt").write_text(
        "pandas==2.2.0  # pinned for CI\n"
        "numpy>=1.26 --hash=sha256:abc\n"
        "scipy==1.13 \\\n    --hash=sha256:def\n"
        'tomli; python_version < "3.11"  # backport\n',
        encoding="utf-8",
    )
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")])

    result = import_notebook(ipynb)

    assert result.captured_deps[:4] == [
        "pandas==2.2.0",
        "numpy>=1.26",
        "scipy==1.13",
        'tomli; python_version < "3.11"',
    ]
    for dep in tomllib.loads((result.notebook_dir / "pyproject.toml").read_text())["project"][
        "dependencies"
    ]:
        Requirement(dep)


def test_an_invalid_requirement_is_skipped_not_written(tmp_path: Path) -> None:
    (tmp_path / "requirements.txt").write_text("pandas==2.2.0 junk\nrequests\n", encoding="utf-8")
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")])

    result = import_notebook(ipynb)

    assert result.captured_deps == ["requests"]
    assert any("pandas==2.2.0 junk" in warning for warning in result.warnings)


@pytest.mark.parametrize(
    ("module", "package"), [("mpl_toolkits.mplot3d", "matplotlib"), ("pkg_resources", "setuptools")]
)
def test_an_import_from_a_bundled_module_names_its_distribution(
    tmp_path: Path, module: str, package: str
) -> None:
    ipynb = _make_ipynb(tmp_path, [_code_cell(f"import {module}\n")])

    result = import_notebook(ipynb)

    assert package in result.captured_deps
    assert module.split(".")[0] not in result.captured_deps


@pytest.mark.parametrize(
    "source",
    [
        'template = """\n%s: %d rows\n"""\n',
        'doc = """\n![plot](fig.png)\n"""\n',
        "r = (total\n     %count)\n",
        "x = 1 + \\\n    !flag\n",
    ],
)
def test_a_percent_or_bang_inside_python_is_left_alone(source: str) -> None:
    """Only a line that starts a statement can be a magic; strings and continuations are Python."""
    from strata.notebook.jupyter_import import _convert_code_source

    conv = _convert_code_source(source)

    assert conv.source == source
    assert conv.dropped_magics == [] and conv.dropped_shells == []


@pytest.mark.parametrize(
    "source",
    [
        "if not done:\n    !wget http://x/data.zip\nprint(1)\n",
        "try:\n    import foo\nexcept ImportError:\n    !pip install foo\n",
        "if True:\n    %matplotlib inline\nx = 1\n",
        "%timeit -n 10 -r 3 sum(range(10))\n",
        "%timeit -q -o sum(range(10))\n",
    ],
)
def test_a_translated_magic_leaves_python_that_compiles(source: str) -> None:
    from strata.notebook.jupyter_import import _convert_code_source

    conv = _convert_code_source(source)

    compile(conv.source, "<cell>", "exec")
    assert not [line for line in conv.source.splitlines() if line.lstrip()[:1] in ("%", "!")]


def test_a_timeit_keeps_the_statement_without_its_options() -> None:
    from strata.notebook.jupyter_import import _convert_code_source

    assert _convert_code_source("%timeit -n 10 -r 3 sum(range(10))\n").source == (
        "sum(range(10))\n"
    )


def test_an_env_magic_below_code_becomes_an_annotation_that_applies(tmp_path: Path) -> None:
    """Annotations are read from the top of a cell, so a mid-cell ``%env`` is hoisted."""
    from strata.notebook.annotations import parse_annotations

    ipynb = _make_ipynb(tmp_path, [_code_cell("import os\n%env MODE=fast\nprint(1)\n")])

    result = import_notebook(ipynb)

    source = parse_notebook(result.notebook_dir).cells[0].source
    assert parse_annotations(source, "python").env == {"MODE": "fast"}
    assert "%env" not in source


@pytest.mark.parametrize(
    "head",
    [
        'sep = "a\u2028b"\n',  # U+2028 inside a string
        'sep = "a\x0cb"\n',  # form feed inside a string
        "sep = 1\r",  # a bare carriage return ending a statement
    ],
)
def test_suppression_keeps_code_around_a_non_newline_line_break(head: str) -> None:
    """``str.splitlines`` also breaks on these; the tokenizer does not, so offsets must agree."""
    from strata.notebook.jupyter_import import _suppress_last_expression

    converted = _suppress_last_expression(f"{head}total = 41 + 1\ntotal;")

    assert converted.startswith(f"{head}total = 41 + 1\ntotal\n"), converted
    namespace: dict[str, object] = {}
    exec(converted, namespace)
    assert namespace["total"] == 42


class TestImportCommandSummary:
    """What ``strata import`` prints, in process (the tests above run it as a subprocess)."""

    def test_each_kind_of_change_is_counted(self, tmp_path: Path, capsys) -> None:
        from strata.cli import main

        ipynb = _make_ipynb(
            tmp_path,
            [
                _code_cell("%pip install requests\n"),
                _code_cell("%matplotlib inline\nx = 1\n"),
                _code_cell("%frobnicate\n"),
                _code_cell("!ls\n"),
                {"cell_type": "raw", "source": "raw text", "metadata": {}},
                {"source": "no type", "metadata": {}},
            ],
        )

        assert main(["import", str(ipynb)]) == 0

        out = capsys.readouterr().out
        assert "  magics translated: 2\n" in out
        assert "  magics dropped: 1 (see report)\n" in out
        assert "  shell commands dropped: 1\n" in out
        assert "  dependencies captured: 1 → pyproject.toml\n" in out
        assert "  skipped 1 cell(s) of unsupported type(s): raw\n" in out
        assert "  warnings: 1 (see report)\n" in out

    def test_a_clean_notebook_prints_no_change_lines(self, tmp_path: Path, capsys) -> None:
        from strata.cli import main

        ipynb = _make_ipynb(tmp_path, [_code_cell("x = 1\n")])

        assert main(["import", str(ipynb)]) == 0

        lines = capsys.readouterr().out.splitlines()
        prefixes = ("  magics", "  shell commands", "  dependencies", "  skipped", "  warnings")
        assert [line for line in lines if line.startswith(prefixes)] == []

    def test_a_file_that_is_not_json_is_a_usage_error(self, tmp_path: Path, capsys) -> None:
        from strata.cli import main

        bad = tmp_path / "bad.json"
        bad.write_text("{not json")

        assert main(["import", str(bad)]) == 2

        err = capsys.readouterr().err
        assert "does not have .ipynb extension; trying to parse anyway" in err
        assert "\nerror: " in err
        assert not (tmp_path / "bad").exists()


def test_relative_reads_and_sibling_modules_are_reported(tmp_path: Path) -> None:
    """Cells run in work/ and the .ipynb's folder is not on sys.path: both fail at run time."""
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "births.csv").write_text("a\n1\n")
    (tmp_path / "helpers_x.py").write_text("def double(x):\n    return 2 * x\n")
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell("import pandas as pd\ndf = pd.read_csv('data/births.csv')\n"),
            _code_cell("from helpers_x import double\nprint(double(df.a.sum()))\n"),
            _code_cell("open('/etc/hosts')\nopen('not-there.txt')\nprint('data')\n"),
        ],
        name="03.09-Pivot-Tables.ipynb",
    )

    result = import_notebook(ipynb)

    read, helper = result.beside_notebook
    assert read.startswith("Cell 1 reads `data/births.csv`")
    assert '`# @mount data ../data ro` and read `data / "births.csv"`' in read
    assert helper.startswith("Cell 2 imports `helpers_x` from `helpers_x.py`")
    assert "make that a package and `uv add --editable` it" in helper
    assert "## Files and modules beside the notebook" in result.report_text
    assert "helpers_x" not in result.captured_deps


def test_suggested_paths_resolve_from_the_notebook_when_imported_by_a_relative_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The .ipynb as typed is relative to the shell; a mount is the notebook's (#1727)."""
    src = tmp_path / "src"
    (src / "data").mkdir(parents=True)
    (src / "data" / "births.csv").write_text("a\n1\n")
    (src / "tables").mkdir()
    (src / "helpers_y.py").write_text("def triple(x):\n    return 3 * x\n")
    ipynb = _make_ipynb(
        src,
        [
            _code_cell("import pandas as pd\ndf = pd.read_csv('data/births.csv')\n"),
            _code_cell("import os\nnames = os.listdir('tables')\n"),
            _code_cell("from helpers_y import triple\nprint(triple(1))\n"),
        ],
    )
    monkeypatch.chdir(tmp_path)
    notebook_dir = tmp_path / "strata" / "pivot"

    result = import_notebook(ipynb.relative_to(tmp_path), Path("strata") / "pivot")

    file_read, folder_read, helper = result.beside_notebook
    (data,) = re.findall(r"`# @mount data (\S+) ro`", file_read)
    (tables,) = re.findall(r"`# @mount tables (\S+) ro`", folder_read)
    (package,) = re.findall(r"`uv add --editable (\S+)`", helper)
    assert (notebook_dir / data).resolve() == (src / "data").resolve()
    assert (notebook_dir / tables).resolve() == (src / "tables").resolve()
    assert (notebook_dir / package).resolve() == src.resolve()


def test_a_suggested_mount_takes_no_name_a_cell_binds(tmp_path: Path) -> None:
    (tmp_path / "data").mkdir()
    ipynb = _make_ipynb(
        tmp_path, [_code_cell("import os\ndata = os.listdir('data')\n")], name="n.ipynb"
    )

    (line,) = import_notebook(ipynb).beside_notebook

    assert "`# @mount data_2 ../data ro` and read through `data_2`" in line


def test_nothing_beside_the_notebook_leaves_the_report_without_the_section(
    tmp_path: Path,
) -> None:
    ipynb = _make_ipynb(tmp_path, [_code_cell("x = open('/etc/hosts')\n")], name="n.ipynb")

    result = import_notebook(ipynb)

    assert result.beside_notebook == []
    assert "beside the notebook" not in result.report_text


def test_what_is_no_read_is_not_reported_and_does_not_fail_the_import(tmp_path: Path) -> None:
    """A write, inline data and a name too long to stat are no files beside the notebook."""
    (tmp_path / "out.txt").write_text("")
    inline = "[" + ", ".join(['{"a": 1}'] * 60) + "]"
    ipynb = _make_ipynb(
        tmp_path,
        [
            _code_cell(
                "import pandas as pd\n"
                "open('out.txt', 'w')\nopen('out.txt', mode='a')\n"
                f"pd.read_json('{inline}')\npd.read_csv('{'x' * 300}.csv')\n"
            )
        ],
        name="n.ipynb",
    )

    assert import_notebook(ipynb).beside_notebook == []


def test_one_path_or_module_many_cells_use_is_one_line(tmp_path: Path) -> None:
    (tmp_path / "code.py").write_text("HELPER = 1\n")
    (tmp_path / "mypkg").mkdir()
    (tmp_path / "mypkg" / "__init__.py").write_text("")
    cells = [_code_cell("from code import HELPER\nimport mypkg\n") for _ in range(3)]
    ipynb = _make_ipynb(tmp_path, cells, name="n.ipynb")

    stdlib_named, package = import_notebook(ipynb).beside_notebook

    assert stdlib_named.startswith("Cells 1, 2 and 3 import `code` from `code.py`")
    assert package.startswith("Cells 1, 2 and 3 import `mypkg` from the package `mypkg/`")
    assert "with a `pyproject.toml`, and `uv add --editable` that folder" in package


def test_a_suggested_mount_takes_no_builtin(tmp_path: Path) -> None:
    (tmp_path / "input").mkdir()
    (tmp_path / "input" / "train.csv").write_text("a\n")
    ipynb = _make_ipynb(
        tmp_path,
        [_code_cell("import pandas as pd\npd.read_csv('input/train.csv')\n")],
        name="n.ipynb",
    )

    (line,) = import_notebook(ipynb).beside_notebook

    assert "`# @mount input_2 ../input ro`" in line
