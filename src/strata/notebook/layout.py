"""What in a notebook directory belongs in version control, and what does not.

``notebook.toml`` is committed config and ``.strata/`` is runtime state; this
module is the single statement of that split, which the docs page renders.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path

# A cell's working directory, beside the notebook's own files: cells write here,
# never next to notebook.toml.
WORK_DIR = "work"

# All reproducible from the committed set, and none of it portable between
# machines (a .venv built on a Mac is broken on Linux).
IGNORED_PATTERNS: tuple[str, ...] = (
    ".strata/",
    ".venv/",
    "renv/library/",
    "renv/staging/",
    "__pycache__/",
    "*.pyc",
    # What cells wrote: their working directory.
    "/work/",
    # Rewritten by every `strata agent` launch: the server's port and session id.
    "/.mcp.json",
    "/CLAUDE.md",
)

_GITIGNORE_HEADER = """\
# Strata notebook: runtime state, not source.
#
# Everything here is rebuilt from notebook.toml, cells/, pyproject.toml and
# uv.lock. .strata/ holds display outputs, console logs and the artifact
# store; .venv/ and renv/library/ hold installed packages; work/ is where
# cells write their files. `strata agent` writes .mcp.json and CLAUDE.md on
# each launch.
"""


# Under a notebook's directory, what its runs write: never part of a mount's content.
_RUNTIME_DIRS: tuple[tuple[str, ...], ...] = (
    (".strata",),
    (".venv",),
    (WORK_DIR,),
    ("renv", "library"),
    ("renv", "staging"),
)


def is_runtime_dir(path: Path) -> bool:
    """Whether *path* is a notebook's ``.strata/``, ``.venv/``, ``work/`` or renv library:
    one of those beside a ``notebook.toml``."""
    for parts in _RUNTIME_DIRS:
        if path.parts[-len(parts) :] == parts:
            return (path.parents[len(parts) - 1] / "notebook.toml").is_file()
    return False


def gitignore_contents() -> str:
    """The ``.gitignore`` a new notebook directory gets."""
    return _GITIGNORE_HEADER + "\n".join(IGNORED_PATTERNS) + "\n"


def committed_paths(notebook_dir: Path) -> list[Path]:
    """Existing files under *notebook_dir* that belong in version control, sorted.

    Paths are relative to *notebook_dir*. Includes cell tests and the lockfile.
    """
    notebook_dir = Path(notebook_dir)
    found: list[Path] = []

    for name in ("notebook.toml", "pyproject.toml", "uv.lock", "renv.lock", ".gitignore"):
        if (notebook_dir / name).exists():
            found.append(Path(name))

    cells_dir = notebook_dir / "cells"
    if cells_dir.is_dir():
        for path in cells_dir.rglob("*"):
            if not path.is_file():
                continue
            if "__pycache__" in path.parts:
                continue
            found.append(path.relative_to(notebook_dir))

    return sorted(found)


# A cell's committed settings (language, order, file), beside its source: two people
# adding a cell then touch no file in common.
CELL_ENTRY_SUFFIX = ".toml"


def cell_entry_path(notebook_dir: Path, cell_id: str) -> Path:
    """``cells/<cell_id>.toml``; basename, so a path-separator id stays in ``cells/``."""
    return Path(notebook_dir) / "cells" / os.path.basename(f"{cell_id}{CELL_ENTRY_SUFFIX}")


def cell_entry_paths(notebook_dir: Path) -> list[Path]:
    """Every cell's entry file, by name. A dot file (macOS's ``._x.toml`` beside a copy
    on another filesystem) is none."""
    cells_dir = Path(notebook_dir) / "cells"
    if not cells_dir.is_dir():
        return []
    return sorted(
        p
        for p in cells_dir.glob(f"*{CELL_ENTRY_SUFFIX}")
        if p.is_file() and not p.name.startswith(".")
    )


def notebook_updated_at(notebook_dir: Path) -> datetime:
    """When the notebook's committed files last changed on this machine: the latest
    modification time of ``notebook.toml``, ``cells/`` and each file in it, so a source
    edit in place counts. Not stored, since a stored time is a line every two branches
    change."""
    notebook_dir = Path(notebook_dir)
    cells_dir = notebook_dir / "cells"
    paths = [notebook_dir / "notebook.toml", cells_dir]
    if cells_dir.is_dir():
        paths += [p for p in cells_dir.iterdir() if p.is_file()]
    times = [path.stat().st_mtime for path in paths if path.exists()]
    return datetime.fromtimestamp(max(times), tz=UTC) if times else datetime.now(tz=UTC)


def cell_source_path(notebook_dir: Path, cell_id: str, file: str) -> Path:
    """Where a cell's source lives: ``cells/<file>``, refused if that leaves ``cells/``.

    ``file`` comes from ``notebook.toml``, which a cloned or imported notebook writes;
    an absolute path or ``..`` would otherwise read, overwrite or delete any file.

    Raises:
        ValueError: The resolved path is not inside ``cells/``.
    """
    cells_dir = Path(notebook_dir) / "cells"
    target = os.path.realpath(os.path.join(cells_dir, file))
    if not target.startswith(os.path.realpath(cells_dir) + os.sep):
        raise ValueError(f"cell {cell_id!r} names a source file outside cells/: {file!r}")
    return cells_dir / file


def write_gitignore(notebook_dir: Path) -> bool:
    """Write the notebook's ``.gitignore`` unless one exists; return whether it wrote.

    Never overwrites: an existing one may carry an enclosing project's rules.
    """
    target = Path(notebook_dir) / ".gitignore"
    if target.exists():
        return False
    target.write_text(gitignore_contents(), encoding="utf-8")
    return True
