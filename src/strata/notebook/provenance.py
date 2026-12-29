"""Provenance hashing for notebook cells.

A cell's key is cellgraph's (``strata.notebook.keys``): ``parts_digest`` over its
definition key, environment hash, tagged upstream components and inputs, so identical
computations hash identically. ``compute_provenance_hash`` is Strata's own digest over
sorted components, for a key cellgraph does not make: a cell in a notebook with a cycle,
and a cell test's input fingerprint.
"""

from __future__ import annotations

import hashlib
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from strata.notebook.inputs import InputFingerprints


def compute_source_hash(source: str, language: str = "python") -> str:
    """The definition key of a *language* cell with *source*, from cellgraph.

    Whitespace and comments do not change it; anything that changes the AST does,
    and so do the annotations that change what the cell computes (``@loop``,
    ``@write_table``, ``@output_dir``, ``@per_variant``).
    """
    from strata.notebook.graph import definition_key

    return definition_key(source, language)


def safe_filename_stem(variable_name: str) -> str:
    """Case-collision-proof filename stem for a per-variable blob.

    Names that differ only in case (``Widget`` and ``widget``) would share a file
    on a case-insensitive filesystem, so a mixed-case name gets a short hash of
    itself appended; all-lowercase names are returned unchanged. Every writer
    and reader of per-variable blob filenames must use this.
    """
    if variable_name != variable_name.lower():
        return f"{variable_name}-{hashlib.sha256(variable_name.encode()).hexdigest()[:8]}"
    return variable_name


def input_file_name(stem: str, ext: str) -> str:
    """The file a run reads an input from, never the one it writes an output to.

    A cell that assigns its input's name writes ``<name><ext>``; an input mapped there
    would be truncated under its own buffers (#1718). An output's stem is a name, with
    no ``.`` in it.
    """
    return f"{safe_filename_stem(stem)}.in{ext}"


def injected_stem(var_name: str, uri: str) -> str:
    """The stem of the file holding *uri*, a value the shared function *var_name* reads.

    One per version and not one per path to it, so its length does not grow with the
    functions between the two.
    """
    return f"{var_name}__inj_{hashlib.sha256(uri.encode()).hexdigest()[:16]}"


def cell_provenance_inputs(input_hashes: list[str], inputs: InputFingerprints) -> list[str]:
    """Every input of a cell's provenance hash besides its source and env.

    The executor keys a run on these and ``compute_staleness`` rechecks it on them: one
    missing from either leaves the cell stale forever.
    """
    return input_hashes + inputs.in_hash_order()


def compute_provenance_hash(
    input_hashes: list[str],
    source_hash: str,
    env_hash: str,
) -> str:
    """SHA-256 hex digest over sorted ``input_hashes``, ``source_hash`` and ``env_hash``."""
    hasher = hashlib.sha256()
    for component in sorted(input_hashes):
        hasher.update(component.encode("utf-8"))
        hasher.update(b"\x00")
    hasher.update(source_hash.encode("utf-8"))
    hasher.update(b"\x00")
    hasher.update(env_hash.encode("utf-8"))
    return hasher.hexdigest()
