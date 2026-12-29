"""Pydantic models for notebook.toml and notebook state."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal
from urllib.parse import unquote

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

# What people paste in front of a DOI: its resolver's address, or its scheme.
_DOI_LINK = re.compile(r"^https?://(?:dx\.|www\.)?doi\.org/", re.IGNORECASE)
_DOI_SCHEME = re.compile(r"^doi:", re.IGNORECASE)


def bare_doi(written: str) -> str:
    """*written* without a ``doi:`` or ``https://doi.org/`` in front."""
    # A link has its reserved characters escaped; the DOI itself has none.
    link = _DOI_LINK.match(written)
    return unquote(written[link.end() :]) if link else _DOI_SCHEME.sub("", written)


class MountMode(StrEnum):
    """Access mode for a filesystem mount."""

    READ_ONLY = "ro"
    READ_WRITE = "rw"


class MountSpec(BaseModel):
    """A filesystem mount declaration.

    ``name`` becomes a cell variable bound to a local ``Path`` the executor
    resolves before execution. Schemes: ``file://``, ``s3://``, ``gs://``, ``az://``.
    """

    name: str = Field(
        ...,
        description="Mount name, injected as a Path variable in the cell namespace",
        pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*$",
    )
    uri: str = Field(
        ...,
        description="URI: file:///path, s3://bucket/prefix, gs://bucket/prefix, az://container/prefix",
    )
    mode: MountMode = Field(
        default=MountMode.READ_ONLY,
        description="Access mode: 'ro' (read-only) or 'rw' (read-write)",
    )
    pin: str | None = Field(
        default=None,
        description="Pinned version/etag; disables fingerprinting when set",
    )
    options: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "Backend storage options passed to fsspec (e.g. anon=True, "
            "endpoint_url, profile). Merged with executor-level credentials."
        ),
    )
    credential: str | None = Field(
        default=None,
        description=(
            "Name of a server-defined credential whose fields become fsspec "
            "storage options, so no secret lives in notebook.toml. The name is "
            "part of provenance; its values never are."
        ),
    )
    doi: str | None = Field(
        default=None,
        description="DOI of the dataset the files are from, for the lineage to cite",
        pattern=r"^10\.\d{4,9}/\S+$",
    )

    @field_validator("doi", mode="before")
    @classmethod
    def _as_bare_doi(cls, value: object) -> object:
        """The forms people paste, as the annotation takes them; empty is none."""
        return bare_doi(value.strip()) or None if isinstance(value, str) else value


class TableWriteSpec(BaseModel):
    """A table a cell writes one of its variables into (``@write_table``).

    The server writes the variable when the run succeeds, before its outputs are kept: a
    write that fails keeps nothing, so the next run tries again, and a cache hit writes
    nothing. ``merge`` upserts on the ``on`` columns; ``sync`` also deletes the rows whose
    key the variable no longer holds.
    """

    variable: str = Field(..., pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*$")
    table: str = Field(..., description="<catalog>:<namespace>.<table>, or a table URI")
    mode: Literal["append", "overwrite", "merge", "sync"]
    on: list[str] = Field(default_factory=list, description="merge and sync keys")


class TableSpec(BaseModel):
    """An Iceberg table input declaration (``@table``).

    The table's snapshot id joins the cell's provenance, so new data makes the cell
    stale; the cell gets ``<name>`` (the URI) and ``<name>_snapshot``. URI format:
    ``<warehouse>#<namespace>.<table>``, e.g. ``s3://bucket/wh#db.events``.
    """

    name: str = Field(
        ...,
        description="Variable name, injected as the table URI string; "
        "<name>_snapshot carries the resolved snapshot id",
        pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*$",
    )
    uri: str = Field(
        ...,
        description="Table URI: <warehouse>#<namespace>.<table>",
    )
    snapshot_pin: int | None = Field(
        default=None,
        description="Pinned snapshot id; when set, the cell never goes stale on new data",
    )


class FetchSpec(BaseModel):
    """A URL a cell reads, declared with ``@fetch`` so its bytes are an input.

    The bytes are downloaded into the notebook's fetch cache, ``name`` is
    injected as a local ``Path`` to them, and their digest joins the cell's
    provenance. See ``strata.notebook.fetch``.
    """

    name: str = Field(
        ...,
        description="Variable name, injected as a Path to the fetched bytes",
        pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*$",
    )
    url: str = Field(..., description="http(s) URL to fetch")
    sha256: str | None = Field(
        default=None,
        description="Pinned digest; bytes that differ fail the cell with both digests",
        pattern=r"^[0-9a-f]{64}$",
    )
    refetch: Literal["never", "stale", "always"] = Field(
        default="stale",
        description="When the URL is checked: never once cached, conditionally, or always",
    )
    doi: str | None = Field(
        default=None,
        description="DOI of the dataset the bytes are from, for the lineage to cite",
        pattern=r"^10\.\d{4,9}/\S+$",
    )


class DatasetSpec(BaseModel):
    """A registry name a cell reads, declared with ``@dataset`` so it is an input.

    The name resolves to one artifact version, which is copied into the
    notebook's store, bound to ``name``, and folded into the cell's provenance.
    See ``strata.notebook.datasets``.
    """

    name: str = Field(
        ...,
        description="Variable name, bound to the artifact's value",
        pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*$",
    )
    dataset: str = Field(..., description="Registry name, e.g. taxi/model", min_length=1)
    alias: str | None = Field(default=None, description="Follow this alias, e.g. champion")
    version: int | None = Field(
        default=None, ge=1, description="Pin this version; the cell never goes stale when set"
    )

    @property
    def reference(self) -> str:
        """The declaration as written: ``name``, ``name@alias`` or ``name@v=N``."""
        if self.alias is not None:
            return f"{self.dataset}@{self.alias}"
        if self.version is not None:
            return f"{self.dataset}@v={self.version}"
        return self.dataset


# Set by the SQL executor on a connection's runtime copy, never read from input.
_INTERNAL_CONNECTION_KEYS = frozenset(
    {"catalog_locations", "catalog_properties", "catalog_scans", "confine_to", "mount_sources"}
)


class ConnectionSpec(BaseModel):
    """A named database connection from ``[connections.<name>]``.

    Driver-specific top-level keys are kept as-is for the ``DriverAdapter``.
    ``auth`` holds secrets (``${VAR}`` indirection) in one known place; ``options``
    holds runtime tunables that do not change which objects the connection sees.
    """

    # The error text reaches the UI and logs; ``auth`` may hold a literal secret.
    model_config = ConfigDict(extra="allow", hide_input_in_errors=True)

    name: str = Field(
        ...,
        description=("Connection name, referenced by SQL cells via ``-- @sql connection=<name>``."),
        pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*$",
    )
    driver: str = Field(
        ...,
        description="Driver name: ``postgresql``, ``sqlite``, ``snowflake``, ...",
    )
    auth: dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Credential ``${VAR}`` indirections; values resolved at execute "
            "time. Never hashed into provenance."
        ),
    )
    options: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "Driver-specific runtime options that don't change which objects the connection sees."
        ),
    )
    credential: str | None = Field(
        default=None,
        description=(
            "Name of a server-defined credential whose fields become driver auth, "
            "underneath this block's own ``auth``. Part of the connection's "
            "identity; its values never are."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _drop_internal_keys(cls, data: Any) -> Any:
        # The executor sets these on a runtime copy (``model_copy`` skips this);
        # written by a member they would choose what the server opens.
        if isinstance(data, dict):
            return {k: v for k, v in data.items() if k not in _INTERNAL_CONNECTION_KEYS}
        return data


class MalformedConnection(BaseModel):
    """A ``[connections.<name>]`` block that failed to parse.

    Preserved across saves so an unrelated rewrite does not erase a hand-edited
    mistake; ``error`` feeds a user-visible diagnostic.
    """

    name: str = Field(..., description="Connection name as written in TOML")
    body: dict[str, Any] = Field(
        default_factory=dict,
        description="Raw TOML body, preserved verbatim for round-trip",
    )
    error: str = Field(..., description="Reason this block failed validation")


class WorkerBackendType(StrEnum):
    """Execution backend type for notebook workers."""

    LOCAL = "local"
    EXECUTOR = "executor"


class WorkerConfig(BaseModel):
    """Backend-specific worker configuration.

    Known keys are typed; extras pass through (``extra='allow'``) so a new backend
    needs no schema change. ``executor`` uses ``url`` / ``transport`` /
    ``strata_url``; ``local`` uses none.
    """

    # ``token`` may be a literal secret.
    model_config = ConfigDict(extra="allow", hide_input_in_errors=True)

    url: str | None = None  # executor endpoint (executor backend)
    transport: str | None = None  # "direct" | … (executor backend)
    strata_url: str | None = None  # store URL the executor's cells point at
    token_env: str | None = None  # env var holding the executor's shared-secret token
    token: str | None = None  # literal executor token (dev only; don't commit)


class WorkerSpec(BaseModel):
    """A named worker declaration."""

    name: str = Field(
        ...,
        description="Worker name used in notebook metadata and cell overrides",
        pattern=r"^[a-zA-Z0-9][a-zA-Z0-9._-]*$",
    )
    backend: WorkerBackendType = Field(
        default=WorkerBackendType.LOCAL,
        description="Worker backend type",
    )
    runtime_id: str | None = Field(
        default=None,
        description="Stable runtime fingerprint override for provenance",
    )
    config: WorkerConfig = Field(
        default_factory=WorkerConfig,
        description="Backend-specific worker configuration",
    )


class CellStatus(StrEnum):
    """Execution status of a cell."""

    IDLE = "idle"
    RUNNING = "running"
    READY = "ready"
    ERROR = "error"
    STALE = "stale"


class StalenessReason(StrEnum):
    """Reason a cell is stale (has invalidated cache)."""

    SELF = "self"
    UPSTREAM = "upstream"
    ENV = "env"
    EXTERNAL = "external"  # a mount, table, fetch or dataset, a connection or a model
    FORCED = "forced"  # Re-run despite a cache hit
    CHECKING = "checking"  # a local mount whose files are being hashed
    CODE = "code"  # a scratchpad cell: a file its last run read (``changed_code``)


class CellLanguage(StrEnum):
    """Source language of a notebook cell."""

    PYTHON = "python"
    PROMPT = "prompt"
    SQL = "sql"
    MARKDOWN = "markdown"
    R = "r"
    # Declarative: produces value artifacts from user-set controls, no subprocess.
    WIDGET = "widget"


class DiagnosticSeverity(StrEnum):
    """Severity of an annotation-validation diagnostic."""

    ERROR = "error"
    WARN = "warn"
    INFO = "info"


class ContentType(StrEnum):
    """Serialization format for cell outputs."""

    ARROW_IPC = "arrow/ipc"
    JSON = "json/object"
    IMAGE_PNG = "image/png"
    TEXT_MARKDOWN = "text/markdown"
    TEXT_HTML = "text/html"
    PICKLE = "pickle/object"
    ERROR = "error"


class AnnotationDiagnostic(BaseModel):
    """A validation finding for a cell's source annotations."""

    severity: DiagnosticSeverity = Field(..., description="Diagnostic severity")
    code: str = Field(..., description="Stable identifier, e.g. 'worker_unknown'")
    message: str = Field(..., description="Human-readable explanation")
    line: int | None = Field(default=None, description="1-based line in cell source")


class CellStaleness(BaseModel):
    """Staleness status for a cell."""

    status: CellStatus = Field(..., description="Status: ready, stale, idle, running, error")
    reasons: list[StalenessReason] = Field(
        default_factory=list, description="List of staleness reasons"
    )
    changed_code: str | None = Field(
        default=None,
        description=(
            "Of a scratchpad cell stale for `code`: a file its last run read (its code, "
            "or one it opened or listed) that is not as that run read it"
        ),
    )
    changed_reads: list[str] = Field(
        default_factory=list,
        description=(
            "Of a ready cell: files its result read without declaring them that have "
            "changed since. A hint, not a status: the key did not move, so a plain run "
            "would hit the same cache"
        ),
    )


class ArtifactInfo(BaseModel):
    """Lightweight artifact metadata for API responses."""

    id: str = Field(..., description="Artifact ID")
    version: int = Field(..., description="Version number")
    provenance_hash: str = Field(..., description="Provenance hash for deduplication")
    content_type: str = Field(
        ..., description="Content type (arrow/ipc, json/object, pickle/object)"
    )
    rows: int | None = Field(default=None, description="Number of rows (for tables)")
    bytes: int = Field(default=0, description="Size in bytes")
    created_at: float = Field(..., description="Creation timestamp")


class VariantGroupConfig(BaseModel):
    """Persisted active-variant pointer for one variant group.

    Group membership itself is declared by ``# @variant`` annotations in
    cell source; this entry only records which variant is currently active.
    Stored under ``[[variant_group]]`` in notebook.toml.
    """

    group: str = Field(
        ...,
        description="Variant group identifier (matches ``# @variant <group> <name>``)",
        pattern=r"^[a-zA-Z_][a-zA-Z0-9_]*$",
    )
    active: str = Field(
        ...,
        description=(
            "Active variant name within the group (ignored in sweep mode). "
            "Empty means 'first variant in source order', the same fallback "
            "used when a group has no toml entry."
        ),
        pattern=r"^([a-zA-Z_][a-zA-Z0-9_]*)?$",
    )
    # No strict pattern: an unknown value must not crash parsing. Anything but
    # ``"sweep"`` runs as switch mode; validation reports ``variant_mode_invalid``.
    mode: str = Field(
        "switch",
        description=(
            "Group execution mode: 'switch' (exactly one active variant) or "
            "'sweep' (all variants run; downstream consumes a {variant: value} "
            "dict). Unknown values are treated as 'switch'."
        ),
    )

    @property
    def is_sweep(self) -> bool:
        """Whether the group runs in sweep mode (fail-safe: only exact 'sweep')."""
        return self.mode == "sweep"


class VariantMember(BaseModel):
    """One member of a variant group, surfaced for frontend rendering."""

    cell_id: str = Field(..., description="Cell ID")
    name: str = Field(..., description="Variant name within the group")
    is_active: bool = Field(..., description="Whether this is the active variant")


class VariantGroupState(BaseModel):
    """Resolved variant-group state attached to NotebookState.

    ``members`` is in the notebook's cell order, which the frontend uses for tabs.
    """

    group: str = Field(..., description="Variant group identifier")
    active_name: str = Field(..., description="Active variant name")
    active_cell_id: str = Field(..., description="Active variant's cell ID")
    mode: str = Field(
        "switch",
        description=(
            "Group mode: 'switch' (one active member; tab clicks switch active) "
            "or 'sweep' (all members run; tab clicks are display-only and "
            "downstream consumes a {variant: value} dict)."
        ),
    )
    members: list[VariantMember] = Field(
        default_factory=list,
        description="All members of this group, in source order",
    )


def numeric_order(value: object) -> object:
    """A number, as the ``[[cells]]`` list used, as a string that sorts by its value
    until the next placement gives the cell a key: it is no key, so it is placed again."""
    if isinstance(value, int | float) and not isinstance(value, bool):
        return f"{value:024.6f}"
    return value


class CellMeta(BaseModel):
    """A cell's committed settings, from ``cells/<id>.toml``."""

    id: str = Field(..., description="Unique cell ID (UUID-like); the entry file's name")
    file: str = Field(..., description="Path to cell source file (relative to cells/)")
    # Required: the file's extension never decides how a cell runs.
    language: CellLanguage = Field(..., description="Programming language")
    order: str = Field(
        default="", description="Display order: a fractional key (``order_keys``), ties by id"
    )
    worker: str | None = Field(
        default=None,
        description="Cell-level worker override (overrides notebook default)",
    )
    timeout: float | None = Field(
        default=None,
        description="Cell-level execution timeout override in seconds",
    )
    env: dict[str, str] = Field(
        default_factory=dict,
        description="Cell-level environment variable overrides",
    )
    mounts: list[MountSpec] = Field(
        default_factory=list,
        description="Cell-level mount overrides (supplement/override notebook-level mounts)",
    )
    created_by: str | None = Field(
        default=None,
        description=(
            "Who added this cell: a principal in service mode, else the author the client declared"
        ),
    )
    updated_by: str | None = Field(
        default=None,
        description=(
            "Who last changed it. Rewritten only when the author changes, so "
            "editing your own cell never churns its entry"
        ),
    )

    @field_validator("order", mode="before")
    @classmethod
    def _numeric_order(cls, value: object) -> object:
        return numeric_order(value)


class NotebookToml(BaseModel):
    """Notebook metadata from notebook.toml."""

    notebook_id: str = Field(..., description="Unique notebook ID")
    name: str = Field(default="Untitled Notebook", description="Human-readable name")
    created_at: datetime = Field(default_factory=lambda: datetime.now(tz=UTC))
    scratchpad: bool = Field(
        default=False,
        description="A scratchpad keeps every variable its cells define, read or not",
    )
    cells: list[CellMeta] = Field(
        default_factory=list, description="Cell metadata, each from its own file"
    )
    worker: str | None = Field(
        default=None,
        description="Notebook-level default worker name",
    )
    timeout: float | None = Field(
        default=None,
        description="Notebook-level default execution timeout in seconds",
    )
    env: dict[str, str] = Field(
        default_factory=dict,
        description="Notebook-level default environment variables",
    )
    workers: list[WorkerSpec] = Field(
        default_factory=list,
        description="Registered workers (personal/dev mode)",
    )
    mounts: list[MountSpec] = Field(
        default_factory=list,
        description="Notebook-level filesystem mounts",
    )
    connections: list[ConnectionSpec] = Field(
        default_factory=list,
        description="Named database connections from ``[connections.<name>]``",
    )
    malformed_connections: list[MalformedConnection] = Field(
        default_factory=list,
        description=(
            "Connection blocks that failed to parse. Preserved verbatim "
            "across saves so users don't lose hand-edited config to a "
            "transient typo."
        ),
    )
    variant_groups: list[VariantGroupConfig] = Field(
        default_factory=list,
        description=(
            "Active-variant pointers for variant groups. Group membership "
            "is declared in cell source via ``# @variant``; only the "
            "active selection per group is committed here."
        ),
    )
    ai: dict[str, Any] = Field(
        default_factory=dict,
        description="Notebook-level LLM configuration persisted under [ai]",
    )
    catalogs: dict[str, dict[str, Any]] = Field(
        default_factory=dict,
        description=(
            "Notebook-level Iceberg catalogs under ``[catalogs.<name>]``, "
            "PyIceberg properties as in the server's ``catalogs``. Personal "
            "mode only."
        ),
    )
    secret_manager: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "External secret-manager config under [secret_manager]. "
            "Non-sensitive routing only (provider, project_id, environment, "
            "path); the token that authenticates lives in the process "
            "environment."
        ),
    )
    r: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "A legacy ``[r]`` block, written back as it was read. The R "
            "runtime (lockfile hash, last sync, R version) lives in "
            "``.strata/runtime.json`` as ``RRuntime``."
        ),
    )
    # Round-tripped in TOML but unused at runtime
    artifacts: dict = Field(default_factory=dict)
    environment: dict = Field(default_factory=dict)
    cache: dict = Field(default_factory=dict)

    model_config = ConfigDict(arbitrary_types_allowed=True)


class CellOutput(BaseModel):
    """Output variable metadata from cell execution."""

    content_type: str = Field(
        ..., description="Type of content (arrow/ipc, json/object, pickle/object, error)"
    )
    rows: int | None = Field(default=None, description="Number of rows (for tables)")
    columns: list[str] | None = Field(default=None, description="Column names (for tables)")
    bytes: int = Field(default=0, description="Size in bytes")

    @field_validator("columns", mode="before")
    @classmethod
    def _column_names(cls, columns: Any) -> Any:
        # Names, as Arrow's are: a display stored with a frame's labels (an unnamed
        # Series's 0) still loads.
        return [str(column) for column in columns] if isinstance(columns, list) else columns

    artifact_uri: str | None = Field(
        default=None,
        description="Artifact URI backing this display output",
    )
    preview: int | float | str | bool | list | dict | None = Field(
        default=None,
        description="Preview data (first 20 rows for tables, value for scalars)",
    )
    inline_data_url: str | None = Field(
        default=None,
        description="Inline data URL for display-only renderers like images",
    )
    markdown_text: str | None = Field(
        default=None,
        description="Markdown source for display-only markdown outputs",
    )
    width: int | None = Field(default=None, description="Display width in pixels")
    height: int | None = Field(default=None, description="Display height in pixels")
    error: str | None = Field(default=None, description="Error message if serialization failed")
    computed_at: float | None = Field(
        default=None, description="When the run behind this output stored it, in epoch seconds"
    )
    variant: str | None = Field(
        default=None, description="The ``@per_variant`` variant whose run showed this"
    )
    item: str | None = Field(default=None, description="The ``@each`` item whose run showed this")


class InputWeight(BaseModel):
    """What one declared input weighs (Amber item 89). A size nothing told us is ``None``.

    Each comes from what the run already reads to fingerprint its inputs: a mount's
    listing, a table's snapshot summary, a fetch's bytes.
    """

    model_config = ConfigDict(frozen=True)

    kind: Literal["mount", "table", "fetch"]
    name: str
    uri: str
    credential: str | None = None
    bytes: int | None = None
    # How many of ``bytes`` are already on the machine; a table's never are known.
    cached_bytes: int | None = None


class CellTestCase(BaseModel):
    """One pytest test case from a cell-test run."""

    name: str = Field(..., description="Test function name (pytest nodeid tail)")
    nodeid: str = Field(default="", description="Full pytest nodeid")
    # Literal so the generated TypeScript matches the frontend's union.
    outcome: Literal["passed", "failed", "error", "skipped"] = Field(
        ..., description="passed | failed | error | skipped"
    )
    message: str = Field(
        default="",
        description="Failure/error message (the rewritten-assert diff for fails)",
    )


class CellTestResult(BaseModel):
    """Result of running a cell's unit tests, persisted in runtime state.

    Keyed by ``(cell_source_hash, test_source_hash, input_fingerprint)`` so the UI
    can mark it stale when any of them changes.
    """

    passed: int = Field(default=0, description="Number of passing tests")
    failed: int = Field(default=0, description="Number of failing assertions")
    errored: int = Field(default=0, description="Number of errored tests (setup/cell failures)")
    skipped: int = Field(default=0, description="Number of skipped tests")
    tests: list[CellTestCase] = Field(default_factory=list, description="Per-test outcomes")
    cell_source_hash: str = Field(default="", description="Cell source hash the run was against")
    test_source_hash: str = Field(default="", description="Test source hash the run was against")
    input_fingerprint: str = Field(default="", description="Upstream input hashes at run time")
    ran_at: int = Field(default=0, description="Run timestamp (epoch milliseconds)")
    pytest_unavailable: bool = Field(
        default=False,
        description="True when pytest is not importable in the notebook venv",
    )
    auto_installed: list[str] = Field(
        default_factory=list,
        description="Dev tools (e.g. pytest) auto-provisioned into the venv for this run",
    )


class CellState(BaseModel):
    """A cell with its source code loaded."""

    id: str = Field(..., description="Cell ID")
    source: str = Field(default="", description="Cell source code")
    file_missing: str | None = Field(
        default=None,
        description="The source file its entry names when it was not there to read",
    )
    test_source: str = Field(
        default="",
        description="pytest source for this cell's unit tests (cells/{id}.test.py)",
    )
    test_result: CellTestResult | None = Field(
        default=None,
        description="Last persisted cell-test result (None until tests are run)",
    )
    inputs: list[InputWeight] = Field(
        default_factory=list,
        description="What the declared inputs weighed when the cell last started",
    )
    inputs_machine: str | None = Field(
        default=None, description="The worker those inputs were weighed for"
    )
    language: CellLanguage = Field(default=CellLanguage.PYTHON, description="Programming language")
    order: float = Field(default=0, description="Display order in notebook")
    created_by: str | None = Field(default=None, description="Who added this cell")
    updated_by: str | None = Field(default=None, description="Who last changed it")
    status: CellStatus = Field(
        default=CellStatus.IDLE,
        description="Execution status",
    )
    defines: list[str] = Field(
        default_factory=list,
        description="Variable names defined by this cell",
    )
    references: list[str] = Field(
        default_factory=list,
        description="Variable names referenced by this cell",
    )
    mutation_defines: list[str] = Field(
        default_factory=list,
        description=(
            "Subset of defines that came from in-place mutations "
            "(df['col'] = ...); the harness must serialize these "
            "even when id() is preserved across execution."
        ),
    )
    builtin_references: list[str] = Field(
        default_factory=list,
        description=(
            "Free names that shadow a Python builtin (input, type, id ...). "
            "Kept out of references for display, but resolved against the "
            "producer map so a cell that shadows a builtin still wires "
            "its DAG edge."
        ),
    )
    upstream_ids: list[str] = Field(
        default_factory=list, description="Cell IDs this cell depends on"
    )
    downstream_ids: list[str] = Field(
        default_factory=list, description="Cell IDs that depend on this cell"
    )
    worker: str | None = Field(
        default=None,
        description="Resolved persisted worker for this cell (notebook default + cell override)",
    )
    worker_override: str | None = Field(
        default=None,
        description="Persisted cell-level worker override from ``cells/<id>.toml``",
    )
    timeout: float | None = Field(
        default=None,
        description="Resolved persisted timeout for this cell in seconds",
    )
    timeout_override: float | None = Field(
        default=None,
        description="Persisted cell-level timeout override from ``cells/<id>.toml``",
    )
    env: dict[str, str] = Field(
        default_factory=dict,
        description="Resolved persisted environment variables for this cell",
    )
    env_overrides: dict[str, str] = Field(
        default_factory=dict,
        description="Persisted cell-level environment overrides from ``cells/<id>.toml``",
    )
    mounts: list[MountSpec] = Field(
        default_factory=list,
        description="Resolved mounts for this cell (notebook-level + cell-level overrides)",
    )
    mount_overrides: list[MountSpec] = Field(
        default_factory=list,
        description="Persisted cell-level mount overrides from ``cells/<id>.toml``",
    )
    variant_group: str | None = Field(
        default=None,
        description=(
            "Variant group ID parsed from ``# @variant <group> <name>``. "
            "None for cells that aren't part of a group."
        ),
    )
    variant_name: str | None = Field(
        default=None,
        description="Variant name within ``variant_group``, parsed from source.",
    )
    variant_active: bool = Field(
        default=True,
        description=(
            "True for cells that aren't grouped or for the active member "
            "of a group. False for inactive variants, which are excluded "
            "from the producer map and consumed_variables."
        ),
    )
    annotation_diagnostics: list[AnnotationDiagnostic] = Field(
        default_factory=list,
        description="Validation findings for the cell's source annotations",
    )
    run_diagnostics: list[AnnotationDiagnostic] = Field(
        default_factory=list,
        description=(
            "What the cell's last run read without declaring it, and the inputs it "
            "mutated (``run_diagnostics.py``); replaced by its next run"
        ),
    )
    read_fingerprints: dict[str, list[int]] = Field(
        default_factory=dict,
        exclude=True,
        description=(
            "Each undeclared path the run behind ``run_diagnostics`` read, as it left it "
            "(``read_audit.fingerprint``); a local run's only"
        ),
    )
    shared_outputs: list[list[str]] = Field(
        default_factory=list,
        exclude=True,
        description=(
            "A scratchpad cell's outputs that shared a mutable object in its last run, "
            "``[a, b, type]``: a cell reading both is warned, not this one"
        ),
    )
    is_leaf: bool = Field(
        default=False,
        description="Whether this is a leaf node (no downstream consumers)",
    )
    staleness: CellStaleness | None = Field(default=None, description="Staleness status")
    artifact_uri: str | None = Field(
        default=None, description="URI of last stored artifact (legacy single-var)"
    )
    artifact_uris: dict[str, str] = Field(
        default_factory=dict,
        description="Per-variable artifact URIs: {var_name: uri}",
    )
    display_outputs: list[CellOutput] = Field(
        default_factory=list,
        description="Ordered persisted display outputs for the cell",
    )
    display_output: CellOutput | None = Field(
        default=None,
        description="Primary persisted display output for the cell (legacy last-item shim)",
    )
    console_stdout: str = Field(
        default="",
        description="Captured stdout from the last execution (persisted for reopen)",
    )
    console_stderr: str = Field(
        default="",
        description="Captured stderr from the last execution (persisted for reopen)",
    )
    error: str | None = Field(
        default=None,
        description=(
            "Error message and traceback from the last failed execution. "
            "Cleared on the next success. Read it through ``current_error``, "
            "which withholds it once the source it happened to has changed."
        ),
    )
    error_full: str | None = Field(
        default=None,
        description="``error`` with the harness frames a traceback hides, for a bug report",
    )
    error_source_hash: str | None = Field(
        default=None,
        exclude=True,
        description=(
            "Runtime-only source hash the last failure happened at, so an "
            "error is only claimed for the source that actually produced it"
        ),
    )
    cache_hit: bool = Field(
        default=False,
        description="Whether last execution was a cache hit",
    )
    execution_method: str | None = Field(
        default=None,
        description="Last execution method: cached, warm, cold, executor",
    )
    batch: str | None = Field(
        default=None,
        exclude=True,
        description="Runtime-only: the Run All harness the last run ran in, if any",
    )
    remote_worker: str | None = Field(
        default=None,
        description="Remote worker name used for the last remote execution",
    )
    remote_transport: str | None = Field(
        default=None,
        description="Remote transport used for the last remote execution",
    )
    remote_build_id: str | None = Field(
        default=None,
        description="Signed build id for the last remote execution, when applicable",
    )
    remote_build_state: str | None = Field(
        default=None,
        description="Last observed signed build state for remote execution metadata",
    )
    remote_error_code: str | None = Field(
        default=None,
        description="Structured remote execution error code for the last run, when available",
    )
    last_provenance_hash: str | None = Field(
        default=None,
        exclude=True,
        description="Runtime-only provenance hash from the last successful execution",
    )
    unsaved_outputs: dict[str, str] = Field(
        default_factory=dict,
        exclude=True,
        description=(
            "Runtime-only, a scratchpad's: what its run under unsaved_key kept but could "
            "not serialize, with why"
        ),
    )
    unsaved_key: str | None = Field(default=None, exclude=True)
    last_reopen_identity: str | None = Field(
        default=None,
        exclude=True,
        description=(
            "Runtime-only: what the cell's own cache scheme rested on at its "
            "last successful run, for a language that has one"
        ),
    )
    last_source_hash: str | None = Field(
        default=None,
        exclude=True,
        description="Runtime-only source hash from the last successful execution",
    )
    last_env_hash: str | None = Field(
        default=None,
        exclude=True,
        description="Runtime-only environment hash from the last successful execution",
    )
    last_key_parts: dict[str, Any] | None = Field(
        default=None,
        exclude=True,
        description="Runtime-only parts the last successful execution's key was built from",
    )
    widget_values: dict[str, Any] = Field(
        default_factory=dict,
        exclude=True,
        description="Runtime-only current values of a widget cell's controls",
    )

    def current_error(self) -> str | None:
        """The recorded error, but only while it describes the current source.

        Once the cell is edited, the old traceback is about code that is gone.
        """
        if self.error is None or self.error_source_hash is None:
            return None
        from strata.notebook.provenance import compute_source_hash

        return self.error if self.error_source_hash == compute_source_hash(self.source) else None

    def serialize(self) -> dict[str, Any]:
        """Return the cell-only wire view of this cell.

        Adds flattened ``staleness_reasons``, the ``annotations`` payload and module
        export classification to ``model_dump()``. Session-coupled overlays come from
        ``NotebookSession.serialize_cell``.
        """
        # Local imports: annotations.py and module_export.py import this module.
        from strata.notebook.annotations import parse_annotations
        from strata.notebook.module_export import build_module_export_plan

        data = self.model_dump()
        data["staleness_reasons"] = (
            [reason.value for reason in self.staleness.reasons]
            if self.staleness and self.staleness.reasons
            else []
        )
        data["changed_reads"] = list(self.staleness.changed_reads) if self.staleness else []
        data["changed_code"] = self.staleness.changed_code if self.staleness else None
        data["annotations"] = parse_annotations(self.source, self.language).to_wire_payload()

        # A widget's value is runtime state that every reader of the cell needs, and
        # needs nothing from the session, so it lives here rather than on the overlay.
        if self.language == CellLanguage.WIDGET:
            from strata.notebook.widget_analyzer import analyze_widget_cell

            data["widget"] = {
                "descriptors": [
                    {"name": d.name, "kind": d.kind, "params": d.params, "default": d.default}
                    for d in analyze_widget_cell(self.source).descriptors
                ],
                "values": dict(self.widget_values),
            }
        # The stored error outlives its source; the reported one must not.
        # Hash only when there is an error to gate.
        if data.get("error") is not None:
            data["error"] = self.current_error()
        if data.get("error") is None:
            data["error_full"] = None
        else:
            # Read off the error again, so the offer to install survives a reload as it does.
            from strata.notebook.executor import detect_missing_module

            # The error raised, not one it was raised from, nor a quoted line of source.
            raised = (self.current_error() or "").rpartition("Traceback (most recent call last)")[2]
            message = "\n".join(line for line in raised.splitlines() if line[:1].strip())
            missing = detect_missing_module(message, "")
            if missing is not None:
                data["suggest_install_language"], data["suggest_install"] = missing

        # Drives the "module" pill and the module_export_blocked tooltip.
        if self.language == CellLanguage.PYTHON:
            export_plan = build_module_export_plan(self.source)
            has_code_export = any(
                symbol.kind in ("function", "async function", "class")
                for symbol in export_plan.exported_symbols.values()
            )
            # Pure source that also exports code; a lone ``x = 1`` takes the data path.
            data["is_module_cell"] = export_plan.is_exportable and has_code_export
            if data["is_module_cell"]:
                data["module_exports"] = [
                    {"name": name, "kind": symbol.kind}
                    for name, symbol in sorted(export_plan.exported_symbols.items())
                ]
        return data

    def drop_unsaved_uris(self, key: str | None) -> None:
        """Point at no stored version of what this cell's run under *key* kept unsaved:
        an older run's is not its value, to load or to key a reader on."""
        if key is None or self.unsaved_key != key:
            return
        for name in self.unsaved_outputs:
            self.artifact_uris.pop(name, None)
        if self.artifact_uri is not None and self.artifact_uri not in self.artifact_uris.values():
            self.artifact_uri = next(iter(reversed(self.artifact_uris.values())), None)


class AiSettings(BaseModel):
    """The ``[ai]`` keys the Notebook settings' AI section edits.

    A key written under ``[ai]`` is never sent to a client, only whether one is there.
    """

    base_url: str | None = Field(default=None, description="Base URL of the LLM provider")
    model: str | None = Field(default=None, description="Default model for prompt cells")
    timeout_seconds: float | None = Field(
        default=None, description="Seconds a prompt cell waits for the provider"
    )
    api_key_set: bool = Field(
        default=False, description="Whether ``[ai]`` holds an ``api_key`` (its value is not sent)"
    )

    @classmethod
    def from_table(cls, ai: dict[str, Any]) -> AiSettings:
        """The settings of an ``[ai]`` table; a value of the wrong type reads as unset."""
        timeout = ai.get("timeout_seconds")
        if isinstance(timeout, str):
            # Prompt cells read a numeric string (``resolve_llm_config``), so the panel shows it.
            try:
                timeout = float(timeout)
            except ValueError:
                timeout = None
        return cls(
            base_url=ai["base_url"] if isinstance(ai.get("base_url"), str) else None,
            model=ai["model"] if isinstance(ai.get("model"), str) else None,
            timeout_seconds=(
                timeout
                if isinstance(timeout, int | float) and not isinstance(timeout, bool)
                else None
            ),
            api_key_set=bool(ai.get("api_key")),
        )


class NotebookState(BaseModel):
    """Full notebook state for API responses."""

    id: str = Field(..., description="Notebook ID")
    name: str = Field(default="Untitled Notebook", description="Notebook name")
    scratchpad: bool = Field(
        default=False,
        description="A scratchpad keeps every variable its cells define, read or not",
    )
    worker: str | None = Field(
        default=None,
        description="Notebook-level default worker name",
    )
    timeout: float | None = Field(
        default=None,
        description="Notebook-level default execution timeout in seconds",
    )
    env: dict[str, str] = Field(
        default_factory=dict,
        description="Notebook-level default environment variables",
    )
    env_sources: dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Per-key provenance for env: 'manual' for values typed in the "
            "Runtime panel, or a provider name (e.g. 'infisical') for "
            "values fetched from a secret manager."
        ),
    )
    env_fetch_error: str | None = Field(
        default=None,
        description=(
            "Last secret-manager fetch error, if any. None on success or "
            "when no manager is configured."
        ),
    )
    env_fetched_at: str | None = Field(
        default=None,
        description="ISO-8601 timestamp of the last secret-manager fetch.",
    )
    workers: list[WorkerSpec] = Field(
        default_factory=list,
        description="Registered workers available to this notebook",
    )
    mounts: list[MountSpec] = Field(
        default_factory=list,
        description="Notebook-level filesystem mount defaults",
    )
    connections: list[ConnectionSpec] = Field(
        default_factory=list,
        description="Named database connections available to SQL cells",
    )
    malformed_connections: list[MalformedConnection] = Field(
        default_factory=list,
        description=(
            "Connection blocks that failed to parse, preserved so "
            "annotation_validation can surface them and the writer "
            "round-trip doesn't erase them."
        ),
    )
    catalogs: dict[str, dict[str, Any]] = Field(
        default_factory=dict,
        description=(
            "Parsed ``[catalogs.<name>]`` blocks: catalogs a DuckDB "
            "connection can name in personal mode, beside the server's."
        ),
    )
    ai: AiSettings = Field(
        default_factory=AiSettings,
        description="The ``[ai]`` settings prompt cells use, without its key",
    )
    secret_manager_config: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "Parsed [secret_manager] block from notebook.toml: provider / "
            "project_id / environment / path routing. Non-sensitive; the "
            "token that authenticates to the manager lives in the process "
            "environment, never here."
        ),
    )
    r: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "A legacy ``[r]`` block, written back as it was read. The R "
            "runtime (lockfile hash, last sync, R version) lives in "
            "``.strata/runtime.json`` as ``RRuntime``."
        ),
    )
    cells: list[CellState] = Field(default_factory=list, description="Cells with source")
    variant_groups: list[VariantGroupState] = Field(
        default_factory=list,
        description=(
            "Resolved variant groups, one entry per group declared in any "
            "cell's ``# @variant`` annotation. Frontend renders these as "
            "tabbed groups; inactive members are not part of the DAG."
        ),
    )
    variant_active_selections: dict[str, str] = Field(
        default_factory=dict,
        exclude=True,
        description=(
            "Raw {group: active_name} selections from notebook.toml's "
            "[[variant_group]] entries. Populated by the parser; consumed "
            "by session DAG build to resolve into ``variant_groups``."
        ),
    )
    variant_modes: dict[str, str] = Field(
        default_factory=dict,
        exclude=True,
        description=(
            "Raw {group: mode} ('switch' | 'sweep') from notebook.toml's "
            "[[variant_group]] entries. Populated by the parser; consumed by "
            "the DAG build (sweep → all variants run) and annotation validation."
        ),
    )
    path: Path | None = Field(
        default=None,
        exclude=True,
        description="Path to notebook directory (not serialized)",
    )
    created_at: datetime | None = Field(default=None)
    updated_at: datetime | None = Field(default=None)

    def get_cell(self, cell_id: str) -> CellState | None:
        """Return the cell with the given id, or None (linear scan)."""
        for cell in self.cells:
            if cell.id == cell_id:
                return cell
        return None

    model_config = ConfigDict(arbitrary_types_allowed=True)
