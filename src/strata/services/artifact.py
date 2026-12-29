"""Read-side artifact introspection services (lineage, dependents).

Stateless and HTTP-free: the handler resolves the store and tenant, checks
access and shapes the response; the service walks the graph.
"""

from __future__ import annotations

import json
import math
from typing import TYPE_CHECKING, NamedTuple

from vestigo.provenance import parse_transform_spec

from strata.artifact.graph import is_mount_version
from strata.types import (
    ArtifactDependentsResponse,
    ArtifactLineageResponse,
    DependentInfo,
    LineageEdge,
    LineageNode,
)

if TYPE_CHECKING:
    from vestigo.store import ArtifactStore, ArtifactVersion


def _input_version_to_artifact_ref(
    input_uri: str,
    input_version: str,
) -> tuple[str, str, int] | None:
    """Resolve stored input version metadata back to a concrete artifact URI."""
    if not (input_uri.startswith("strata://artifact/") or input_uri.startswith("strata://name/")):
        return None
    if "@v=" not in input_version:
        return None

    artifact_id, version_text = input_version.split("@v=", 1)
    try:
        version = int(version_text)
    except ValueError:
        return None

    return (f"strata://artifact/{artifact_id}@v={version}", artifact_id, version)


def _leaf_node(input_uri: str, input_version: str, reader: BuildMetadata) -> LineageNode:
    """An input that is not an artifact in this store.

    A notebook records a fetched URL against the digest of the bytes it read
    (``sha256:<hex>``), and when *reader*, the run that read it, recorded the download's
    time or the dataset's DOI, those; a mount against its listing; anything else is a table,
    versioned by its snapshot.
    """
    if is_mount_version(input_version):
        said = _mount_said(reader, input_uri)
        return LineageNode(
            uri=input_uri,
            type="mount",
            doi=_doi_in(said.get("doi")),
            private=said.get("public") is not True,
        )
    if input_version.startswith("sha256:"):
        return LineageNode(
            uri=input_uri,
            type="fetch",
            content_sha256=input_version.removeprefix("sha256:"),
            created_at=_fetch_time(reader, input_uri),
            doi=_fetch_doi(reader, input_uri),
        )
    return LineageNode(uri=input_uri, type="table")


def _transform_ref(transform_spec: str | None) -> str | None:
    """Executor ref from a stored transform_spec, or ``None`` if absent/malformed.

    ``transform_spec`` is client-opaque, so a parse failure means "no known
    transform", not an error.
    """
    spec = parse_transform_spec(transform_spec)
    return spec.executor if spec is not None and spec.executor else None


class BuildMetadata(NamedTuple):
    """What the producing run recorded about itself.

    Absent for tables, core transforms and older artifacts; an unparseable spec
    reads as "not recorded".
    """

    build_env: str = ""
    build_duration_ms: int = 0
    env_hash: str = ""
    source: str = ""
    # ``{url: unix time}`` each fetched input was downloaded.
    fetched_at: dict[str, float] = {}
    # ``{url: doi}`` of the dataset each fetched input is from, where the cell names it.
    fetched_doi: dict[str, str] = {}
    # ``{uri: {"doi": ..., "public": true}}`` of each mount the run read, where said.
    mounts_read: dict[str, dict] = {}
    # Recorded by a ``-- @cache snapshot`` SQL cell (``notebook.sql.time_travel``).
    snapshot_at: str | None = None
    snapshot_valid_until: str | None = None
    content_type: str = ""
    widget: bool = False


def _by_url(recorded: str | None) -> dict:
    """A ``{url: value}`` param of a fetch or a mount, or ``{}`` if absent/malformed."""
    try:
        values = json.loads(recorded or "{}")
    except (json.JSONDecodeError, TypeError):
        return {}
    return values if isinstance(values, dict) else {}


def _build_metadata(transform_spec: str | None) -> BuildMetadata:
    """Read the producing run's self-report out of a stored transform_spec."""
    spec = parse_transform_spec(transform_spec)
    if spec is None:
        return BuildMetadata()
    params = spec.params
    try:
        duration = int(params.get("build_duration_ms") or 0)
    except (TypeError, ValueError):
        duration = 0
    return BuildMetadata(
        build_env=str(params.get("build_env") or ""),
        build_duration_ms=duration,
        env_hash=str(params.get("env_hash") or ""),
        source=str(params.get("source") or ""),
        fetched_at=_by_url(params.get("fetched_at")),
        fetched_doi=_by_url(params.get("fetched_doi")),
        mounts_read=_by_url(params.get("mounts_read")),
        snapshot_at=params.get("sql_snapshot_at") or None,
        snapshot_valid_until=params.get("sql_snapshot_valid_until") or None,
        content_type=str(params.get("content_type") or ""),
        widget=params.get(WIDGET_PARAM) == "true",
    )


# The transform param marking a widget control's value (set by the notebook executor).
WIDGET_PARAM = "widget"

# Past this, a JSON value is a result, not a setting a reader of the chain needs to see.
VALUE_MAX_BYTES = 256


def _not_finite(constant: str) -> float:
    raise ValueError(constant)


def _small_value(
    store: ArtifactStore, artifact: ArtifactVersion, meta: BuildMetadata
) -> str | None:
    """The JSON text of a setting a published chain may show, else ``None``.

    A widget control's value, or any cell's number or boolean (a threshold, a seed). A
    string from another cell may be a token or a model's answer, so it is never shown.
    """
    from_r = meta.content_type == "application/x-r-rds"
    if not (from_r or meta.content_type == "json/object"):
        return None
    if not 0 < (artifact.byte_size or 0) <= VALUE_MAX_BYTES:
        return None
    # A page view is no use of the value: it must not keep it from retention.
    blob = store.read_blob(artifact.id, artifact.version, note_use=False)
    if from_r and blob is not None:
        from strata.notebook.serializer import json_beside_rds

        blob = json_beside_rds(blob)
    if blob is None:
        return None
    try:
        value = json.loads(blob, parse_constant=_not_finite)
    except (UnicodeDecodeError, ValueError):
        return None
    # A float past the double range parses as infinity, which no JSON document holds.
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if not meta.widget and not isinstance(value, bool | int | float):
        return None
    return json.dumps(value, ensure_ascii=False)


def _fetch_time(meta: BuildMetadata, url: str) -> float | None:
    """When the reader downloaded *url*, or ``None`` if it recorded no usable time."""
    value = meta.fetched_at.get(url)
    return float(value) if isinstance(value, int | float) else None


def _fetch_doi(meta: BuildMetadata, url: str) -> str | None:
    """The DOI the reader named for *url*'s dataset, if any."""
    return _doi_in(meta.fetched_doi.get(url))


def _doi_in(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _mount_said(meta: BuildMetadata, uri: str) -> dict:
    said = meta.mounts_read.get(uri)
    return said if isinstance(said, dict) else {}


def _merge_reader(
    node: LineageNode, seen_version: str, input_version: str, reader: BuildMetadata
) -> None:
    """Add what another step says of an external input already in the graph."""
    if node.type == "mount":
        said = _mount_said(reader, node.uri)
        # One step not known to read it in public is enough to keep its address back.
        node.private = node.private or said.get("public") is not True
        doi = _doi_in(said.get("doi"))
    else:
        doi = _fetch_doi(reader, node.uri)
    # Another step's word on the dataset holds for the same bytes only.
    if node.doi is None and input_version == seen_version:
        node.doi = doi


def _without_private_addresses(lineage: ArtifactLineageResponse) -> ArtifactLineageResponse:
    """*lineage* with each private mount's address replaced by ``#private-files-<n>``."""
    private = [node.uri for node in lineage.nodes if node.private]
    shown = {uri: f"#private-files-{n}" for n, uri in enumerate(private, start=1)}
    return lineage.model_copy(
        update={
            "nodes": [
                node.model_copy(update={"uri": shown.get(node.uri, node.uri)})
                for node in lineage.nodes
            ],
            "edges": [
                edge.model_copy(update={"from_uri": shown.get(edge.from_uri, edge.from_uri)})
                for edge in lineage.edges
            ],
            "direct_inputs": [shown.get(uri, uri) for uri in lineage.direct_inputs],
        }
    )


def _load_input_versions(input_versions: str | None) -> dict[str, str]:
    """Parse the stored ``input_uri -> version`` map, or ``{}`` if absent/malformed."""
    if not input_versions:
        return {}
    try:
        return json.loads(input_versions)
    except (json.JSONDecodeError, ValueError):
        return {}


class ArtifactService:
    """Stateless read-side artifact introspection."""

    def build_lineage(
        self,
        store: ArtifactStore,
        *,
        artifact: ArtifactVersion,
        artifact_id: str,
        version: int,
        tenant_filter: str | None,
        max_depth: int,
        published: bool = False,
    ) -> ArtifactLineageResponse:
        """Build the input-dependency graph for an already-validated artifact.

        BFS over ``input_versions`` bounded by ``max_depth``; external inputs become leaf
        nodes. The caller has already checked tenant access and readiness. *published* is
        for what a stranger reads: each input that is a small JSON value carries it
        (``value_json``), and a private mount's address is left out.
        """
        artifact_uri = f"strata://artifact/{artifact_id}@v={version}"
        nodes: dict[str, LineageNode] = {}
        edges: list[LineageEdge] = []
        visited: set[str] = set()
        read_at: dict[str, str] = {}  # each external input's version, as first met
        queue: list[tuple[str, str, int, int]] = []  # (uri, artifact_id, version, depth)

        root_meta = _build_metadata(artifact.transform_spec)
        nodes[artifact_uri] = LineageNode(
            uri=artifact_uri,
            artifact_id=artifact_id,
            version=version,
            type="artifact",
            transform_ref=_transform_ref(artifact.transform_spec),
            created_at=artifact.created_at,
            principal=artifact.principal,
            build_env=root_meta.build_env,
            build_duration_ms=root_meta.build_duration_ms,
            env_hash=root_meta.env_hash,
            source=root_meta.source,
            content_sha256=artifact.content_sha256,
            snapshot_at=root_meta.snapshot_at,
            snapshot_valid_until=root_meta.snapshot_valid_until,
        )
        visited.add(artifact_uri)

        direct_inputs: list[str] = []
        for input_uri, input_version in _load_input_versions(artifact.input_versions).items():
            direct_inputs.append(input_uri)
            resolved_input = _input_version_to_artifact_ref(input_uri, input_version)
            edge_from_uri = resolved_input[0] if resolved_input is not None else input_uri
            edges.append(
                LineageEdge(
                    from_uri=edge_from_uri,
                    to_uri=artifact_uri,
                    input_version=input_version,
                )
            )

            if resolved_input is not None:
                resolved_uri, inp_artifact_id, inp_version = resolved_input
                queue.append((resolved_uri, inp_artifact_id, inp_version, 1))
            elif input_uri not in visited:
                visited.add(input_uri)
                read_at[input_uri] = input_version
                nodes[input_uri] = _leaf_node(input_uri, input_version, root_meta)

        # BFS over transitive dependencies.
        max_depth_reached = 0
        while queue:
            uri, art_id, art_ver, depth = queue.pop(0)

            if depth > max_depth:
                continue
            max_depth_reached = max(max_depth_reached, depth)

            node_uri = f"strata://artifact/{art_id}@v={art_ver}"
            if node_uri in visited:
                continue
            visited.add(node_uri)

            input_artifact = store.get_artifact(art_id, art_ver)
            # Superseded versions are still readable by id and version and stay in published
            # chains, so they count as steps rather than unknowns.
            if (
                input_artifact is None
                or input_artifact.state not in ("ready", "superseded")
                or (
                    tenant_filter is not None
                    and input_artifact.tenant is not None
                    and input_artifact.tenant != tenant_filter
                )
            ):
                # Bare node: missing, not ready, or another tenant's.
                nodes[node_uri] = LineageNode(
                    uri=node_uri,
                    artifact_id=art_id,
                    version=art_ver,
                    type="artifact",
                )
                continue

            input_meta = _build_metadata(input_artifact.transform_spec)
            nodes[node_uri] = LineageNode(
                uri=node_uri,
                artifact_id=art_id,
                version=art_ver,
                type="artifact",
                transform_ref=_transform_ref(input_artifact.transform_spec),
                created_at=input_artifact.created_at,
                principal=input_artifact.principal,
                build_env=input_meta.build_env,
                build_duration_ms=input_meta.build_duration_ms,
                env_hash=input_meta.env_hash,
                source=input_meta.source,
                content_sha256=input_artifact.content_sha256,
                snapshot_at=input_meta.snapshot_at,
                snapshot_valid_until=input_meta.snapshot_valid_until,
                value_json=_small_value(store, input_artifact, input_meta) if published else None,
            )

            for inp_uri, inp_version in _load_input_versions(input_artifact.input_versions).items():
                resolved_input = _input_version_to_artifact_ref(inp_uri, inp_version)
                edge_from_uri = resolved_input[0] if resolved_input is not None else inp_uri
                edges.append(
                    LineageEdge(
                        from_uri=edge_from_uri,
                        to_uri=node_uri,
                        input_version=inp_version,
                    )
                )

                if resolved_input is not None:
                    resolved_uri, nested_id, nested_ver = resolved_input
                    queue.append((resolved_uri, nested_id, nested_ver, depth + 1))
                elif inp_uri not in visited:
                    visited.add(inp_uri)
                    read_at[inp_uri] = inp_version
                    nodes[inp_uri] = _leaf_node(inp_uri, inp_version, input_meta)
                elif inp_uri in read_at:
                    _merge_reader(nodes[inp_uri], read_at[inp_uri], inp_version, input_meta)

        lineage = ArtifactLineageResponse(
            artifact_uri=artifact_uri,
            artifact_id=artifact_id,
            version=version,
            nodes=list(nodes.values()),
            edges=edges,
            depth=max_depth_reached,
            direct_inputs=direct_inputs,
        )
        return _without_private_addresses(lineage) if published else lineage

    def build_dependents(
        self,
        store: ArtifactStore,
        *,
        artifact_id: str,
        version: int,
        tenant_filter: str | None,
        limit: int,
    ) -> ArtifactDependentsResponse:
        """List direct (one-hop) dependents of an artifact, in store order.

        The caller has already checked existence, readiness and tenant.
        ``total_count`` counts all dependents; the list is capped at ``limit``.
        """
        dependent_results = store.find_dependents(artifact_id, version, tenant=tenant_filter)

        dependents = [
            DependentInfo(
                artifact_uri=f"strata://artifact/{dep_artifact.id}@v={dep_artifact.version}",
                artifact_id=dep_artifact.id,
                version=dep_artifact.version,
                name=store.get_name_for_artifact(
                    dep_artifact.id, dep_artifact.version, tenant=tenant_filter
                ),
                transform_ref=_transform_ref(dep_artifact.transform_spec),
                created_at=dep_artifact.created_at,
                input_version=input_version,
            )
            for dep_artifact, input_version in dependent_results[:limit]
        ]

        return ArtifactDependentsResponse(
            artifact_uri=f"strata://artifact/{artifact_id}@v={version}",
            artifact_id=artifact_id,
            version=version,
            dependents=dependents,
            total_count=len(dependent_results),
        )


artifact_service = ArtifactService()
