"""RO-Crate / JSON-LD description of a published artifact and its chain.

One builder feeds both the deposited RO-Crate 1.1 bundle and the schema.org JSON-LD
inlined on the hosted page, so the machine-readable account cannot drift from the page.

Mapping:

- The published artifact is the payload: a ``File`` with its digest. A bundle's Parquet
  copy is a second ``File`` with its own digest.
- Every upstream step is a ``CreativeWork``, not a ``File``: its bytes are not in the
  crate, and listing it as a present file would be a lie a validator cannot catch. A
  setting small enough to show (``LineageNode.value_json``) is also a
  ``PropertyValue`` whose ``value`` is that setting.
- Each execution is a ``CreateAction`` (``instrument`` = cell source as
  ``SoftwareSourceCode``, ``object`` = inputs, ``result`` = output), the shape PROV-O
  and RO-Crate both expect.
"""

from __future__ import annotations

import datetime
import json

from strata.url_safety import web_url_or_none

# The crate context plus one local term. ``sha256`` is not defined in RO-Crate
# 1.1, and JSON-LD expansion discards undefined terms, so without it the
# integrity digest would vanish from the RDF.
_CONTEXT = [
    "https://w3id.org/ro/crate/1.1/context",
    {"sha256": "http://pending.schema.org/sha256"},
]
_PROFILE = "https://w3id.org/ro/crate/1.1"


def _iso(ts: float | None) -> str | None:
    if not ts:
        return None
    return datetime.datetime.fromtimestamp(ts, datetime.UTC).isoformat()


def _prune(entity: dict) -> dict:
    """Drop empty values.

    An absent field says "not recorded"; a null would falsely claim it was recorded as nothing.
    """
    return {k: v for k, v in entity.items() if v not in (None, "", [], {})}


def _doi_url(doi: str) -> str:
    """The DOI as an IRI: a suffix may hold characters one does not (``<``, ``#``)."""
    from urllib.parse import quote

    return f"https://doi.org/{quote(doi, safe='/:;()')}"


def _dataset_of(node) -> dict:
    """The dataset a fetched file is from: what holds it, or what the URL itself is."""
    if not node.doi:
        return {}
    dataset = _doi_url(node.doi)
    return {"identifier": dataset} if node.uri == dataset else {"isPartOf": {"@id": dataset}}


def _fragment(value: str) -> str:
    """Percent-encode a value for use in a fragment identifier.

    Author names are free-form (``"F. Li"`` has a space, illegal in an IRI); a strict RDF
    processor would silently drop the node.
    """
    from urllib.parse import quote

    return quote(value, safe="")


def _source_id(node) -> str:
    return f"#source-{_fragment(f'{node.artifact_id}@v={node.version}')}"


def _action_id(node) -> str:
    return f"#action-{_fragment(f'{node.artifact_id}@v={node.version}')}"


def _agent_id(name: str) -> str:
    return f"#agent-{_fragment(name)}"


def orcid_url(orcid: str) -> str:
    """An ORCID as its canonical URL, whether it was given bare or as a link."""
    bare = orcid.strip()
    for prefix in ("https://orcid.org/", "http://orcid.org/", "orcid.org/"):
        bare = bare.removeprefix(prefix)
    return f"https://orcid.org/{bare}"


def _credited(publication) -> list[dict]:
    """Declared authors a node can name: those with a name or an ORCID."""
    return [a for a in publication.authors if a.get("name", "").strip() or a.get("orcid")]


def _author_id(author: dict) -> str:
    # An ORCID ``@id`` lets two crates say they name the same researcher.
    return orcid_url(author["orcid"]) if author.get("orcid") else _agent_id(author["name"])


def build_crate(
    *,
    publication,
    artifact,
    lineage,
    content_type: str,
    payload_id: str,
    include_descriptor: bool,
    companions: list[dict[str, str]] | None = None,
) -> dict:
    """Build the RO-Crate graph.

    ``payload_id`` addresses the payload: a filename inside a bundle, or the absolute ``/data``
    URL for the hosted page. ``include_descriptor`` adds the ``ro-crate-metadata.json``
    self-description a deposited crate must carry. ``companions`` are other renderings of the
    payload shipped beside it (``{file, content_type, sha256}``, as in ``manifest.json``).
    """
    companions = companions or []
    graph: list[dict] = []

    if include_descriptor:
        graph.append(
            {
                "@id": "ro-crate-metadata.json",
                "@type": "CreativeWork",
                "conformsTo": {"@id": _PROFILE},
                "about": {"@id": "./"},
            }
        )

    root_id = f"{artifact.id}@v={artifact.version}"
    steps = [
        node for node in lineage.nodes if node.type == "artifact" and node.artifact_id is not None
    ]
    # Match (id, version), not id: one id can appear at two versions in a graph
    # (a stale re-run, a loop carry), and id-only matching would drop a real
    # ancestor yet still map it onto the payload.
    upstream = [
        node
        for node in steps
        if (node.artifact_id, node.version) != (artifact.id, artifact.version)
    ]

    graph.append(
        _prune(
            {
                "@id": "./",
                "@type": "Dataset",
                "name": publication.title or root_id,
                "description": (
                    "A Strata artifact published with the code, inputs and "
                    "environment recorded when it was produced."
                ),
                "datePublished": _iso(publication.published_at),
                # A repository indexes on the DOI, so the root carries it as a
                # resolvable URL.
                "identifier": _identifier_of(publication),
                # Author order carries meaning. ``published_by`` is the fallback
                # for publications made before authors existed.
                "author": _authors_of(publication),
                "hasPart": [{"@id": payload_id}, *({"@id": c["file"]} for c in companions)],
                "mainEntity": {"@id": payload_id},
                "mentions": [{"@id": _action_id(node)} for node in steps],
            }
        )
    )

    graph.append(
        _prune(
            {
                "@id": payload_id,
                "@type": "File",
                "name": root_id,
                "encodingFormat": content_type,
                "contentSize": str(artifact.byte_size) if artifact.byte_size else None,
                "sha256": publication.content_sha256,
                "dateCreated": _iso(artifact.created_at),
            }
        )
    )

    for companion in companions:
        graph.append(
            {
                "@id": companion["file"],
                "@type": "File",
                "name": f"{root_id} ({companion['file']})",
                "encodingFormat": companion["content_type"],
                "sha256": companion["sha256"],
                "description": companion.get("description")
                or f"The same rows as {payload_id}, in another format.",
            }
        )

    for node in upstream:
        entity = _prune(
            {
                "@id": f"{node.artifact_id}@v={node.version}",
                # Not a File: these bytes are described, never shipped.
                "@type": "CreativeWork",
                "name": f"{node.artifact_id}@v={node.version}",
                "dateCreated": _iso(node.created_at),
            }
        )
        if node.value_json is not None:
            # After the prune, which drops "" and []. A list or object goes as its JSON
            # text: as JSON-LD, an object would be read as a node and its keys as terms.
            value = json.loads(node.value_json)
            entity["@type"] = ["CreativeWork", "PropertyValue"]
            entity["value"] = value if not isinstance(value, list | dict) else node.value_json
        graph.append(entity)

    # Table inputs and unresolved leaves are referenced by ``_inputs_for``, so
    # they need nodes or the @id dangles. Datasets, not Files: a table lives in
    # a lake, not in this crate.
    # A URL that is its own dataset's DOI is one entity: the file.
    datasets = dict.fromkeys(_doi_url(n.doi) for n in lineage.nodes if n.doi)
    for node in lineage.nodes:
        datasets.pop(node.uri, None)
    graph.extend({"@id": doi, "@type": "Dataset", "identifier": doi} for doi in datasets)
    for node in lineage.nodes:
        if node.type == "fetch":
            # A web data entity is a File whose @id is its URL (RO-Crate 1.1
            # allows this outside the crate). The digest is what was read, not
            # what the URL serves now.
            graph.append(
                _prune(
                    {
                        "@id": node.uri,
                        "@type": "File",
                        "name": node.uri,
                        "sha256": node.content_sha256,
                        "description": "Bytes read from this URL when the step ran.",
                        # RO-Crate's term for when a web data entity was retrieved.
                        "sdDatePublished": _iso(node.created_at),
                        **_dataset_of(node),
                    }
                )
            )
        elif node.type != "artifact":
            graph.append(
                _prune(
                    {
                        "@id": node.uri,
                        "@type": "Dataset",
                        "name": node.uri,
                        "description": "An input read from outside this store.",
                        **_dataset_of(node),
                    }
                )
            )

    # Keyed by node id: a step's principal named like a declared author is that author,
    # so the graph holds one Person per id.
    by_name = {a["name"]: _author_id(a) for a in _credited(publication) if a.get("name")}
    agents: dict[str, dict] = {}
    referenced: set[str] = set()
    for node in steps:
        step_id = f"{node.artifact_id}@v={node.version}"
        produced = payload_id if node.artifact_id == artifact.id else step_id
        inputs = _inputs_for(node, lineage, artifact, payload_id)
        referenced.update(inputs)
        agent_id = (
            by_name.get(node.principal, _agent_id(node.principal)) if node.principal else None
        )

        if node.source:
            graph.append(
                {
                    "@id": _source_id(node),
                    "@type": "SoftwareSourceCode",
                    "name": f"Source of {step_id}",
                    "programmingLanguage": "Python",
                    "text": node.source,
                }
            )

        if agent_id is not None:
            agents.setdefault(
                agent_id, {"@id": agent_id, "@type": "Person", "name": node.principal}
            )

        graph.append(
            _prune(
                {
                    "@id": _action_id(node),
                    "@type": "CreateAction",
                    "name": f"Computation of {step_id}",
                    "endTime": _iso(node.created_at),
                    "instrument": ({"@id": _source_id(node)} if node.source else None),
                    "object": [{"@id": ref} for ref in inputs],
                    "result": {"@id": produced},
                    "agent": ({"@id": agent_id} if agent_id else None),
                    # Where these bytes were made, not a claim they'd be made
                    # again there.
                    "description": (f"Ran under {node.build_env}" if node.build_env else None),
                }
            )
        )

    for author in _credited(publication):
        node_id = _author_id(author)
        # Over a step's entry for the same person: the author carries the affiliation.
        agents[node_id] = _prune(
            {
                **agents.get(node_id, {}),
                "@id": node_id,
                "@type": "Person",
                "name": author.get("name"),
                "affiliation": author.get("affiliation"),
            }
        )
    if publication.published_by and not _credited(publication):
        node_id = _agent_id(publication.published_by)
        agents.setdefault(
            node_id, {"@id": node_id, "@type": "Person", "name": publication.published_by}
        )
    graph.extend(agents.values())

    # The deepest step's inputs lie past the lineage depth limit, so nothing above
    # describes them; a stub keeps the reference from dangling.
    described = {entity["@id"] for entity in graph}
    for ref in sorted(referenced - described):
        graph.append(
            {
                "@id": ref,
                "@type": "CreativeWork",
                "name": ref,
                "description": "An earlier input; the recorded chain stops before it.",
            }
        )

    return {"@context": _CONTEXT, "@graph": graph}


def _identifier_of(publication) -> str | None:
    """The publication's resolvable identifier, preferring a DOI.

    ``None`` when it has none, so ``_prune`` drops it rather than emitting an empty identifier.
    """
    by_scheme = {entry["scheme"]: entry["value"] for entry in publication.external_ids}
    for scheme, template in (
        ("doi", "https://doi.org/{}"),
        ("arxiv", "https://arxiv.org/abs/{}"),
        ("zenodo", "https://zenodo.org/record/{}"),
        ("url", "{}"),
    ):
        value = by_scheme.get(scheme)
        if value:
            # A stored identifier is whatever was written; only a web URL is
            # emitted.
            url = web_url_or_none(value) or web_url_or_none(template.format(value))
            if url:
                return url
    return None


def _authors_of(publication):
    """Root-dataset authors: the declared ones, else whoever made the grant."""
    credited = _credited(publication)
    if credited:
        # dict.fromkeys: one entry per person, in the declared order.
        return [{"@id": node_id} for node_id in dict.fromkeys(map(_author_id, credited))]
    if publication.published_by:
        return {"@id": _agent_id(publication.published_by)}
    return None


def _inputs_for(node, lineage, artifact, payload_id: str) -> list[str]:
    """The ids this step consumed, as they appear elsewhere in the graph."""
    consumed = [edge.from_uri for edge in lineage.edges if edge.to_uri == node.uri]
    by_uri = {other.uri: other for other in lineage.nodes}

    ids: list[str] = []
    for uri in consumed:
        source = by_uri.get(uri)
        if source is None and uri.startswith("strata://artifact/"):
            # An ancestor past the depth limit: named as the steps that are described.
            ids.append(uri.removeprefix("strata://artifact/"))
            continue
        if source is None or source.artifact_id is None:
            # A table or unresolved input: its URI is the only handle, and the
            # input must not drop out of the record.
            ids.append(uri)
            continue
        if source.artifact_id == artifact.id:
            ids.append(payload_id)
        else:
            ids.append(f"{source.artifact_id}@v={source.version}")
    return ids
