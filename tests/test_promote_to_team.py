"""Sharing a result with the team on purpose, rather than every consumed intermediate.

On a personal server, offering everything to the team cache puts every intermediate a researcher
computed in the team's store whether or not they meant to share it.
"""

from __future__ import annotations

import argparse
import asyncio
import io
import json
from dataclasses import replace
from pathlib import Path

import httpx
import pytest
from vestigo.store import ArtifactStore

from strata.artifact.transfer import PROMOTION_TAG, RemoteStore, promote_artifact
from strata.notebook.artifact_integration import NotebookArtifactManager


@pytest.fixture
def team_dir(tmp_path):
    return tmp_path / "team"


@pytest.fixture
def team_store(tmp_path, team_dir):
    """A real server standing in for the team's shared store."""
    from tests.conftest import run_server_with_context

    with run_server_with_context(tmp_path / "cache", team_dir, "personal") as ctx:
        yield ctx.base_url


@pytest.fixture
def chain(tmp_path):
    """A two-cell notebook: an upstream, and a figure that consumes it."""
    return _store_chain(tmp_path)


def _store_chain(tmp_path):
    manager = NotebookArtifactManager("nb", artifact_dir=tmp_path / "notebook")
    upstream = manager.store_cell_output(
        cell_id="c1",
        variable_name="rows",
        blob_data=b"[1]",
        content_type="json/object",
        provenance_hash="a1" * 32,
        input_versions={},
        source="rows = [1]",
    )
    ref = f"{upstream.id}@v={upstream.version}"
    figure = manager.store_cell_output(
        cell_id="c2",
        variable_name="model",
        blob_data=b"MODEL",
        content_type="pickle/object",
        provenance_hash="b2" * 32,
        input_versions={f"strata://artifact/{ref}": ref},
        source="model = fit(rows)",
    )
    return {"dir": tmp_path / "notebook", "upstream": upstream, "figure": figure}


def _promote(chain, url, **overrides):
    from strata.artifact.cli import cmd_promote

    args = {
        "ref": chain["figure"].id,
        "artifact_dir": str(chain["dir"]),
        "to_url": url,
        "name": "taxi/model",
        "alias": None,
        "tag": None,
        "header": None,
        "format": "human",
        "tenant": None,
        "max_depth": 10,
    }
    args.update(overrides)
    return cmd_promote(argparse.Namespace(**args))


class TestIntoACentralStore:
    """Promotion into a service-mode store behind a trusted proxy.

    The listener injects the organization's tenant and the member's identity.
    """

    PROXY_TOKEN = "listener-token"

    @pytest.fixture
    def central(self, tmp_path):
        from tests.conftest import run_server_with_context

        artifact_dir = tmp_path / "central"
        with run_server_with_context(
            tmp_path / "central-cache",
            artifact_dir,
            "service",
            auth_mode="trusted_proxy",
            proxy_token=self.PROXY_TOKEN,
            multi_tenant_enabled=True,
            service_writes_enabled=True,
            hide_forbidden_as_not_found=True,
        ) as ctx:
            yield ctx.base_url, artifact_dir

    def _listener(self, tenant: str, scopes: str = "artifacts:write") -> list[str]:
        return [
            f"X-Strata-Proxy-Token: {self.PROXY_TOKEN}",
            f"X-Tenant-ID: {tenant}",
            "X-Strata-Principal: alice",
            f"X-Strata-Scopes: {scopes}",
        ]

    def test_the_chain_lands_under_the_organizations_tenant(self, central, chain):
        base, artifact_dir = central

        assert _promote(chain, base, header=self._listener("org1")) == 0

        store = ArtifactStore(artifact_dir)
        for key in ("upstream", "figure"):
            landed = store.get_artifact(chain[key].id, chain[key].version)
            assert landed is not None, key
            assert landed.tenant == "org1", key

        mine = httpx.get(
            f"{base}/v1/names/taxi/model",
            headers=dict(h.split(": ", 1) for h in self._listener("org1")),
            timeout=10,
        )
        theirs = httpx.get(
            f"{base}/v1/names/taxi/model",
            headers=dict(h.split(": ", 1) for h in self._listener("org2")),
            timeout=10,
        )
        assert mine.status_code == 200
        assert theirs.status_code == 404

    def test_each_step_keeps_the_member_who_computed_it(self, central, tmp_path):
        """Bob ran the cells on a shared server; Alice promoting them does not make them hers."""
        from strata.auth.principal import principal_context
        from strata.types import Principal

        with principal_context(Principal(id="bob")):
            bobs = _store_chain(tmp_path)
        base, artifact_dir = central

        assert _promote(bobs, base, header=self._listener("org1")) == 0

        store = ArtifactStore(artifact_dir)
        for key in ("upstream", "figure"):
            assert bobs[key].principal == "bob", key
            landed = store.get_artifact(bobs[key].id, bobs[key].version)
            assert landed is not None, key
            assert landed.principal == "bob", key

    def test_a_member_without_the_write_scope_promotes_nothing(self, central, chain):
        base, artifact_dir = central

        assert _promote(chain, base, header=self._listener("org1", "artifacts:read")) != 0
        assert ArtifactStore(artifact_dir).get_artifact(chain["figure"].id, 1) is None


class TestPromote:
    def test_the_chain_travels_past_a_superseded_step(self, team_store, team_dir, tmp_path):
        """A rerun cell supersedes a version a downstream result still names.

        The lineage walk must continue past it, or everything upstream of the rerun stays behind.
        """
        manager = NotebookArtifactManager("nb", artifact_dir=tmp_path / "notebook")
        refs = []
        for i, source in enumerate(["a = 1", "b = a", "model = fit(b)"]):
            inputs = {f"strata://artifact/{refs[-1]}": refs[-1]} if refs else {}
            out = manager.store_cell_output(
                cell_id=f"c{i}",
                variable_name=f"v{i}",
                blob_data=source.encode(),
                content_type="json/object",
                provenance_hash=f"{i}" * 64,
                input_versions=inputs,
                source=source,
            )
            refs.append(f"{out.id}@v={out.version}")
        (first, middle, last) = [r.split("@v=") for r in refs]
        local = ArtifactStore(tmp_path / "notebook")
        conn = local._get_connection()
        conn.execute(
            "UPDATE artifact_versions SET state = 'superseded' WHERE id = ? AND version = ?",
            (middle[0], int(middle[1])),
        )
        conn.commit()
        conn.close()

        chain = {"dir": tmp_path / "notebook", "figure": local.get_artifact(last[0], int(last[1]))}
        assert _promote(chain, team_store) == 0

        team = ArtifactStore(team_dir)
        assert team.get_artifact(middle[0], int(middle[1])) is not None
        assert team.get_artifact(first[0], int(first[1])) is not None

    def test_the_artifact_arrives_under_its_name(self, team_store, team_dir, chain):
        assert _promote(chain, team_store) == 0

        response = httpx.get(f"{team_store}/v1/names/taxi/model", timeout=10)
        assert response.status_code == 200

    def test_the_whole_chain_travels(self, team_store, team_dir, chain):
        """Not just the artifact: each ancestor is a provenance hit for the next person."""
        _promote(chain, team_store)

        store = ArtifactStore(team_dir)
        assert store.get_artifact(chain["upstream"].id, chain["upstream"].version) is not None
        assert store.get_artifact(chain["figure"].id, chain["figure"].version) is not None

    def test_an_ancestor_becomes_a_cache_hit(self, team_store, team_dir, chain):
        """A colleague computing the same upstream finds it by provenance hash."""
        _promote(chain, team_store)

        store = ArtifactStore(team_dir)
        found = store.find_by_provenance("a1" * 32)

        assert found is not None
        assert found.state == "ready"

    def test_lineage_resolves_on_the_far_side(self, team_store, team_dir, chain):
        from strata.services.artifact import ArtifactService

        _promote(chain, team_store)

        store = ArtifactStore(team_dir)
        promoted = store.get_artifact(chain["figure"].id, chain["figure"].version)
        lineage = ArtifactService().build_lineage(
            store,
            artifact=promoted,
            artifact_id=promoted.id,
            version=promoted.version,
            tenant_filter=None,
            max_depth=10,
        )

        artifacts = [n for n in lineage.nodes if n.type == "artifact"]
        assert [n.artifact_id for n in artifacts] == [
            chain["figure"].id,
            chain["upstream"].id,
        ]

        # Every node resolves to a row this store holds. The builder makes a node out of
        # a recorded *edge*, so the list above passes even when an ancestor never arrived.
        for node in artifacts:
            assert store.get_artifact(node.artifact_id, node.version) is not None, (
                f"lineage names {node.artifact_id}@v={node.version}, "
                f"which is not in the store it points at"
            )

    def test_it_mints_no_public_link(self, team_store, team_dir, chain):
        """Promoting is not publishing; a team name is not a public URL."""
        _promote(chain, team_store)

        assert ArtifactStore(team_dir).list_publications() == []

    def test_tags_are_set(self, team_store, team_dir, chain):
        _promote(chain, team_store, tag=["stage=candidate", "owner=fli"])

        store = ArtifactStore(team_dir)
        tags = store.get_tags(chain["figure"].id, chain["figure"].version)

        assert tags.get("stage") == "candidate"
        assert tags.get("owner") == "fli"

    def test_json_reports_what_landed(self, team_store, team_dir, chain, capsys):
        assert _promote(chain, team_store, format="json") == 0

        payload = json.loads(capsys.readouterr().out)
        assert payload["name"] == "taxi/model"
        assert payload["copied"] == 2
        assert payload["alias_pending"] is False


class TestAHitSaysWhichPromotionItCameFrom:
    """A team-cache hit on a promoted chain says which promotion put it there."""

    def test_everything_the_promotion_wrote_is_stamped(self, team_store, team_dir, chain):
        _promote(chain, team_store)

        store = ArtifactStore(team_dir)
        for key in ("upstream", "figure"):
            tags = store.get_tags(chain[key].id, chain[key].version)
            assert tags.get("nb_promotion") == "taxi/model", key

    def test_a_row_the_store_already_held_is_not_claimed(self, team_store, team_dir, chain):
        """A row that arrived some other way is not restamped as this promotion's."""
        from strata.artifact.transfer import RemoteStore

        manager = NotebookArtifactManager("nb", artifact_dir=chain["dir"])
        upstream = chain["upstream"]
        RemoteStore(team_store).import_artifact(
            upstream, manager.load_artifact_data(upstream.id, upstream.version)
        )

        _promote(chain, team_store)

        store = ArtifactStore(team_dir)
        assert "nb_promotion" not in store.get_tags(upstream.id, upstream.version)
        figure = chain["figure"]
        assert store.get_tags(figure.id, figure.version).get("nb_promotion") == "taxi/model"

    def test_the_stamp_is_not_shown_as_a_tag(self, team_store, chain):
        """It records how an artifact arrived, not something anyone set."""
        _promote(chain, team_store)

        summary = httpx.get(f"{team_store}/v1/registry/summary", timeout=10).json()

        row = next(r for r in summary["names"] if r["name"] == "taxi/model")
        assert "nb_promotion" not in row["tags"]

    def test_a_pull_reports_the_promotion(self, team_store, tmp_path):
        from vestigo.provenance import derive_subkey

        from strata.artifact.transfer import RemoteStore, promote_artifact
        from strata.notebook.team_store import TeamStore, pull_cell_outputs

        cell_provenance = "e5" * 32
        mine = NotebookArtifactManager("nb", artifact_dir=tmp_path / "mine")
        rows = mine.store_cell_output(
            cell_id="c1",
            variable_name="rows",
            blob_data=b"[1, 2]",
            content_type="json/object",
            provenance_hash=derive_subkey(cell_provenance, "rows"),
            input_versions={},
            source="rows = [1, 2]",
        )
        promote_artifact(mine.artifact_store, RemoteStore(team_store), rows, name="taxi/rows")

        theirs = NotebookArtifactManager("nb", artifact_dir=tmp_path / "theirs")

        async def _pull():
            store = TeamStore(team_store)
            try:
                return await pull_cell_outputs(
                    store,
                    theirs,
                    cell_id="c1",
                    provenance_hash=cell_provenance,
                    consumed_vars={"rows"},
                )
            finally:
                await store.aclose()

        pull = asyncio.run(_pull())

        assert pull is not None
        assert pull.promotion == "taxi/rows"

    def test_a_result_offered_by_a_cache_publish_names_no_promotion(self, team_store, tmp_path):
        from vestigo.provenance import derive_subkey

        from strata.notebook.team_store import TeamStore, pull_cell_outputs

        cell_provenance = "f6" * 32
        theirs = NotebookArtifactManager("nb", artifact_dir=tmp_path / "theirs")

        async def _publish_then_pull():
            store = TeamStore(team_store)
            try:
                assert await store.publish(
                    derive_subkey(cell_provenance, "rows"), b"[3]", content_type="json/object"
                )
                return await pull_cell_outputs(
                    store,
                    theirs,
                    cell_id="c1",
                    provenance_hash=cell_provenance,
                    consumed_vars={"rows"},
                )
            finally:
                await store.aclose()

        pull = asyncio.run(_publish_then_pull())

        assert pull is not None
        assert pull.promotion is None


class TestPromotionAfterAPartialFailure:
    """Promotion that fails part-way, and promotion onto a colleague's row."""

    def test_a_refused_name_still_leaves_the_chain_stamped(self, team_store, team_dir, chain):
        """The retry finds every row present and writes nothing, so stamps land before naming."""
        from strata.artifact.transfer import RemoteStore

        real = RemoteStore.set_name
        calls = []

        def _refuse_once(self, name, artifact_id, version):
            calls.append(name)
            if len(calls) == 1:
                raise RuntimeError("The store refused to set the name")
            return real(self, name, artifact_id, version)

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(RemoteStore, "set_name", _refuse_once)
            assert _promote(chain, team_store) != 0
            assert _promote(chain, team_store) == 0

        store = ArtifactStore(team_dir)
        for key in ("upstream", "figure"):
            assert store.get_tags(chain[key].id, chain[key].version).get("nb_promotion") == (
                "taxi/model"
            )

    def test_a_colleagues_cell_stamp_survives_a_promotion_onto_their_row(
        self, team_store, team_dir, chain
    ):
        """Deduplicating onto a colleague's row keeps it on their cell's strip.

        Their own tags stay theirs; other tags still apply.
        """
        from strata.artifact.transfer import RemoteStore, promote_artifact

        manager = NotebookArtifactManager("nb", artifact_dir=chain["dir"])
        figure = chain["figure"]
        remote = RemoteStore(team_store)
        promote_artifact(
            manager.artifact_store, remote, figure, name="their/model", tags={"nb_cell": "theirs"}
        )

        promote_artifact(
            manager.artifact_store,
            remote,
            figure,
            name="taxi/model",
            tags={"nb_cell": "mine", "stage": "candidate"},
        )

        tags = ArtifactStore(team_dir).get_tags(figure.id, figure.version)
        assert tags["nb_cell"] == "theirs"
        assert tags["stage"] == "candidate"


class TestALostStaging:
    def test_the_routes_503_is_the_answer(self, team_store, chain):
        """Only a staging held past its TTL is lost: a second upload would take as long."""
        from strata.artifact.transfer import RemoteStore

        sent = []

        def _put(url, *, content, **kwargs):
            sent.append(content)
            return httpx.Response(503, headers={"Retry-After": "0"}, json={"detail": "lost"})

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(httpx, "put", _put)
            with pytest.raises(RuntimeError, match="HTTP 503: lost"):
                RemoteStore(team_store).import_artifact(chain["upstream"], b"[1]")

        assert sent == [b"[1]"]


class TestTwoImportsOfTheSameBytes:
    """A digest has one staging, which the first import to land releases (#1745)."""

    def test_both_land_when_one_releases_the_staging_the_other_uploaded(
        self, team_store, team_dir, chain
    ):
        from strata.artifact.transfer import RemoteStore

        manager = NotebookArtifactManager("nb", artifact_dir=chain["dir"])
        other = manager.store_cell_output(
            cell_id="c3",
            variable_name="copy",
            blob_data=b"[1]",
            content_type="json/object",
            provenance_hash="c3" * 32,
            input_versions={},
            source="copy = [1]",
        )
        mine = chain["upstream"]
        real_post = httpx.post
        posts = []

        def _post(url, **kwargs):
            posts.append(kwargs.get("json", {}).get("id"))
            if len(posts) == 1:
                # Between this upload and its import, another import of the same bytes
                # uploads, lands and releases the staging.
                RemoteStore(team_store).import_artifact(other, b"[1]")
            return real_post(url, **kwargs)

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(httpx, "post", _post)
            landed = RemoteStore(team_store).import_artifact(mine, b"[1]")

        assert posts == [mine.id, other.id, mine.id]
        team = ArtifactStore(team_dir)
        assert team.read_blob(landed.id, landed.version) == b"[1]"
        assert team.read_blob(other.id, other.version) == b"[1]"

    @pytest.mark.parametrize("from_file", [False, True])
    @pytest.mark.parametrize(("nothing_staged", "tries"), [(True, 3), (False, 1)])
    def test_only_an_import_with_nothing_staged_is_tried_again(
        self, team_store, chain, tmp_path, nothing_staged, tries, from_file
    ):
        """Up to three times; any other 400 is the answer. A file is read again for each
        upload, which the real store checks against its digest."""
        from strata.artifact.transfer import NOTHING_STAGED_HEADER, RemoteStore

        blob: bytes | Path = b"[1]"
        if from_file:
            blob = tmp_path / "rows.json"
            blob.write_bytes(b"[1]")
        posts = []

        def _post(url, **kwargs):
            posts.append(url)
            headers = {NOTHING_STAGED_HEADER: "1"} if nothing_staged else {}
            return httpx.Response(400, headers=headers, json={"detail": "refused"})

        with pytest.MonkeyPatch.context() as mp:
            mp.setattr(httpx, "post", _post)
            with pytest.raises(RuntimeError, match="HTTP 400"):
                RemoteStore(team_store).import_artifact(chain["upstream"], blob)

        assert len(posts) == tries


class TestAStepTwoResultsShare:
    """A trained model is behind every score and figure made from it."""

    @pytest.fixture
    def uploads(self, monkeypatch):
        """The digest of every upload of bytes."""
        sent = []
        put = httpx.put

        def _put(url, **kwargs):
            if "/import/blobs/" in url:
                sent.append(url.rpartition("/")[2])
            return put(url, **kwargs)

        monkeypatch.setattr(httpx, "put", _put)
        return sent

    def test_its_bytes_are_uploaded_once(self, team_store, team_dir, chain, uploads):
        manager = NotebookArtifactManager("nb", artifact_dir=chain["dir"])
        ref = f"{chain['upstream'].id}@v={chain['upstream'].version}"
        score = manager.store_cell_output(
            cell_id="c3",
            variable_name="score",
            blob_data=b"0.9",
            content_type="json/object",
            provenance_hash="c3" * 32,
            input_versions={f"strata://artifact/{ref}": ref},
            source="score = evaluate(rows)",
        )

        assert _promote(chain, team_store) == 0
        assert _promote(chain, team_store, ref=score.id, name="taxi/score") == 0

        assert len(uploads) == len(set(uploads)) == 3
        landed = ArtifactStore(team_dir).get_artifact(score.id, score.version)
        assert landed is not None and landed.input_versions == score.input_versions

    def test_one_the_team_cache_holds_brings_its_source(self, team_store, team_dir, chain):
        """A cache publish of the same bytes has no code to show, so they are sent again."""
        figure = chain["figure"]
        response = httpx.put(
            f"{team_store}/v1/artifacts/by-provenance/{figure.provenance_hash}",
            files={
                "metadata": ("m.json", json.dumps({"content_type": "pickle/object"})),
                "data": ("data", b"MODEL"),
            },
            timeout=10,
        )
        assert response.status_code == 200, response.text

        assert _promote(chain, team_store) == 0

        named = ArtifactStore(team_dir).resolve_name("taxi/model")
        assert named is not None and named.params["source"] == "model = fit(rows)"

    def test_one_the_team_store_lost_the_bytes_of_is_sent_again(self, team_store, team_dir, chain):
        """Held there under another id, which a retry of the promotion then repairs."""
        figure = chain["figure"]
        remote = RemoteStore(team_store)
        remote.import_artifact(replace(figure, id="elsewhere", input_versions=None), b"MODEL")
        theirs = ArtifactStore(team_dir)
        assert theirs.blob_store.delete_blob(*theirs._blob_key("elsewhere", figure.version))

        assert _promote(chain, team_store) == 0

        named = theirs.resolve_name("taxi/model")
        assert named is not None and theirs.read_blob(named.id, named.version) == b"MODEL"

    def test_a_promotion_says_where_the_whole_chain_landed(self, team_store, chain):
        store = ArtifactStore(chain["dir"])
        promotion = promote_artifact(store, RemoteStore(team_store), chain["figure"], name=None)

        refs = {f"{a.id}@v={a.version}" for a in (chain["upstream"], chain["figure"])}
        assert promotion.landed == {ref: ref for ref in refs}

    def test_a_chain_of_more_than_ten_steps_travels_whole(self, team_store, tmp_path):
        """It stopped at the tenth, whose own inputs the team store never got."""
        store = ArtifactStore(tmp_path / "long")
        reads = None
        for n in range(15):
            version = store.create_artifact(f"step{n}", f"{n:064x}", input_versions=reads)
            store.write_blob(f"step{n}", version, b"x%d" % n)
            step = store.finalize_artifact(f"step{n}", version, "{}", 1, 2)
            assert step is not None
            reads = {f"strata://artifact/step{n}@v={version}": f"step{n}@v={version}"}
        promotion = promote_artifact(store, RemoteStore(team_store), step, name=None)

        assert promotion.copied == 15


class TestRefusals:
    def test_an_unreachable_store_is_not_silently_a_success(self, chain):
        """It raises rather than returning 0, so nobody believes they shared something."""
        with pytest.raises((RuntimeError, httpx.HTTPError)):
            _promote(chain, "http://127.0.0.1:1")

    def test_an_unreadable_artifact_is_refused(self, team_store, tmp_path):
        """A half-written blob has a provenance hash like any other."""
        from strata.artifact.cli import cmd_promote

        store = ArtifactStore(tmp_path / "local")
        store.create_artifact("building", "c3" * 32)

        rc = cmd_promote(
            argparse.Namespace(
                ref="building",
                artifact_dir=str(tmp_path / "local"),
                to_url=team_store,
                name="x",
                alias=None,
                tag=None,
                header=None,
                format="human",
                tenant=None,
                max_depth=10,
            )
        )

        assert rc == 1


class TestPublishPolicy:
    """What the cache offers outward, between "everything" and "nothing"."""

    class _Reached(Exception):
        """Raised in place of building a TeamStore: the gate let us through."""

    def _executor(self, policy: str | None, *, enabled: bool = True):
        """A stand-in with just the state the two gates read.

        The gate methods are the real ones, called unbound. Asserting on
        `_team_cache_publish_policy` alone would pass with both gates deleted.
        """
        from types import SimpleNamespace

        config = SimpleNamespace(
            notebook_team_cache_enabled=enabled,
            notebook_remote_store_url="http://store.example",
        )
        if policy is not None:
            config.notebook_team_cache_publish = policy
        return SimpleNamespace(
            _lake_config=lambda: config,
            _ambient_strata_headers=lambda: {},
            session=SimpleNamespace(
                dag=SimpleNamespace(consumed_variables={"c1": {"x"}}),
                environment_attestation_error=lambda: None,
            ),
        )

    def _talks_to_the_store(self, monkeypatch, executor, direction: str) -> bool:
        """Run one gate; report whether it reached the shared store."""
        from strata.notebook import executor as executor_module

        reached = []

        def _sentinel(*_args, **_kwargs):
            reached.append(True)
            raise self._Reached()

        monkeypatch.setattr(executor_module, "TeamStore", _sentinel)
        if direction == "pull":
            call = executor_module.CellExecutor._pull_from_team_store(
                executor,
                cell_id="c1",
                provenance_hash="a" * 64,
                consumed_vars={"x"},
                source_hash="s",
                source="x = 1",
                env_hash="e",
                input_versions={},
            )
        else:
            call = executor_module.CellExecutor._push_to_team_store(
                executor, cell_id="c1", source="x = 1", records_key="a" * 64
            )
        # The push swallows what a store raises, so the record is what tells.
        try:
            asyncio.run(call)
        except self._Reached:
            pass
        return bool(reached)

    @pytest.mark.parametrize(
        "policy,offers,pulls",
        [
            ("all", True, True),
            ("promoted", False, True),
            ("off", False, False),
        ],
    )
    def test_the_policy_decides_each_direction(self, monkeypatch, policy, offers, pulls):
        """`promoted` still pulls work the team already did."""
        assert self._talks_to_the_store(monkeypatch, self._executor(policy), "push") is offers
        assert self._talks_to_the_store(monkeypatch, self._executor(policy), "pull") is pulls

    def test_a_config_without_the_setting_behaves_as_before(self, monkeypatch):
        """A config object without the attribute behaves as if the policy were `all`."""
        assert self._talks_to_the_store(monkeypatch, self._executor(None), "push") is True
        assert self._talks_to_the_store(monkeypatch, self._executor(None), "pull") is True

    def test_the_switch_still_wins_over_the_policy(self, monkeypatch):
        """`all` describes what would be offered if the cache were on at all."""
        executor = self._executor("all", enabled=False)

        assert self._talks_to_the_store(monkeypatch, executor, "push") is False
        assert self._talks_to_the_store(monkeypatch, executor, "pull") is False

    def test_the_default_is_todays_behaviour(self):
        from strata.config import StrataConfig

        assert StrataConfig().notebook_team_cache_publish == "all"


class TestPromoteRoute:
    """``POST /v1/notebooks/{id}/artifacts/{id}/v/{n}/promote``: the CLI's promotion, from the UI.

    The fixture server is the team store and the notebook store is local, as in real use. The route
    is called directly so the running server stays the target, not the caller.
    """

    def _session(self, chain):
        from types import SimpleNamespace

        manager = NotebookArtifactManager("nb", artifact_dir=chain["dir"])
        return SimpleNamespace(get_artifact_manager=lambda: manager)

    def _call(self, chain, url, monkeypatch, **body):
        from strata.notebook.routes import PromoteArtifactRequest, promote_notebook_artifact
        from strata.server import get_state

        monkeypatch.setattr(get_state().config, "notebook_remote_store_url", url)
        # That setting belongs to the notebook's server, but in one process the team
        # store reads the same config and its registry routes would forward every write
        # back to themselves.
        import strata.api.routers.artifacts as artifacts_router
        import strata.api.routers.names as names_router

        monkeypatch.setattr(names_router, "remote_registry", lambda: None)
        monkeypatch.setattr(artifacts_router, "remote_registry", lambda: None)
        artifact_id = body.pop("artifact_id", chain["figure"].id)
        version = body.pop("version", chain["figure"].version)
        payload = {"name": "taxi/model"}
        payload.update(body)
        return asyncio.run(
            promote_notebook_artifact(
                "nb",
                self._session(chain),
                artifact_id,
                version,
                PromoteArtifactRequest(**payload),
            )
        )

    def test_it_promotes_the_chain_and_reports_where_it_landed(
        self, team_store, team_dir, chain, monkeypatch
    ):
        result = self._call(chain, team_store, monkeypatch)

        assert result["name"] == "taxi/model"
        assert result["copied"] == 2
        store = ArtifactStore(team_dir)
        assert store.get_artifact(chain["upstream"].id, chain["upstream"].version) is not None
        assert httpx.get(f"{team_store}/v1/names/taxi/model", timeout=10).status_code == 200

    def test_tags_travel(self, team_store, team_dir, chain, monkeypatch):
        self._call(chain, team_store, monkeypatch, tags={"stage": "candidate"})

        tags = ArtifactStore(team_dir).get_tags(chain["figure"].id, chain["figure"].version)
        assert tags.get("stage") == "candidate"

    def test_without_a_name_the_chain_travels_and_nothing_is_named(
        self, team_store, team_dir, chain, monkeypatch
    ):
        """The chain reaches the store, and nothing is added to the team's registry."""
        result = self._call(chain, team_store, monkeypatch, name=None)

        assert result["name"] is None and result["copied"] == 2
        store = ArtifactStore(team_dir)
        assert store.get_artifact(chain["upstream"].id, chain["upstream"].version) is not None
        assert store.get_artifact(chain["figure"].id, chain["figure"].version) is not None
        assert httpx.get(f"{team_store}/v1/names/taxi/model", timeout=10).status_code == 404
        for step in (chain["upstream"], chain["figure"]):
            assert PROMOTION_TAG not in store.get_tags(step.id, step.version)

    def test_an_alias_without_a_name_is_refused(self, team_store, chain, monkeypatch):
        from fastapi import HTTPException

        with pytest.raises(HTTPException) as caught:
            self._call(chain, team_store, monkeypatch, name=None, alias="champion")

        assert caught.value.status_code == 400
        assert "name" in caught.value.detail

    def test_no_team_store_says_which_setting_is_missing(self, team_store, chain, monkeypatch):
        """A 409 naming the config beats a 500 the UI cannot explain."""
        from fastapi import HTTPException

        with pytest.raises(HTTPException) as caught:
            self._call(chain, None, monkeypatch)

        assert caught.value.status_code == 409
        assert "notebook_remote_store_url" in caught.value.detail

    def test_an_artifact_this_notebook_does_not_hold_is_a_404(self, team_store, chain, monkeypatch):
        """The route reads only this notebook's store.

        The id arrives in the URL, so this keeps a notebook from pushing an id it does not own.
        """
        from fastapi import HTTPException

        with pytest.raises(HTTPException) as caught:
            self._call(chain, team_store, monkeypatch, artifact_id="someone-elses", version=1)

        assert caught.value.status_code == 404

    def test_an_unreachable_store_is_a_bad_gateway(self, team_store, chain, monkeypatch):
        """Not a 500: the notebook server is fine, the team's store is not."""
        from fastapi import HTTPException

        with pytest.raises(HTTPException) as caught:
            self._call(chain, "http://127.0.0.1:1", monkeypatch)

        assert caught.value.status_code == 502


class TestEveryOutputIsOfferedForPromotion:
    """Every stored output can be promoted, not only one a cell ``put(name=...)``.

    ``artifact_uri`` names only one of them, so the frontend needs each output's artifact.
    """

    @pytest.mark.asyncio
    async def test_the_output_frame_names_every_stored_variable(self, monkeypatch):
        from types import SimpleNamespace

        from strata.notebook.executor import CellExecutionResult
        from strata.notebook.ws import _broadcast_execution_result

        uris = {
            "model": "strata://artifact/nb_x_cell_c1_var_model@v=2",
            "scaler": "strata://artifact/nb_x_cell_c1_var_scaler@v=1",
        }
        cell = SimpleNamespace(artifact_uris=uris)
        session = SimpleNamespace(
            notebook_state=SimpleNamespace(get_cell=lambda cid: cell if cid == "c1" else None)
        )
        monkeypatch.setattr(
            "strata.notebook.ws._get_session_manager",
            lambda: SimpleNamespace(get_session=lambda nid: session if nid == "nb1" else None),
        )
        sent: list[dict] = []

        async def _capture(notebook_id, message):
            sent.append(message)

        monkeypatch.setattr("strata.notebook.ws._broadcast_message", _capture)

        result = CellExecutionResult(
            cell_id="c1", success=True, artifact_uri=uris["scaler"], stdout="", stderr=""
        )
        await _broadcast_execution_result("nb1", "c1", result)

        (output,) = [m for m in sent if m["type"] == "cell_output"]
        assert output["payload"]["artifact_uris"] == uris


class TestAmbientPromoteWiring:
    """What reaches a cell so ``strata.promote`` can work.

    The manifest carries the callback URL and input URIs, and both the cold harness and the warm
    pool worker hand them to the client. The pool is the default path.
    """

    def _executor(self, *, remote_store: str | None, server_url: str = "http://nb.local"):
        from types import SimpleNamespace

        config = SimpleNamespace(
            notebook_remote_store_url=remote_store,
            notebook_remote_store_headers={},
            server_url=server_url,
        )
        return SimpleNamespace(
            _lake_config=lambda: config,
            _harness_fields=lambda: {},
            _unserved=lambda: "",
            session=SimpleNamespace(id="sess-1"),
            served=None,
        )

    def test_the_url_points_at_this_server_not_the_team_store(self):
        """Only this server can read the notebook's artifacts, so it does the copying."""
        from strata.notebook.executor import CellExecutor

        url = CellExecutor._ambient_promote_url(self._executor(remote_store="http://store.example"))

        assert url == "http://nb.local/v1/notebooks/sess-1"

    def test_without_a_team_store_there_is_no_callback_at_all(self):
        from strata.notebook.executor import CellExecutor

        assert CellExecutor._ambient_promote_url(self._executor(remote_store=None)) == ""

    def test_the_manifest_carries_it(self, tmp_path):
        """Both consumers read ``strata_promote_url``; this puts it there."""
        from strata.notebook.executor import CellExecutor

        executor = self._executor(remote_store="http://store.example")
        executor._cell_strata_url = lambda: CellExecutor._cell_strata_url(executor)
        executor._ambient_promote_url = lambda: CellExecutor._ambient_promote_url(executor)

        manifest_path = CellExecutor._write_manifest(
            executor,
            "x = 1",
            {"rows": {"uri": "strata://artifact/nb_rows@v=3", "file": "rows.json"}},
            tmp_path,
            {},
            {},
            cell_id="c2",
        )
        manifest = json.loads(manifest_path.read_text())

        assert manifest["strata_promote_url"] == "http://nb.local/v1/notebooks/sess-1"

    def test_the_manifest_carries_no_credential_and_points_at_this_server(self, tmp_path):
        """The cell can read the manifest, so it must not hold the team store's token.

        That token makes X-Strata-Principal believable: a cell holding it could act as anybody.
        """
        from types import SimpleNamespace

        from strata.notebook.executor import CellExecutor

        executor = self._executor(remote_store="http://store.example")
        executor._lake_config = lambda: SimpleNamespace(
            notebook_remote_store_url="http://store.example",
            notebook_remote_store_headers={"X-Strata-Proxy-Token": "s3cret"},
            server_url="http://nb.local",
        )
        executor._cell_strata_url = lambda: CellExecutor._cell_strata_url(executor)
        executor._ambient_promote_url = lambda: CellExecutor._ambient_promote_url(executor)

        manifest_path = CellExecutor._write_manifest(
            executor,
            "x = 1",
            {},
            tmp_path,
            {},
            {},
            cell_id="c2",
        )
        manifest = json.loads(manifest_path.read_text())

        assert "strata_headers" not in manifest
        assert "s3cret" not in manifest_path.read_text()
        assert manifest["strata_url"] == "http://nb.local", "a cell asks this server"

    def test_run_all_points_cells_at_the_same_place_a_single_run_does(self):
        """Structural: the batch spec is built in one place, and fakes of its executor internals
        drift.

        With a team store configured the ambient and local URLs differ, so Run All must use the same
        one a single-cell run does.
        """
        import inspect

        from strata.notebook import run_all

        source = inspect.getsource(run_all._batch_spec)

        assignments = [line.strip() for line in source.splitlines() if '"strata_url":' in line]

        assert assignments == ['"strata_url": executor._cell_strata_url(),'], (
            "run-all would point cells somewhere a single run does not"
        )

    def test_run_all_gives_cells_somewhere_to_promote_to(self):
        """Structural, like the test above: the batch spec must carry the promote URL."""
        import inspect

        from strata.notebook import run_all

        source = inspect.getsource(run_all._batch_spec)

        assignments = [
            line.strip() for line in source.splitlines() if '"strata_promote_url":' in line
        ]

        assert assignments == ['"strata_promote_url": executor._ambient_promote_url(),'], (
            "a cell in Run All has no promote url, so promoting from one raises"
        )

    def test_run_all_resolves_mount_credentials_the_way_a_single_run_does(self):
        """``_prepare_mounts`` fills in the credential resolver before resolving.

        Calling ``_mount_resolver.prepare_mounts`` directly leaves ``credential=lab`` mounts
        unresolvable in Run All.
        """
        import inspect

        from strata.notebook.executor import CellExecutor

        source = inspect.getsource(CellExecutor._mount_batch_cell)

        assert "_mount_resolver.prepare_mounts(" not in source, (
            "run-all resolves mounts without a credential resolver"
        )
        assert "self._prepare_mounts(" in source

    @pytest.mark.parametrize("path", ["harness", "pool_worker"])
    def test_both_execution_paths_hand_it_to_the_client(self, path, monkeypatch):
        import importlib

        module = importlib.import_module(f"strata.notebook.{path}")
        captured: dict = {}

        class _Client:
            def __init__(self, **kwargs):
                captured.update(kwargs)

        monkeypatch.setattr(module._client_mod, "StrataClient", _Client)
        inject = module.inject_client if path == "harness" else module._inject_client
        # The warm worker's client writes its event lines on the protocol stream.
        extra = () if path == "harness" else (io.StringIO(),)
        inject(
            {
                "strata_url": "http://store.example",
                "strata_cell_id": "c2",
                "strata_promote_url": "http://nb.local/v1/notebooks/sess-1",
                "output_dir": ".",
                "inputs": {
                    "rows": {"uri": "strata://artifact/nb_rows@v=3", "file": "rows.json"},
                    "unstored": {"file": "x.pickle"},
                },
            },
            {},
            *extra,
        )

        assert captured["promote_url"] == "http://nb.local/v1/notebooks/sess-1"
        # An input with no artifact behind it (a mount, say) is not promotable
        # and must not appear as though it were.
        assert captured["inputs"] == {"rows": "strata://artifact/nb_rows@v=3"}
