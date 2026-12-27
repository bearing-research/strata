"""Pins, and garbage collection a platform can run on a shared store.

Pins hold chains the store has no other reason to keep (a snapshot that must stay restorable); the
sweep runs in service mode and on a timer.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from vestigo.provenance import TransformSpec
from vestigo.store import ArtifactStore


@pytest.fixture
def store(tmp_path: Path) -> ArtifactStore:
    return ArtifactStore(tmp_path / "artifacts")


def _version(store, artifact_id: str, payload: bytes, inputs: dict | None = None, tenant=None):
    version = store.create_artifact(
        artifact_id,
        hashlib.sha256(artifact_id.encode() + payload).hexdigest(),
        input_versions=inputs,
        tenant=tenant,
    )
    with store.open_blob_writer(artifact_id, version) as writer:
        writer.write(payload)
    store.finalize_artifact(
        artifact_id, version, schema_json="", row_count=0, byte_size=len(payload)
    )
    return version


def _superseded_chain(store, tenant=None):
    """rows@v1 feeds figure@v1; both then gain a newer version, so neither is
    named, published or latest: exactly what a sweep collects."""
    rows = _version(store, "rows", b"[1]", tenant=tenant)
    ref = f"rows@v={rows}"
    figure = _version(
        store, "figure", b"PNG", inputs={f"strata://artifact/{ref}": ref}, tenant=tenant
    )
    _version(store, "rows", b"[1, 2]", tenant=tenant)
    _version(store, "figure", b"PNG2", tenant=tenant)
    return rows, figure


@pytest.fixture
def service(monkeypatch, tmp_path):
    """The real app over a service-mode, trusted-proxy server."""
    from vestigo.store import get_artifact_store, reset_artifact_store

    import strata.server as server_module
    from strata.config import StrataConfig
    from strata.server import ServerState, app

    artifact_dir = tmp_path / "service-artifacts"
    config = StrataConfig(
        deployment_mode="service",
        auth_mode="trusted_proxy",
        proxy_token="sekrit",
        artifact_dir=artifact_dir,
        cache_dir=tmp_path / "cache",
    )
    reset_artifact_store()
    monkeypatch.setattr(server_module, "_state", ServerState(config))
    store = get_artifact_store(artifact_dir)
    yield TestClient(app), store
    reset_artifact_store()


def _as(principal: str, tenant: str, scopes: str) -> dict[str, str]:
    return {
        "X-Strata-Proxy-Token": "sekrit",
        "X-Strata-Principal": principal,
        "X-Strata-Tenant": tenant,
        "X-Tenant-ID": tenant,
        "X-Strata-Scopes": scopes,
    }


class TestTheRoutesInServiceMode:
    def test_gc_needs_admin_and_is_scoped_to_the_callers_tenant(self, service):
        client, store = service
        acme_rows, _ = _superseded_chain(store, tenant="acme")
        _version(store, "other", b"x", tenant="globex")
        other_old = 1
        _version(store, "other", b"y", tenant="globex")

        refused = client.post(
            "/v1/artifacts/gc",
            params={"max_idle_days": 0, "min_idle_seconds": 0},
            headers=_as("m", "acme", "artifacts:read"),
        )
        swept = client.post(
            "/v1/artifacts/gc",
            params={"max_idle_days": 0, "min_idle_seconds": 0},
            headers=_as("ops", "acme", "admin:*"),
        )

        assert refused.status_code == 403
        assert swept.status_code == 200, swept.text
        assert store.get_artifact("rows", acme_rows) is None
        # admin:* is break-glass and unscoped, as on every other artifact
        # route, so its sweep reaches globex too.
        assert store.get_artifact("other", other_old) is None

    def test_gc_sweeps_in_a_worker_thread(self, service, monkeypatch):
        client, store = service
        sweeps: list[bool] = []

        def recording_sweep(**kwargs):
            try:
                asyncio.get_running_loop()
                sweeps.append(True)
            except RuntimeError:
                sweeps.append(False)
            return {"deleted_count": 0, "deleted_bytes": 0, "store_bytes": 0}

        monkeypatch.setattr(store, "garbage_collect", recording_sweep)

        response = client.post("/v1/artifacts/gc", headers=_as("ops", "acme", "admin:*"))

        assert response.status_code == 200, response.text
        # False: no event loop in the thread the sweep ran on.
        assert sweeps == [False]

    def test_a_pin_over_the_api_protects_the_chain_and_names_who_placed_it(self, service):
        client, store = service
        rows, figure = _superseded_chain(store, tenant="acme")

        refused = client.post(
            f"/v1/artifacts/figure/v/{figure}/pin",
            json={"reason": "snapshot:s1"},
            headers=_as("m", "acme", "artifacts:read"),
        )
        pinned = client.post(
            f"/v1/artifacts/figure/v/{figure}/pin",
            json={"reason": "snapshot:s1"},
            headers=_as("amber", "acme", "artifacts:pin"),
        )
        store.garbage_collect(max_idle_days=0)

        assert refused.status_code == 403
        assert pinned.status_code == 200, pinned.text
        assert pinned.json()["pinned_by"] == "amber"
        assert store.get_artifact("rows", rows) is not None

        released = client.delete(
            f"/v1/artifacts/figure/v/{figure}/pin",
            params={"reason": "snapshot:s1"},
            headers=_as("amber", "acme", "artifacts:pin"),
        )
        assert released.status_code == 200
        assert store.retention_roots("figure", figure) == []

    def test_another_tenants_version_cannot_be_pinned(self, service):
        client, store = service
        figure = _version(store, "figure", b"PNG", tenant="globex")

        response = client.post(
            f"/v1/artifacts/figure/v/{figure}/pin",
            json={"reason": "snapshot:s1"},
            headers=_as("amber", "acme", "artifacts:pin"),
        )

        assert response.status_code in (403, 404)
        assert store.retention_roots("figure", figure) == []


class TestATenantsSweep:
    """``artifacts:gc`` lets a platform collect one tenant's results on that tenant's period."""

    @staticmethod
    def _idle_old_versions(store):
        """An idle, unnamed, overtaken version for tenants a and b and for no tenant."""
        old = {}
        for owner in ("a", "b", None):
            artifact_id = f"rows-{owner}"
            old[owner] = _version(store, artifact_id, b"[1]", tenant=owner)
            _version(store, artifact_id, b"[1, 2]", tenant=owner)
        return old

    def _sweep(self, client, headers, **params):
        return client.post(
            "/v1/artifacts/gc",
            params={"max_idle_days": 0, "min_idle_seconds": 0, **params},
            headers=headers,
        )

    def test_the_scope_collects_its_tenants_version_and_leaves_the_rest(self, service):
        client, store = service
        old = self._idle_old_versions(store)

        response = self._sweep(client, _as("amber", "a", "artifacts:gc"))

        assert response.status_code == 200, response.text
        assert store.get_artifact("rows-a", old["a"]) is None
        assert store.get_artifact("rows-b", old["b"]) is not None
        assert store.get_artifact("rows-None", old[None]) is not None
        # Measured over tenant a: its two versions of 3 and 6 bytes.
        assert response.json()["deleted_count"] == 1
        assert response.json()["store_bytes"] == 9

    def test_without_the_scope_the_route_refuses(self, service):
        client, store = service
        old = self._idle_old_versions(store)

        response = self._sweep(client, _as("amber", "a", "artifacts:read"))

        assert response.status_code == 403
        assert store.get_artifact("rows-a", old["a"]) is not None

    def test_include_tenantless_needs_admin(self, service):
        client, store = service
        old = self._idle_old_versions(store)

        refused = self._sweep(client, _as("amber", "a", "artifacts:gc"), include_tenantless="true")
        swept = self._sweep(
            client, _as("ops", "a", "admin:*"), tenant="a", include_tenantless="true"
        )

        assert refused.status_code == 403
        assert swept.status_code == 200, swept.text
        assert store.get_artifact("rows-a", old["a"]) is None
        assert store.get_artifact("rows-None", old[None]) is None
        assert store.get_artifact("rows-b", old["b"]) is not None

    def test_another_tenant_cannot_be_named_without_admin(self, service):
        client, store = service
        old = self._idle_old_versions(store)

        response = self._sweep(client, _as("amber", "a", "artifacts:gc"), tenant="b")

        assert response.status_code == 403
        assert store.get_artifact("rows-b", old["b"]) is not None

    def test_a_sweep_without_a_tenant_header_is_refused(self, service):
        client, store = service
        old = self._idle_old_versions(store)
        headers = _as("amber", "a", "artifacts:gc")
        del headers["X-Strata-Tenant"], headers["X-Tenant-ID"]

        response = self._sweep(client, headers)

        assert response.status_code == 400
        assert "Tenant header" in response.json()["detail"]
        assert store.get_artifact("rows-a", old["a"]) is not None

    def test_another_tenants_hold_keeps_what_its_chain_reaches(self, service):
        client, store = service
        rows = _version(store, "rows", b"[1]", tenant="a")
        _version(store, "rows", b"[1, 2]", tenant="a")
        ref = f"rows@v={rows}"
        figure = _version(
            store, "figure", b"PNG", inputs={f"strata://artifact/{ref}": ref}, tenant="b"
        )
        store.retain("figure", figure, kind="pin", holder="snapshot:s1")

        response = self._sweep(client, _as("amber", "a", "artifacts:gc"))

        assert response.status_code == 200, response.text
        assert store.get_artifact("rows", rows) is not None


def test_without_principal_auth_service_mode_refuses_gc(monkeypatch, tmp_path):
    import strata.server as server_module
    from strata.config import StrataConfig
    from strata.server import ServerState, app

    config = StrataConfig(
        deployment_mode="service",
        auth_mode="trusted_proxy",
        proxy_token="test-token",
        artifact_dir=tmp_path / "a",
    )
    # Startup refuses this config; the route gate is the second line of defence.
    config = config.model_copy(update={"auth_mode": "none"})
    monkeypatch.setattr(server_module, "_state", ServerState(config))

    response = TestClient(app).post("/v1/artifacts/gc")

    assert response.status_code == 403


async def test_the_scheduled_sweep_runs_and_survives_a_failing_pass():
    from strata.server import _artifact_gc_loop

    calls: list[dict] = []
    done = asyncio.Event()

    def garbage_collect(**policy):
        calls.append(policy)
        if len(calls) == 1:
            raise RuntimeError("blob store down")
        if len(calls) == 3:
            done.set()
        return {"deleted_count": 0, "deleted_bytes": 0}

    policy = {"max_idle_days": 3.0, "max_bytes": None, "min_idle_seconds": 60.0}
    task = asyncio.create_task(
        _artifact_gc_loop(SimpleNamespace(garbage_collect=garbage_collect), 0, policy)
    )
    await asyncio.wait_for(done.wait(), timeout=30)
    task.cancel()

    assert calls[:3] == [policy, policy, policy]


class TestForgettingANotebook:
    """``artifacts:delete`` lets a platform destroy what an ended project's notebook stored."""

    NOTEBOOK = "0b8f2b8e-6f0e-4c53-9d0c-2f6b9c1d7a11"
    OTHER = "7d1f0c55-20c1-4c89-8f49-1a2b3c4d5e6f"

    def _cell(self, store, name: str, *, of: str = NOTEBOOK, tenant="a", inputs=None) -> tuple:
        artifact_id = f"nb_{of}_cell_c1_var_{name}"
        ref = {f"strata://artifact/{i}@v={v}": f"{i}@v={v}" for i, v in inputs or ()}
        payload = f"{of}{name}{tenant}".encode()
        return artifact_id, _version(store, artifact_id, payload, inputs=ref, tenant=tenant)

    def _forget(self, client, scopes="artifacts:delete", tenant="a"):
        return client.delete(
            f"/v1/artifacts/notebooks/{self.NOTEBOOK}", headers=_as("amber", tenant, scopes)
        )

    def test_its_versions_go_with_their_names(self, service):
        client, store = service
        named = self._cell(store, "named")
        cached = self._cell(store, "cached")
        remote = f"nb_remote_{self.NOTEBOOK}_nbbuild-1"
        sent = (remote, _version(store, remote, b"[3]", tenant="a"))
        store.set_name("table", *named, tenant="a")
        store.set_alias("table", "champion", *named, tenant="a")
        for alias in ("candidate", "next"):
            store.request_alias_change("table", alias, "set", *named, tenant="a", actor="m")
        others = self._cell(store, "x", of=self.OTHER)

        response = self._forget(client)

        assert response.status_code == 200, response.text
        assert response.json() == {"deleted": self._refs(cached, named, sent), "kept": []}
        assert [store.get_artifact(*gone) for gone in (named, cached, sent)] == [None] * 3
        assert store.get_artifact(*others) is not None
        assert store.list_names("a") == []
        assert store.list_aliases(tenant="a") == []
        assert store.list_pending_changes("a") == []

    @staticmethod
    def _refs(*keys):
        return sorted((f"{i}@v={v}" for i, v in keys), key=lambda ref: ("remote" in ref, ref))

    def test_what_a_publication_or_a_pin_needs_stays_with_its_name(self, service):
        client, store = service
        rows = self._cell(store, "rows")
        published = self._cell(store, "published", inputs=[rows])
        pinned = self._cell(store, "pinned")
        gone = self._cell(store, "gone")
        token = store.publish_artifact(*published, tenant="a").token
        store.revoke_publication(token, tenant="a")
        store.retain(*pinned, kind="pin", holder="snapshot:s1", tenant="a")
        store.set_name("figure", *pinned, tenant="a")

        first = self._forget(client).json()
        store.release(*pinned, kind="pin", holder="snapshot:s1", tenant="a")
        second = self._forget(client).json()

        assert first == {
            "deleted": self._refs(gone),
            "kept": self._refs(pinned, published, rows),
        }
        assert second["deleted"] == self._refs(pinned)

    def test_the_files_of_a_published_folder_stay(self, service):
        from strata.notebook import output_dirs

        client, store = service
        folder = f"nb_{self.NOTEBOOK}_cell_c1_var_out"
        digest = hashlib.sha256(b"file").hexdigest()
        file = self._cell(store, f"__file__{digest}")
        entry = {"sha256": digest, "size": 4, "version": file[1]}
        manifest = json.dumps({"cell_id": "c1", "files": {"a.txt": entry}}).encode()
        version = store.create_artifact(
            folder,
            hashlib.sha256(manifest).hexdigest(),
            transform_spec=TransformSpec(
                executor="notebook/cell@v1",
                params={"content_type": output_dirs.CONTENT_TYPE},
                inputs=[],
            ),
            tenant="a",
        )
        with store.open_blob_writer(folder, version) as writer:
            writer.write(manifest)
        store.finalize_artifact(folder, version, "", 0, len(manifest))
        store.publish_artifact(folder, version, tenant="a")

        assert self._forget(client).json()["deleted"] == []
        assert store.get_artifact(*file) is not None

    def test_another_notebooks_result_holds_nothing_and_keeps_its_bytes(self, service):
        client, store = service
        read = self._cell(store, "read")
        theirs = self._cell(store, "plot", of=self.OTHER, inputs=[read])
        store.set_name("plot", *theirs, tenant="a")

        assert self._forget(client).json() == {"deleted": self._refs(read), "kept": []}
        assert store.read_blob(*theirs) is not None

    def test_what_it_shared_with_the_team_goes_too(self, service, monkeypatch):
        import strata.server as server_module

        client, store = service
        state = server_module._state
        monkeypatch.setattr(
            state, "config", state.config.model_copy(update={"service_writes_enabled": True})
        )

        def share(notebook_id: str) -> str:
            key = hashlib.sha256(notebook_id.encode()).hexdigest()
            metadata = {"content_type": "json/object", "notebook_id": notebook_id}
            response = client.put(
                f"/v1/artifacts/by-provenance/{key}",
                files={
                    "metadata": ("m.json", json.dumps(metadata), "application/json"),
                    "data": ("d.bin", b"[1]", "application/octet-stream"),
                },
                headers=_as("server", "a", "artifacts:write"),
            )
            assert response.status_code == 200, response.text
            return response.json()["artifact_uri"].removeprefix("strata://artifact/")

        ours, theirs = share(self.NOTEBOOK), share(self.OTHER)
        # An id that could pass for another notebook's prefix is not used.
        odd = share(f"{self.NOTEBOOK}_x")

        assert self._forget(client).json() == {"deleted": [ours], "kept": []}
        for ref in (theirs, odd):
            artifact_id, _, version = ref.rpartition("@v=")
            assert store.get_artifact(artifact_id, int(version)) is not None

    def test_another_tenants_copy_stays(self, service):
        client, store = service
        self._cell(store, "x")
        theirs = f"nb_{self.NOTEBOOK}_cell_c2_var_x"
        version = _version(store, theirs, b"[2]", tenant="b")
        store.set_name("x", theirs, version, tenant="b")

        assert len(self._forget(client).json()["deleted"]) == 1
        assert store.get_artifact(theirs, version) is not None
        assert [n.name for n in store.list_names("b")] == ["x"]

    @pytest.mark.parametrize("scopes", ["artifacts:gc", "artifacts:write"])
    def test_it_needs_its_scope(self, service, scopes):
        client, store = service
        kept = self._cell(store, "x")

        assert self._forget(client, scopes).status_code == 403
        assert store.get_artifact(*kept) is not None

    def test_it_needs_a_tenant(self, service):
        client, store = service
        headers = _as("amber", "a", "artifacts:delete")
        del headers["X-Strata-Tenant"], headers["X-Tenant-ID"]

        response = client.delete(f"/v1/artifacts/notebooks/{self.NOTEBOOK}", headers=headers)

        assert response.status_code == 400

    def test_an_id_that_could_reach_another_notebook_is_refused(self, service):
        client, _ = service

        response = client.delete(
            "/v1/artifacts/notebooks/a_b", headers=_as("amber", "a", "artifacts:delete")
        )

        assert response.status_code == 422

    def test_a_personal_store_needs_no_scope(self, tmp_path):
        from strata.artifact.retention import forget_notebook

        store = ArtifactStore(tmp_path / "personal")
        mine = self._cell(store, "x", tenant=None)
        store.set_name("x", *mine)

        forgotten = forget_notebook(store, self.NOTEBOOK, tenant=None, actor=None)

        assert forgotten == {"deleted": self._refs(mine), "kept": []}
        assert store.get_artifact(*mine) is None
