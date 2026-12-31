"""Tests for input mutation detection."""

from __future__ import annotations

import enum
import functools
import sys
import types

import pandas as pd
import pytest

from strata.notebook.immutability import (
    InputSnapshot,
    apply_defensive_copy,
    detect_mutations,
    detect_shared_mutable_outputs,
    snapshot_inputs,
)


class TestMutationDetection:
    def test_dataframe_mutation_detection(self):
        """A DataFrame mutated in place is detected."""
        df = pd.DataFrame({"a": [1, 2, 3], "b": [4.0, 5.0, 6.0]})

        namespace = {"df": df}

        snapshots = snapshot_inputs(namespace, ["df"])
        assert len(snapshots) == 1
        assert snapshots[0].var_name == "df"
        assert snapshots[0].content_hash is not None

        del df["a"]

        warnings = detect_mutations(namespace, snapshots)

        assert len(warnings) > 0
        assert "mutated" in warnings[0]["message"].lower()

    def test_no_mutation_on_reassignment(self):
        df = pd.DataFrame({"a": [1, 2, 3]})
        namespace = {"df": df}

        snapshots = snapshot_inputs(namespace, ["df"])
        original_id = snapshots[0].identity

        namespace["df"] = df.drop("a", axis=1)

        assert id(namespace["df"]) != original_id

        # No mutation: the identity changed.
        warnings = detect_mutations(namespace, snapshots)
        assert len(warnings) == 0

    def test_no_mutation_on_read_only_access(self):
        df = pd.DataFrame({"a": [1, 2, 3], "b": [4.0, 5.0, 6.0]})
        namespace = {"df": df}

        snapshots = snapshot_inputs(namespace, ["df"])

        # Read-only operations
        _ = df.describe()
        _ = df.shape
        _ = df.loc[0]

        warnings = detect_mutations(namespace, snapshots)
        assert len(warnings) == 0

    def test_snapshot_multiple_inputs(self):
        df1 = pd.DataFrame({"x": [1, 2]})
        df2 = pd.DataFrame({"y": [3, 4]})
        scalar = 42

        namespace = {"df1": df1, "df2": df2, "scalar": scalar}

        snapshots = snapshot_inputs(namespace, ["df1", "df2", "scalar"])

        assert len(snapshots) == 3
        assert snapshots[0].var_name == "df1"
        assert snapshots[1].var_name == "df2"
        assert snapshots[2].var_name == "scalar"

    def test_deleted_input_detected(self):
        df = pd.DataFrame({"a": [1, 2, 3]})
        namespace = {"df": df}

        snapshots = snapshot_inputs(namespace, ["df"])

        del namespace["df"]

        # detect_mutations flags deleted variables as mutations
        warnings = detect_mutations(namespace, snapshots)
        assert isinstance(warnings, list)
        assert len(warnings) == 1, "Expected one warning for deleted variable"
        assert "df" in warnings[0]["var_name"]

    def test_defensive_copy_arrow(self):
        df = pd.DataFrame({"a": [1, 2, 3]})

        # Arrow IPC doesn't need a copy (deserialization produces new object)
        copy_df = apply_defensive_copy(df, "arrow/ipc")

        assert copy_df is df

    def test_defensive_copy_json(self):
        data = {"key": "value", "list": [1, 2, 3]}

        # JSON objects get shallow copy
        copy_data = apply_defensive_copy(data, "json/object")

        assert copy_data is not data

        # But shallow copy means nested objects are shared
        assert copy_data == data
        assert copy_data["list"] is data["list"]

    def test_defensive_copy_pickle(self):
        class CustomClass:
            def __init__(self, value):
                self.value = value

        obj = CustomClass(42)

        # Pickle objects get deep copy
        copy_obj = apply_defensive_copy(obj, "pickle/object")

        assert copy_obj is not obj

        assert copy_obj.value == obj.value


class TestInputSnapshot:
    def test_snapshot_creation(self):
        snapshot = InputSnapshot(
            var_name="test_var",
            identity=12345,
            content_hash="abc123",
        )

        assert snapshot.var_name == "test_var"
        assert snapshot.identity == 12345
        assert snapshot.content_hash == "abc123"

    def test_snapshot_with_none_hash(self):
        snapshot = InputSnapshot(
            var_name="test_var",
            identity=12345,
            content_hash=None,
        )

        assert snapshot.content_hash is None


class TestFingerprintRegistry:
    """Runtime detection covers numpy, dicts, lists and sized containers, not just pandas."""

    def _warned(self, value, mutate) -> bool:
        namespace = {"v": value}
        snapshots = snapshot_inputs(namespace, ["v"])
        mutate(namespace["v"])
        return len(detect_mutations(namespace, snapshots)) > 0

    def test_numpy_inplace_mutation_detected(self):
        import numpy as np

        assert self._warned(np.array([1, 2, 3, 4]), lambda a: a.fill(9))

    def test_numpy_no_mutation_not_flagged(self):
        import numpy as np

        assert not self._warned(np.array([1.0, 2.0, 3.0]), lambda a: a.sum())

    def test_dict_key_added_detected(self):
        assert self._warned({"a": 1}, lambda d: d.update({"z": 9}))

    def test_dict_no_mutation_not_flagged(self):
        assert not self._warned({"a": 1, "b": 2}, lambda d: d.get("a"))

    def test_list_append_detected(self):
        assert self._warned([1, 2, 3], lambda lst: lst.append(4))

    def test_list_sort_detected(self):
        assert self._warned([3, 1, 2], lambda lst: lst.sort())

    def test_list_no_mutation_not_flagged(self):
        assert not self._warned([1, 2, 3], lambda lst: lst.index(2))

    def test_set_add_detected_via_sized_fallback(self):
        assert self._warned({1, 2, 3}, lambda s: s.add(9))

    def test_opaque_object_mutation_detected_via_general_fingerprint(self):
        """An arbitrary picklable object is content-checked through the general serializer
        fallback, with no per-type rule.
        """

        class Opaque:
            def __init__(self):
                self.x = 1

        namespace = {"v": Opaque()}
        snapshots = snapshot_inputs(namespace, ["v"])
        assert snapshots[0].content_hash is not None  # general fingerprint applies
        namespace["v"].x = 2
        assert len(detect_mutations(namespace, snapshots)) == 1

    def test_opaque_object_no_mutation_not_flagged(self):
        class Opaque:
            def __init__(self):
                self.x = 1

        namespace = {"v": Opaque()}
        snapshots = snapshot_inputs(namespace, ["v"])
        _ = namespace["v"].x  # read only, no mutation
        assert detect_mutations(namespace, snapshots) == []

    def test_unpicklable_object_is_identity_only_no_crash(self):
        """A value the serializer can't handle falls back to identity-only."""
        namespace = {"v": lambda: 1}  # lambdas aren't cloudpickle-stable here
        snapshots = snapshot_inputs(namespace, ["v"])
        # Either fingerprinted or not, mutation detection must not raise.
        assert detect_mutations(namespace, snapshots) == []

    def test_string_input_is_not_fingerprinted(self):
        """str is immutable, so the general fallback skips it: identity-only."""
        namespace = {"v": "hello"}
        snapshots = snapshot_inputs(namespace, ["v"])
        assert snapshots[0].content_hash is None

    def test_exported_mutation_is_not_warned(self):
        """A mutated input the cell also exported reaches downstream correctly; only an unexported
        (silently stale) mutation warns.
        """

        class Opaque:
            def __init__(self):
                self.x = 1

        namespace = {"v": Opaque()}
        snapshots = snapshot_inputs(namespace, ["v"])
        namespace["v"].x = 2
        # Not exported → warns.
        assert len(detect_mutations(namespace, snapshots)) == 1
        # Exported (re-captured) → silent.
        assert detect_mutations(namespace, snapshots, exported_names={"v"}) == []


@pytest.fixture
def fake_torch(monkeypatch):
    """API-compatible torch stub (real torch is too heavy for CI).

    Its fingerprint takes the same numpy-backed sample path as real torch.
    """
    import sys
    import types

    import numpy as np

    mod = types.ModuleType("torch")

    class Tensor:
        def __init__(self, arr, device="cpu"):
            self._arr = np.asarray(arr)
            self.device = device

        @property
        def shape(self):
            return self._arr.shape

        @property
        def dtype(self):
            return self._arr.dtype

        def detach(self):
            return self

        def flatten(self):
            return Tensor(self._arr.reshape(-1), self.device)

        def cpu(self):
            return self

        def numpy(self):
            return self._arr

        def __getitem__(self, key):
            return Tensor(self._arr[key], self.device)

        def __len__(self):
            return len(self._arr)

        def zero_(self):
            self._arr[:] = 0
            return self

        def add_(self, value):
            self._arr += value
            return self

    mod.Tensor = Tensor
    monkeypatch.setitem(sys.modules, "torch", mod)
    return mod


class TestTorchFingerprint:
    """torch tensors get element-level detection via sys.modules probing."""

    def _warned(self, value, mutate) -> bool:
        namespace = {"v": value}
        snapshots = snapshot_inputs(namespace, ["v"])
        mutate(namespace["v"])
        return len(detect_mutations(namespace, snapshots)) > 0

    def test_torch_inplace_zero_detected(self, fake_torch):
        assert self._warned(fake_torch.Tensor([1.0, 2.0, 3.0, 4.0]), lambda t: t.zero_())

    def test_torch_inplace_add_detected(self, fake_torch):
        assert self._warned(fake_torch.Tensor([1.0, 2.0, 3.0]), lambda t: t.add_(5))

    def test_torch_no_mutation_not_flagged(self, fake_torch):
        assert not self._warned(fake_torch.Tensor([1.0, 2.0, 3.0]), lambda t: t.numpy().sum())

    def test_torch_detected_without_importing_torch(self, fake_torch):
        # The rule probes sys.modules; a tensor implies torch is already imported.
        import sys

        snapshots = snapshot_inputs({"v": fake_torch.Tensor([1, 2, 3])}, ["v"])
        assert snapshots[0].content_hash is not None
        assert isinstance(sys.modules["torch"], type(fake_torch))


class TestSharedMutableOutputs:
    """Two outputs sharing a mutable object decouple once stored as separate artifacts.

    The optimizer and model footgun; general, with no per-type rule.
    """

    def test_two_outputs_sharing_a_list_flagged(self):
        shared = [1, 2, 3]
        warnings = detect_shared_mutable_outputs({"a": {"data": shared}, "b": {"ref": shared}})
        assert len(warnings) == 1
        assert "'a'" in warnings[0]["message"]
        assert "'b'" in warnings[0]["message"]
        # Both outputs come from one cell already, so "keep them in one cell" is no advice.
        assert "same cell" not in warnings[0]["suggestion"]
        assert "derive the other" in warnings[0]["suggestion"]

    def test_every_pair_among_three_sharing_outputs_is_named(self):
        """A reader of the second and third alone is warned too (a scratchpad)."""
        recs = [{"a": 1}]
        warnings = detect_shared_mutable_outputs({"recs": recs, "first": recs[0], "head": recs[0]})
        pairs = {(w["var_name"], w["shared_with"], w["shared_type"]) for w in warnings}
        assert pairs == {
            ("recs", "first", "dict"),
            ("recs", "head", "dict"),
            ("first", "head", "dict"),
        }

    def test_independent_outputs_not_flagged(self):
        # Equal but not identical: no shared identity, no decoupling risk.
        assert detect_shared_mutable_outputs({"a": {"d": [1, 2]}, "b": {"d": [1, 2]}}) == []

    def test_optimizer_model_analog_flagged(self):
        class Param:
            def __init__(self):
                self.v = 0.0

        params = [Param(), Param()]

        class Model:
            def __init__(self, p):
                self._params = p

        class Optimizer:
            def __init__(self, p):
                self.param_groups = [{"params": p}]

        # Optimizer holds the *same* Param objects as the model (by identity).
        warnings = detect_shared_mutable_outputs(
            {"model": Model(params), "optimizer": Optimizer(params)}
        )
        assert len(warnings) == 1
        assert "model" in warnings[0]["message"]
        assert "optimizer" in warnings[0]["message"]

    def test_shared_immutable_not_flagged(self):
        s = "config"
        assert detect_shared_mutable_outputs({"a": {"name": s}, "b": {"name": s}}) == []

    def test_single_output_no_pair(self):
        assert detect_shared_mutable_outputs({"a": [1, 2, 3]}) == []

    def test_shared_module_or_function_not_flagged(self):
        """Imports and defs are shared by nature, so they are never flagged."""
        import numpy as np

        def helper():
            return 1

        outputs = {"a": {"mod": np, "fn": helper}, "b": {"mod": np, "fn": helper}}
        assert detect_shared_mutable_outputs(outputs) == []

    def test_shared_compiled_function_not_flagged(self, monkeypatch):
        """What ``numba.njit`` makes of a def is an object, and still a def."""

        class Dispatcher:
            def __init__(self, function):
                self.overloads = {}
                functools.update_wrapper(self, function)

        def step():
            return 1

        compiled = Dispatcher(step)
        outputs = {"step": compiled, "steps": {"first": compiled}}
        # Numba is not installed for these tests.
        numba = types.SimpleNamespace(Dispatcher=Dispatcher)
        monkeypatch.setitem(sys.modules, "numba.core.dispatcher", numba)
        assert detect_shared_mutable_outputs(outputs) == []

    def test_a_shared_member_of_an_enum_is_not_flagged(self):
        """There is one of it in every process. JAX keeps one on each function it compiles."""

        class Inline(enum.Enum):
            AUTO = "auto"

        first, second = types.SimpleNamespace(), types.SimpleNamespace()
        first.inline = second.inline = Inline.AUTO
        assert detect_shared_mutable_outputs({"first": first, "second": second}) == []

    def test_what_a_member_of_an_enum_holds_is_flagged(self):
        class Size(enum.Enum):
            SMALL = {"rows": 10}

        outputs = {"size": Size.SMALL, "rows": Size.SMALL.value}
        assert len(detect_shared_mutable_outputs(outputs)) == 1

    def test_a_decorators_shared_cache_is_flagged(self):
        class Remembering:
            def __init__(self, function):
                functools.update_wrapper(self, function)
                self.cache = {}

        remembering = Remembering(lambda x: x)
        warnings = detect_shared_mutable_outputs({"f": remembering, "cache": remembering.cache})
        assert len(warnings) == 1


def test_functions_and_modules_are_tracked_by_identity_alone():
    """A scratchpad's lambda is pickled by value, and its pickle changes once called: a
    content check would call every call a mutation. A class's attributes are checked."""
    snapshots = snapshot_inputs(
        {"f": lambda: 1, "np": pd, "C": type("C", (), {})}, ["f", "np", "C"]
    )
    assert [s.content_hash is None for s in snapshots] == [True, True, False]


def test_snapshotting_a_plain_value_imports_no_library():
    # A pandas or numpy value implies its library is imported; importing one to check
    # would be the harness's import inside a scratchpad run's record of what it read.
    import subprocess
    import sys

    script = (
        "import sys\n"
        "from strata.notebook.immutability import snapshot_inputs\n"
        "snapshot_inputs({'x': 1, 'y': [1, 2]}, ['x', 'y'])\n"
        "print(sorted(m for m in ('pandas', 'numpy') if m in sys.modules))\n"
    )
    run = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)

    assert run.stdout.strip() == "[]"
