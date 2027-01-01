"""Tests for serializer module."""

from __future__ import annotations

import collections
import contextlib
import ctypes
import datetime
import fractions
import io
import json
import linecache
import logging
import math
import pickle
import subprocess
import sys
import tempfile
import threading
import tracemalloc
from datetime import date
from decimal import Decimal
from pathlib import Path, PurePosixPath

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from strata.notebook import serializer as serializer_module
from strata.notebook.display import Markdown
from strata.notebook.serializer import (
    EXT_TO_CONTENT_TYPE,
    ContentType,
    StrataRArtifactError,
    deserialize_value,
    read_table_page,
    read_table_summary,
    serialize_value,
    write_table_export,
)

_MINIMAL_PNG_BYTES = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x04\x00\x00\x00\xb5\x1c\x0c\x02\x00\x00\x00\x0bIDATx\xdac\xfc\xff"
    b"\x1f\x00\x03\x03\x02\x00\xef\x9b\xe0M\x00\x00\x00\x00IEND\xaeB`\x82"
)


# Module level because local classes can't be pickled.
class _PickleTestCustomClass:
    def __init__(self, x):
        self.x = x


class _PickleTestMyModel:
    def __init__(self, name, value):
        self.name = name
        self.value = value

    def __eq__(self, other):
        return self.name == other.name and self.value == other.value


class _SerializerNoStatePerson:
    name = "John"
    age = 20

    def __str__(self):
        return f"{self.name}:{self.age}"


class _SerializerSlotPerson:
    __slots__ = ("name", "age")

    def __init__(self, name: str, age: int):
        self.name = name
        self.age = age

    def __str__(self):
        return f"{self.name}:{self.age}"


class _SerializerBaseSlotPerson:
    __slots__ = ("name",)

    def __init__(self, name: str):
        self.name = name


class _SerializerDerivedSlotPerson(_SerializerBaseSlotPerson):
    __slots__ = ("age",)

    def __init__(self, name: str, age: int):
        super().__init__(name)
        self.age = age

    def __str__(self):
        return f"{self.name}:{self.age}"


class _SerializerCustomStatePerson:
    def __init__(self, name: str, age: int):
        self.name = name
        self.age = age
        self.restored = False

    def __getstate__(self):
        return {"payload": f"{self.name}|{self.age}"}

    def __setstate__(self, state):
        self.name, age = state["payload"].split("|")
        self.age = int(age)
        self.restored = True

    def __str__(self):
        return f"{self.name}:{self.age}:{self.restored}"


class _SerializerPngDisplay:
    def _repr_png_(self):
        return _MINIMAL_PNG_BYTES


class _SerializerMarkdownDisplay:
    def _repr_markdown_(self):
        return "# Title\n\n- one\n- two"


@pytest.fixture(autouse=True)
def _undo_cell_module_marking():
    """Unmark this module's classes as cell exports so later tests don't depend on order."""
    yield
    module = sys.modules[__name__]
    module.__dict__.pop("__strata_cell_module__", None)
    module.__dict__.pop("__strata_cell_module_source__", None)
    for value in list(module.__dict__.values()):
        # Mirrors the ``__module__`` check in ``_load_cell_module``: imported
        # names (pd.DataFrame, pa.Table) live in this dict too and were never
        # stamped, and extension types refuse delattr outright.
        if isinstance(value, type) and getattr(value, "__module__", None) == __name__:
            try:
                delattr(value, "__strata_cell_exported_class__")
            except AttributeError:
                continue


def _mark_as_cell_module(cls, module_source: str) -> None:
    module = sys.modules[cls.__module__]
    module.__dict__["__strata_cell_module__"] = True
    module.__dict__["__strata_cell_module_source__"] = module_source
    setattr(cls, "__strata_cell_exported_class__", True)


class _TaggedFrame(pd.DataFrame):
    @property
    def _constructor(self):
        return _TaggedFrame


class _TaggedSeries(pd.Series):
    @property
    def _constructor(self):
        return _TaggedSeries


class _HandleFrame(pd.DataFrame):
    # Pickled with the frame, unlike attrs, which Arrow writes too.
    _metadata = ["handle"]

    @property
    def _constructor(self):
        return _HandleFrame


class _Unconvertible:
    """A cell value Arrow has no type for, as a shapely geometry."""

    def __eq__(self, other):
        return isinstance(other, _Unconvertible)

    __hash__ = object.__hash__


class _ApiError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class TestArrowSerialization:
    def test_serialize_dataframe(self):
        df = pd.DataFrame({"a": [1, 2, 3], "b": [4.0, 5.0, 6.0]})

        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(df, Path(tmpdir), "df")

            assert result["content_type"] == "arrow/ipc"
            assert result["rows"] == 3
            assert result["columns"] == ["a", "b"]
            assert result["bytes"] > 0
            assert result["preview"] == [[1, 4.0], [2, 5.0], [3, 6.0]]

    def test_serialize_arrow_table(self):
        table = pa.table({"x": [10, 20, 30], "y": ["a", "b", "c"]})

        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(table, Path(tmpdir), "tbl")

            assert result["content_type"] == "arrow/ipc"
            assert result["rows"] == 3
            assert result["columns"] == ["x", "y"]

    def test_roundtrip_pyarrow_table_stays_a_table(self):
        """A pa.Table handed to the next cell must still be a pa.Table, not pandas.

        Without the ``strata.arrow.source`` tag the reader falls back to
        ``to_pandas()``, and a downstream ``t.column("a")`` raises AttributeError.
        """
        table = pa.table({"a": [1, 2], "b": ["x", "y"]})

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(table, tmpdir, "tbl")
            back = deserialize_value(meta["content_type"], tmpdir / meta["file"])

        assert isinstance(back, pa.Table)
        assert back.equals(table)

    def test_roundtrip_pyarrow_record_batch_stays_a_record_batch(self):
        batch = pa.RecordBatch.from_pydict({"a": [1, 2]})

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(batch, tmpdir, "batch")
            back = deserialize_value(meta["content_type"], tmpdir / meta["file"])

        assert isinstance(back, pa.RecordBatch)
        assert back.equals(batch)

    def test_roundtrip_empty_pyarrow_values(self):
        """An empty table has no batches, so the RecordBatch path rebuilds one from the schema."""
        table = pa.table({"a": pa.array([], type=pa.int64())})
        batch = pa.RecordBatch.from_pydict({"a": pa.array([], type=pa.int64())})

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            for name, value in (("t", table), ("b", batch)):
                meta = serialize_value(value, tmpdir, name)
                back = deserialize_value(meta["content_type"], tmpdir / meta["file"])
                assert type(back) is type(value)
                assert back.equals(value)

    def test_an_untagged_table_still_reads_back_as_pandas(self):
        """Untagged artifacts (older ones, and core scan results) still read back as pandas."""
        from strata.notebook.serializer import (
            _SHAPE_TABLE,
            _stamp_shape,
            _table_to_pandas_or_arrow,
        )

        legacy = _stamp_shape(pa.table({"a": [1, 2]}), _SHAPE_TABLE)
        assert isinstance(_table_to_pandas_or_arrow(legacy), pd.DataFrame)
        assert isinstance(_table_to_pandas_or_arrow(pa.table({"a": [1]})), pd.DataFrame)

    def test_json_encoding_is_not_used_when_it_would_change_the_value(self):
        """Values ``json.dumps`` would silently coerce take the pickle path instead.

        Non-string dict keys become strings and tuples become lists, so ``{1: "a"}``
        would reach the next cell as ``{"1": "a"}`` and ``counts[1]`` would raise.
        """
        lossy = [
            {1: "a", 2: "b"},
            {1.5: "a"},
            {True: "a"},
            {"outer": {2: "b"}},
            {"a": (1, 2)},
            [(1, 2)],
        ]

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            for index, value in enumerate(lossy):
                meta = serialize_value(value, tmpdir, f"v{index}")
                back = deserialize_value(meta["content_type"], tmpdir / meta["file"])
                assert back == value, f"{value!r} did not survive the round trip"
                assert type(back) is type(value)

    def test_json_stays_the_encoding_for_values_it_preserves(self):
        """The guard must not push ordinary values onto the pickle path.

        NaN and Inf round-trip through the JSON writer, so they are not losses even
        though ``nan != nan`` would fool an equality-based probe.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            for index, value in enumerate([{"a": [1, {"b": 2}]}, [1, 2, 3], {"x": float("inf")}]):
                meta = serialize_value(value, tmpdir, f"keep{index}")
                assert meta["content_type"] == "json/object", value

            nan_meta = serialize_value({"x": float("nan")}, tmpdir, "nan")
            assert nan_meta["content_type"] == "json/object"
            back = deserialize_value(nan_meta["content_type"], tmpdir / nan_meta["file"])
            assert back["x"] != back["x"]  # still NaN

    def test_roundtrip_dataframe(self):
        df_orig = pd.DataFrame({"id": [1, 2, 3], "value": [1.5, 2.5, 3.5], "name": ["a", "b", "c"]})

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)

            meta = serialize_value(df_orig, tmpdir, "data")
            file_path = tmpdir / meta["file"]

            df_loaded = deserialize_value(meta["content_type"], file_path)

            if isinstance(df_loaded, pa.Table):
                df_loaded = df_loaded.to_pandas()

            assert df_loaded.shape == df_orig.shape
            assert list(df_loaded.columns) == list(df_orig.columns)
            pd.testing.assert_frame_equal(df_loaded, df_orig)

    def test_serialize_arrow_with_nulls(self):
        df = pd.DataFrame({"a": [1, None, 3], "b": [None, 2.0, 3.0]})

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(df, tmpdir, "nulls")
            file_path = tmpdir / meta["file"]

            result = deserialize_value(meta["content_type"], file_path)
            if isinstance(result, pa.Table):
                result = result.to_pandas()

            assert result.iloc[0, 0] == 1
            assert pd.isna(result.iloc[1, 0])
            assert pd.isna(result.iloc[0, 1])

    @pytest.mark.parametrize("as_series", [True, False], ids=["series", "frame"])
    def test_interval_categorical_comes_back_as_pandas(self, tmp_path, as_series):
        """``pd.cut``'s categories encode as Arrow but ``to_pandas`` rejects them (#1691)."""
        bins = pd.cut(pd.Series([1, 5, 9], name="age"), [0, 4, 10])
        value = bins if as_series else bins.to_frame()

        meta = serialize_value(value, tmp_path, "bins")
        back = deserialize_value(meta["content_type"], tmp_path / meta["file"])

        assert meta["content_type"] == "pickle/object"
        assert type(back) is type(value)
        series = back if as_series else back["age"]
        assert series.dtype == "category"
        assert series.tolist() == bins.tolist()

    def test_interval_column_stays_on_arrow(self, tmp_path):
        """A plain interval dtype reads back from Arrow, so it is not pickled."""
        value = pd.Series(pd.arrays.IntervalArray.from_breaks([0, 1, 2]))
        meta = serialize_value(value, tmp_path, "iv")
        back = deserialize_value(meta["content_type"], tmp_path / meta["file"])
        assert meta["content_type"] == "arrow/ipc"
        pd.testing.assert_series_equal(back, value)

    @pytest.mark.parametrize("as_series", [True, False], ids=["series", "frame"])
    def test_pandas_subclass_keeps_its_type(self, tmp_path, as_series):
        """A subclass (geopandas' GeoDataFrame) would come back as plain pandas (#1692)."""
        base = _TaggedSeries if as_series else _TaggedFrame
        value = base([1, 2]) if as_series else base({"a": [1, 2]})
        value.attrs["crs"] = "EPSG:4326"

        meta = serialize_value(value, tmp_path, "sub")
        back = deserialize_value(meta["content_type"], tmp_path / meta["file"])

        assert meta["content_type"] == "pickle/object"
        assert type(back) is base
        assert back.attrs == {"crs": "EPSG:4326"}

    def test_a_display_of_such_a_value_stays_a_table(self, tmp_path):
        """A display is only rendered from its table, so it keeps the Arrow preview."""
        frame = pd.cut(pd.Series([1, 5, 9], name="age"), [0, 4, 10]).to_frame()
        sub = _TaggedFrame({"a": [1, 2]})
        for index, value in enumerate([frame, sub]):
            payload = serializer_module.serialize_value(value, tmp_path, "v")
            assert payload["content_type"] == "pickle/object"

            shown = serializer_module.serialize_display_value(
                value, tmp_path, index, written=[(value, payload)]
            )

            assert shown["content_type"] == "arrow/ipc"
            assert shown["rows"] == len(value)
            assert shown["columns"] == list(value.columns)

    def test_a_subclass_that_cannot_be_pickled_is_still_stored(self, tmp_path):
        """Pickling it raises, so it keeps the Arrow form it had, read back as pandas."""
        value = _HandleFrame({"a": [1, 2]})
        value.handle = threading.Lock()

        meta = serialize_value(value, tmp_path, "sub")
        back = deserialize_value(meta["content_type"], tmp_path / meta["file"])

        assert meta["content_type"] == "arrow/ipc"
        pd.testing.assert_frame_equal(back, pd.DataFrame({"a": [1, 2]}))

    def test_a_subclass_whose_columns_do_not_convert_is_still_pickled(self, tmp_path):
        """A GeoDataFrame's geometry fails Arrow conversion before any subclass check (#1722)."""
        value = _TaggedFrame({"a": [1], "geometry": [_Unconvertible()]})

        meta = serialize_value(value, tmp_path, "sub")
        back = deserialize_value(meta["content_type"], tmp_path / meta["file"])

        assert meta["content_type"] == "pickle/object"
        assert type(back) is _TaggedFrame
        assert isinstance(back["geometry"].iloc[0], _Unconvertible)

    def test_a_display_of_one_is_still_a_table(self, tmp_path):
        value = _TaggedFrame({"a": [1], "geometry": [_Unconvertible()]})

        shown = serializer_module.serialize_display_value(value, tmp_path, 0, written=[])

        assert shown["content_type"] == "arrow/ipc"
        assert shown["columns"] == ["a", "geometry"]

    def test_one_that_cannot_be_pickled_either_is_still_stored(self, tmp_path):
        """With no Arrow form to keep, it is stored as the JSON-tagged table."""
        value = _HandleFrame({"a": [1], "geometry": [_Unconvertible()]})
        value.handle = threading.Lock()

        meta = serialize_value(value, tmp_path, "sub")
        back = deserialize_value(meta["content_type"], tmp_path / meta["file"])

        assert meta["content_type"] == "arrow/ipc"
        assert list(back.columns) == ["a", "geometry"]

    def test_a_real_geodataframe_keeps_its_type_crs_and_geometry(self, tmp_path):
        gpd = pytest.importorskip("geopandas")
        from shapely.geometry import Point

        value = gpd.GeoDataFrame({"a": [1]}, geometry=[Point(0, 0)], crs="EPSG:4326")

        meta = serialize_value(value, tmp_path, "gdf")
        back = deserialize_value(meta["content_type"], tmp_path / meta["file"])

        assert type(back) is gpd.GeoDataFrame
        assert back.crs == value.crs
        assert isinstance(back["geometry"].iloc[0], Point)

    def test_a_pandas_value_arrow_refuses_keeps_its_labels_and_types(self, tmp_path):
        frame = pd.DataFrame({"kind": ["a", "b"], "size": [1, 2.5]}, index=["r1", "r2"])
        mixed = pd.DataFrame({"x": [date(2024, 1, 2), "two"]}, index=["r1", "r2"])

        for value in (frame.loc["r2"], frame.dtypes, mixed):
            meta = serialize_value(value, tmp_path, "data")
            back = deserialize_value(meta["content_type"], tmp_path / meta["file"])
            assert type(back) is type(value)
            assert back.equals(value)
            assert back.index.tolist() == value.index.tolist()

    @pytest.mark.parametrize(
        "make",
        [
            lambda: (n for n in range(3)),
            lambda: ctypes.pointer(ctypes.c_int(1)),  # raises ValueError
            lambda: _ApiError(404, "gone"),  # does not unpickle
        ],
    )
    def test_a_pandas_value_neither_arrow_nor_pickle_takes_is_still_a_table(self, tmp_path, make):
        value = pd.DataFrame({"x": [1, make()]})

        meta = serialize_value(value, tmp_path, "data")

        back = deserialize_value(meta["content_type"], tmp_path / meta["file"])
        assert back["x"].iloc[0] == 1
        assert [file.name for file in tmp_path.iterdir()] == [meta["file"]]

    def test_arrow_json_fallback_roundtrips_dataframe_after_pyarrow_error(self, monkeypatch):
        df = pd.DataFrame(
            {
                "when": [date(2024, 1, 2), date(2024, 1, 3)],
                "amount": [Decimal("1.25"), Decimal("2.50")],
            }
        )

        def _raise_arrow_invalid(value, output_dir, variable_name):
            raise pa.ArrowInvalid("unsupported dtype")

        monkeypatch.setattr(serializer_module, "_serialize_arrow", _raise_arrow_invalid)

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(df, tmpdir, "__display__0")
            file_path = tmpdir / meta["file"]

            assert meta["content_type"] == "arrow/ipc"
            assert meta["file"] == "__display__0.arrow"
            assert meta["columns"] == ["when", "amount"]
            assert meta["preview"] == [["2024-01-02", "1.25"], ["2024-01-03", "2.50"]]

            payload = json.loads(file_path.read_text(encoding="utf-8"))
            assert payload["__strata_arrow_json_fallback__"] is True
            assert payload["kind"] == "dataframe"

            loaded = deserialize_value(meta["content_type"], file_path)
            assert isinstance(loaded, pd.DataFrame)
            assert list(loaded.columns) == ["when", "amount"]
            assert loaded.to_dict(orient="records") == [
                {"when": "2024-01-02", "amount": "1.25"},
                {"when": "2024-01-03", "amount": "2.50"},
            ]

    def test_arrow_json_fallback_names_infinity_only_in_its_preview(self, monkeypatch):
        df = pd.DataFrame({"x": [1.5, math.inf]})

        def _raise_arrow_invalid(value, output_dir, variable_name):
            raise pa.ArrowInvalid("unsupported dtype")

        monkeypatch.setattr(serializer_module, "_serialize_arrow", _raise_arrow_invalid)

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(df, tmpdir, "__display__0")

            assert meta["preview"] == [[1.5], ["inf"]]
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])
            assert loaded["x"].tolist() == [1.5, math.inf]

    def test_arrow_json_fallback_keeps_a_null_apart_from_an_empty_string(self, monkeypatch):
        df = pd.DataFrame({"when": [date(2024, 1, 2), None], "name": ["", None]}, dtype=object)

        def _raise_arrow_invalid(value, output_dir, variable_name):
            raise pa.ArrowInvalid("unsupported dtype")

        monkeypatch.setattr(serializer_module, "_serialize_arrow", _raise_arrow_invalid)

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(df, tmpdir, "__display__0")

            assert meta["preview"] == [["2024-01-02", ""], [None, None]]
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])
            assert loaded["name"].isna().tolist() == [False, True]
            assert loaded["name"].iloc[0] == ""

    def test_arrow_json_fallback_roundtrips_series(self, monkeypatch):
        series = pd.Series([10, 20, 30], name="target")

        def _raise_arrow_value_error(value, output_dir, variable_name):
            raise ValueError("force JSON fallback")

        monkeypatch.setattr(serializer_module, "_serialize_arrow", _raise_arrow_value_error)

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(series, tmpdir, "__display__0")
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])

            assert isinstance(loaded, pd.Series)
            assert loaded.name == "target"
            assert loaded.tolist() == [10, 20, 30]

    def test_a_fallback_display_names_its_columns_as_strings(self):
        # Arrow cannot hold a Series of dtypes; unnamed, its frame's one column is 0. The
        # display's names are strings, as Arrow's are, and the value keeps its labels.
        from strata.notebook.models import CellOutput

        value = pd.DataFrame({"a": [1.0], "b": ["x"]}).dtypes
        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(value, tmpdir, "__display__0")
            assert json.loads((tmpdir / meta["file"]).read_text())["kind"] == "series"
            assert meta["columns"] == ["0"]
            CellOutput(content_type=meta["content_type"], columns=meta["columns"])

            frame = pd.DataFrame({7: [1], "b": [object()]})
            meta = serialize_value(frame, tmpdir, "__display__1")
            assert meta["columns"] == ["7", "b"]
            assert (
                list(deserialize_value(meta["content_type"], tmpdir / meta["file"]).columns)[0] == 7
            )

    def test_the_fallback_keeps_a_series_unnamed_and_a_multiindex_whole(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(pd.Series([object()]), tmpdir, "__display__0")
            assert deserialize_value(meta["content_type"], tmpdir / meta["file"]).name is None

            labels = pd.MultiIndex.from_tuples([("a", "x"), ("b", "y")])
            meta = serialize_value(
                pd.DataFrame([[1, object()]], columns=labels), tmpdir, "__display__1"
            )
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])
            assert list(loaded.columns) == [("a", "x"), ("b", "y")]

    def test_a_display_stored_with_a_frames_labels_still_opens(self, tmp_path):
        # Written before the display's names were strings: the notebook opens all the same.
        from strata.notebook.parser import parse_notebook
        from strata.notebook.runtime_state import (
            CellRuntime,
            load_runtime_state,
            save_runtime_state,
        )
        from strata.notebook.writer import add_cell_to_notebook, create_notebook

        path = create_notebook(tmp_path, "nb")
        add_cell_to_notebook(path, "c1")
        state = load_runtime_state(path)
        state.cells["c1"] = CellRuntime(
            display_outputs=[{"content_type": "arrow/ipc", "columns": [0], "rows": 1}]
        )
        save_runtime_state(path, state)
        (output,) = parse_notebook(path).get_cell("c1").display_outputs
        assert output.columns == ["0"]

    def test_deserialize_arrow_json_fallback_without_pyarrow(self, monkeypatch):
        fallback_path = None

        df = pd.DataFrame({"label": ["a", "b"]})

        def _raise_arrow_value_error(value, output_dir, variable_name):
            raise ValueError("force JSON fallback")

        monkeypatch.setattr(serializer_module, "_serialize_arrow", _raise_arrow_value_error)

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(df, tmpdir, "__display__0")
            fallback_path = tmpdir / meta["file"]

            import builtins

            real_import = builtins.__import__

            def _blocked_import(name, globals=None, locals=None, fromlist=(), level=0):
                if name == "pyarrow":
                    raise ImportError("pyarrow unavailable")
                return real_import(name, globals, locals, fromlist, level)

            monkeypatch.setattr(builtins, "__import__", _blocked_import)
            loaded = deserialize_value(meta["content_type"], fallback_path)

            assert isinstance(loaded, pd.DataFrame)
            assert loaded.to_dict(orient="records") == [{"label": "a"}, {"label": "b"}]


class TestReadingALargeInput:
    """An input is never decoded whole as text to find out it is a stream (#1718)."""

    def test_an_ipc_stream_is_not_read_as_text_first(self, tmp_path, monkeypatch):
        meta = serialize_value(pd.DataFrame({"a": range(1000)}), tmp_path, "df")
        read_text = Path.read_text
        read = []

        def _spy(self, *args, **kwargs):
            read.append(self.name)
            return read_text(self, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", _spy)
        back = deserialize_value(meta["content_type"], tmp_path / meta["file"])

        assert read == []
        assert back["a"].tolist() == list(range(1000))

    def test_the_json_fallback_is_still_read(self, tmp_path, monkeypatch):
        frame = pd.DataFrame({"a": [1, 2]})
        monkeypatch.setattr(
            serializer_module, "_serialize_arrow", lambda *a: (_ for _ in ()).throw(ValueError())
        )
        meta = serialize_value(frame, tmp_path, "__display__0")
        monkeypatch.undo()
        assert (tmp_path / meta["file"]).read_bytes()[:1] == b"{"

        back = deserialize_value(meta["content_type"], tmp_path / meta["file"])

        pd.testing.assert_frame_equal(back, frame)

    def test_an_ipc_stream_is_mapped_not_read(self, tmp_path, monkeypatch):
        import pyarrow as pa

        table = pa.table({"a": range(1000)})
        meta = serialize_value(table, tmp_path, "t")
        mapped: list[str] = []
        memory_map = pa.memory_map

        def _spy(path, *args, **kwargs):
            mapped.append(Path(path).name)
            return memory_map(path, *args, **kwargs)

        monkeypatch.setattr(pa, "memory_map", _spy)
        back = deserialize_value(meta["content_type"], tmp_path / meta["file"])

        assert mapped == [meta["file"]]
        assert back.equals(table)


class TestJsonSerialization:
    def test_serialize_dict(self):
        data = {"x": 1, "y": "hello", "z": [1, 2, 3]}

        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(data, Path(tmpdir), "data")

            assert result["content_type"] == "json/object"
            assert result["bytes"] > 0
            assert result["preview"] == data

    def test_serialize_list(self):
        data = [1, 2, 3, "hello"]

        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(data, Path(tmpdir), "lst")

            assert result["content_type"] == "json/object"
            assert result["preview"] == data

    def test_serialize_scalar(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(42, Path(tmpdir), "int_val")
            assert result["content_type"] == "json/object"

            result = serialize_value("hello", Path(tmpdir), "str_val")
            assert result["content_type"] == "json/object"

            result = serialize_value(True, Path(tmpdir), "bool_val")
            assert result["content_type"] == "json/object"

    def test_roundtrip_dict(self):
        data_orig = {"a": 1, "b": "test", "c": [1, 2, 3], "d": None}

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)

            meta = serialize_value(data_orig, tmpdir, "data")
            file_path = tmpdir / meta["file"]
            data_loaded = deserialize_value(meta["content_type"], file_path)

            assert data_loaded == data_orig


class TestImageSerialization:
    def test_serialize_repr_png_value(self):
        value = _SerializerPngDisplay()

        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(value, Path(tmpdir), "_")

            assert result["content_type"] == "image/png"
            assert result["bytes"] > 0
            assert result["inline_data_url"].startswith("data:image/png;base64,")

    def test_serialize_repr_markdown_value(self):
        value = _SerializerMarkdownDisplay()

        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(value, Path(tmpdir), "_")

            assert result["content_type"] == "text/markdown"
            assert result["bytes"] > 0
            assert result["markdown_text"] == "# Title\n\n- one\n- two"

    def test_serialize_markdown_helper(self):
        value = Markdown("## Heading")

        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(value, Path(tmpdir), "_")
            file_path = Path(tmpdir) / result["file"]

            assert result["content_type"] == "text/markdown"
            assert deserialize_value(result["content_type"], file_path) == "## Heading"

    def test_roundtrip_nested(self):
        data_orig = {
            "users": [
                {"id": 1, "name": "Alice"},
                {"id": 2, "name": "Bob"},
            ],
            "count": 2,
            "active": True,
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)

            meta = serialize_value(data_orig, tmpdir, "nested")
            file_path = tmpdir / meta["file"]
            data_loaded = deserialize_value(meta["content_type"], file_path)

            assert data_loaded == data_orig


class TestPickleSerialization:
    def test_serialize_custom_object(self):
        obj = _PickleTestCustomClass(42)

        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(obj, Path(tmpdir), "obj")

            assert result["content_type"] == "pickle/object"
            # cloudpickle is the default codec; stdlib "pickle" is opt-in via
            # STRATA_NOTEBOOK_OBJECT_CODEC.
            assert result["codec"] in {"cloudpickle", "pickle"}
            assert result["type"] == "_PickleTestCustomClass"
            assert result["bytes"] > 0

    def test_roundtrip_custom_object(self):
        obj_orig = _PickleTestMyModel("test", 123)

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)

            meta = serialize_value(obj_orig, tmpdir, "model")
            file_path = tmpdir / meta["file"]
            obj_loaded = deserialize_value(meta["content_type"], file_path)

            assert obj_loaded == obj_orig

    def test_a_values_own_code_loads_in_the_code_scope(self, tmp_path, monkeypatch):
        """A scratchpad resolves it against its project; the codec's own import does not
        look there."""
        inside: list[str] = []
        log: list[tuple[str, bool]] = []
        real_init = serializer_module._CloudPickleObjectCodec.__init__

        def codec_init(codec):
            log.append(("codec", bool(inside)))
            real_init(codec)

        @contextlib.contextmanager
        def scope():
            log.append(("scope", bool(inside)))
            inside.append("scope")
            try:
                yield
            finally:
                inside.pop()

        meta = serialize_value(_PickleTestMyModel("test", 123), tmp_path, "model")
        monkeypatch.setattr(serializer_module._CloudPickleObjectCodec, "__init__", codec_init)
        with serializer_module.resolving_code(scope):
            loaded = deserialize_value(meta["content_type"], tmp_path / meta["file"])
        assert loaded == _PickleTestMyModel("test", 123)
        # The payload loads in it; the codec's import outside it.
        assert log == [("codec", False), ("scope", False)], log
        assert serializer_module._code_scope.get() is contextlib.nullcontext

    def test_a_large_value_is_never_held_twice(self, tmp_path):
        """A model that fits in memory beside its gradients is stored in what is left."""
        size = 32 * 1024 * 1024
        value = _PickleTestMyModel(np.arange(size, dtype=np.uint8), 123)
        tracemalloc.start()
        try:
            meta = serialize_value(value, tmp_path, "model")
            _, saving = tracemalloc.get_traced_memory()
            tracemalloc.reset_peak()
            loaded = deserialize_value(meta["content_type"], tmp_path / meta["file"])
            _, loading = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert meta["content_type"] == ContentType.PICKLE_OBJECT
        assert np.array_equal(loaded.name, value.name)
        assert saving < size / 2
        assert loading < size * 1.5

    def test_a_torch_model_is_never_held_twice(self, tmp_path):
        """The same of torch's tensors, which its own pickling copies."""
        torch = pytest.importorskip("torch")
        size = 32 * 1024 * 1024
        weights = torch.arange(size // 4, dtype=torch.float32).reshape(2048, -1)
        model = torch.nn.Linear(4096, 2048, bias=False)
        model.weight = torch.nn.Parameter(weights)
        tracemalloc.start()
        try:
            meta = serialize_value([model, weights[3], model.weight], tmp_path, "model")
            _, saving = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        assert saving < size / 2
        loaded, row, tied = deserialize_value(meta["content_type"], tmp_path / meta["file"])
        assert torch.equal(loaded.weight, weights) and torch.equal(row, weights[3])
        assert tied is loaded.weight and tied.requires_grad
        loaded(torch.ones(1, 4096)).sum().backward()
        torch.optim.SGD(loaded.parameters(), lr=1.0).step()
        assert not torch.equal(loaded.weight, weights)

    def test_a_value_that_does_not_pickle_leaves_no_file(self, tmp_path):
        with pytest.raises(TypeError, match="generator"):
            serialize_value([b"x" * 100_000, (i for i in range(3))], tmp_path, "rows")
        assert list(tmp_path.iterdir()) == []

    def test_the_envelope_is_the_same_pickle_either_way(self, tmp_path):
        """A worker on another version of Strata reads this one's file, and this one its."""
        meta = serialize_value(_PickleTestMyModel("test", 123), tmp_path, "model")
        path = tmp_path / meta["file"]
        envelope = pickle.loads(path.read_bytes())
        assert set(envelope) == {serializer_module._TAG_OBJECT_CODEC, "codec", "payload"}
        assert pickle.loads(envelope["payload"]) == _PickleTestMyModel("test", 123)
        path.write_bytes(pickle.dumps(envelope, protocol=5))
        assert deserialize_value(meta["content_type"], path) == _PickleTestMyModel("test", 123)

    def test_the_code_scope_is_the_loading_threads_alone(self, tmp_path):
        """Another thread unpickling meanwhile (one an earlier cell left on a warm worker)
        does not enter it."""
        entered: list[str] = []

        @contextlib.contextmanager
        def scope():
            entered.append(threading.current_thread().name)
            yield

        meta = serialize_value(_PickleTestMyModel("test", 123), tmp_path, "model")
        with serializer_module.resolving_code(scope):
            other = threading.Thread(
                target=deserialize_value,
                args=(meta["content_type"], tmp_path / meta["file"]),
                name="other",
            )
            other.start()
            other.join()
        assert entered == [], entered

    def test_a_cell_module_that_fails_to_load_is_not_left_half_built(self, tmp_path):
        """A warm worker's next run execs it again, once what it imports is fixed."""
        name = "__strata_cell_test_half_built"
        try:
            with pytest.raises(ImportError):
                serializer_module._ensure_cell_module(
                    name, "raise ImportError('not yet')\n", tmp_path / "m.py"
                )
            assert name not in sys.modules
            module = serializer_module._ensure_cell_module(name, "VALUE = 1\n", tmp_path / "m.py")
            assert module.VALUE == 1
        finally:
            sys.modules.pop(name, None)
            linecache.cache.pop(name, None)

    def test_what_is_registered_on_a_function_is_read_by_that_function_only(self):
        """So a value only the handler reads may be missing where another function is used."""
        source = (
            "def describe(x): ...\ndef draw(x): return model\ndef helper(x): return x\n"
            "describe.register(int, draw)\n"
        )
        assert "model" in serializer_module._words_used(source, "describe")
        assert "model" not in serializer_module._words_used(source, "helper")

    def test_pickle_serialization_uses_codec_envelope(self):
        obj = _PickleTestCustomClass(42)

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(obj, tmpdir, "obj")
            file_path = tmpdir / meta["file"]

            with open(file_path, "rb") as f:
                payload = pickle.load(f)

            assert payload["__strata_object_codec__"] == "strata.notebook.object_codec.v1"
            # Default codec is cloudpickle; "pickle" is opt-in.
            assert payload["codec"] in {"cloudpickle", "pickle"}
            assert isinstance(payload["payload"], bytes)

    def test_deserialize_legacy_raw_pickle(self):
        obj = _PickleTestMyModel("legacy", 7)

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            file_path = tmpdir / "legacy.pickle"
            with open(file_path, "wb") as f:
                pickle.dump(obj, f, protocol=5)

            loaded = deserialize_value("pickle/object", file_path)
            assert loaded == obj

    def test_roundtrip_cell_instance_without_instance_state(self):
        person = _SerializerNoStatePerson()
        _mark_as_cell_module(
            _SerializerNoStatePerson,
            "class _SerializerNoStatePerson:\n"
            "    name = 'John'\n"
            "    age = 20\n"
            "\n"
            "    def __str__(self):\n"
            '        return f"{self.name}:{self.age}"\n',
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(person, tmpdir, "p")
            assert meta["content_type"] == "module/cell-instance"

            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])
            assert str(loaded) == "John:20"

    def test_roundtrip_cell_instance_with_slots(self):
        person = _SerializerSlotPerson("Ada", 10)
        _mark_as_cell_module(
            _SerializerSlotPerson,
            "class _SerializerSlotPerson:\n"
            "    __slots__ = ('name', 'age')\n"
            "\n"
            "    def __init__(self, name, age):\n"
            "        self.name = name\n"
            "        self.age = age\n"
            "\n"
            "    def __str__(self):\n"
            '        return f"{self.name}:{self.age}"\n',
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(person, tmpdir, "p")
            path = tmpdir / meta["file"]
            assert str(deserialize_value(meta["content_type"], path)) == "Ada:10"
            # As an older version of Strata wrote it.
            path.write_bytes(pickle.dumps(pickle.loads(path.read_bytes()), protocol=5))
            assert str(deserialize_value(meta["content_type"], path)) == "Ada:10"

    def test_roundtrip_cell_instance_with_inherited_slots(self):
        person = _SerializerDerivedSlotPerson("Grace", 30)
        _mark_as_cell_module(
            _SerializerDerivedSlotPerson,
            "class _SerializerBaseSlotPerson:\n"
            "    __slots__ = ('name',)\n"
            "\n"
            "    def __init__(self, name):\n"
            "        self.name = name\n"
            "\n"
            "class _SerializerDerivedSlotPerson(_SerializerBaseSlotPerson):\n"
            "    __slots__ = ('age',)\n"
            "\n"
            "    def __init__(self, name, age):\n"
            "        super().__init__(name)\n"
            "        self.age = age\n"
            "\n"
            "    def __str__(self):\n"
            '        return f"{self.name}:{self.age}"\n',
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(person, tmpdir, "p")
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])

            assert str(loaded) == "Grace:30"

    def test_roundtrip_cell_instance_with_custom_state_methods(self):
        person = _SerializerCustomStatePerson("Lin", 41)
        _mark_as_cell_module(
            _SerializerCustomStatePerson,
            "class _SerializerCustomStatePerson:\n"
            "    def __init__(self, name, age):\n"
            "        self.name = name\n"
            "        self.age = age\n"
            "        self.restored = False\n"
            "\n"
            "    def __getstate__(self):\n"
            "        return {'payload': f'{self.name}|{self.age}'}\n"
            "\n"
            "    def __setstate__(self, state):\n"
            "        self.name, age = state['payload'].split('|')\n"
            "        self.age = int(age)\n"
            "        self.restored = True\n"
            "\n"
            "    def __str__(self):\n"
            '        return f"{self.name}:{self.age}:{self.restored}"\n',
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(person, tmpdir, "p")
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])

            assert str(loaded) == "Lin:41:True"

    def test_serialize_unpicklable_returns_error(self):
        # Lambdas defined locally can't be pickled
        def func(x):
            return x + 1

        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(func, Path(tmpdir), "func")

            assert result.get("error") is not None or result["content_type"] == "pickle/object"

    def test_deserialize_invalid_cell_module_descriptor(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            file_path = tmpdir / "broken.cell_module.json"
            file_path.write_text(
                json.dumps({"module_name": "broken", "source": "x = 1"}),
                encoding="utf-8",
            )

            with pytest.raises(ValueError, match="Invalid exported notebook module descriptor"):
                deserialize_value("module/cell", file_path)

    def test_a_cells_older_exports_load_as_one_module(self, tmp_path, monkeypatch):
        """Each name used to have a module of its own, and so a class of its own."""
        source = "class Old:\n    pass\ndef is_old(x):\n    return isinstance(x, Old)"
        loaded, stored = {}, {}
        for name in ("Old", "is_old"):
            path = tmp_path / f"{name}.cell_module.json"
            path.write_text(
                json.dumps(
                    {
                        "module_name": f"nb_book_c0de_{name}_0123456789ab_01234567",
                        "symbol_name": name,
                        "source": source,
                        "filename": "<cell c0de: its definitions>",
                    }
                ),
                encoding="utf-8",
            )
            with monkeypatch.context() as before:
                before.setattr(serializer_module, "_shared_module_name", lambda name, _: name)
                stored[name] = deserialize_value("module/cell", path)
            loaded[name] = deserialize_value("module/cell", path)
        kept = serialize_value(stored["Old"](), tmp_path, "kept")
        listed = serialize_value([stored["Old"]()], tmp_path, "listed")

        assert loaded["Old"].__module__ == "nb_book_c0de_0123456789ab_01234567"
        old = deserialize_value(kept["content_type"], tmp_path / kept["file"])
        [other] = deserialize_value(listed["content_type"], tmp_path / listed["file"])
        for value in (loaded["Old"](), old, other):
            assert loaded["is_old"](value)
            assert isinstance(value, loaded["Old"])

    def test_deserialize_missing_cell_module_symbol(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            file_path = tmpdir / "broken.cell_module.json"
            file_path.write_text(
                json.dumps(
                    {
                        "module_name": "broken_symbol_module",
                        "symbol_name": "missing",
                        "source": "x = 1",
                    }
                ),
                encoding="utf-8",
            )

            with pytest.raises(ValueError, match="does not define 'missing'"):
                deserialize_value("module/cell", file_path)

    def test_deserialize_invalid_cell_instance_payload(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            file_path = tmpdir / "broken.cell_instance.pickle"
            with open(file_path, "wb") as f:
                pickle.dump({"module_name": "broken"}, f, protocol=5)

            with pytest.raises(ValueError, match="Invalid notebook-exported instance descriptor"):
                deserialize_value("module/cell-instance", file_path)

    def test_deserialize_invalid_cell_instance_state_payload(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            file_path = tmpdir / "broken.cell_instance.pickle"
            with open(file_path, "wb") as f:
                pickle.dump(
                    {
                        "module_name": "broken_state_module",
                        "class_name": "_SerializerNoStatePerson",
                        "source": (
                            "class _SerializerNoStatePerson:\n    name = 'John'\n    age = 20\n"
                        ),
                        "state_codec": 123,
                        "state_payload": b"broken",
                    },
                    f,
                    protocol=5,
                )

            with pytest.raises(
                ValueError,
                match="Invalid notebook-exported instance state payload",
            ):
                deserialize_value("module/cell-instance", file_path)


class TestContentTypeDetection:
    def test_detect_dataframe(self):
        from strata.notebook.serializer import detect_content_type

        df = pd.DataFrame({"a": [1, 2, 3]})
        assert detect_content_type(df) == "arrow/ipc"

    def test_detect_arrow_table(self):
        from strata.notebook.serializer import detect_content_type

        table = pa.table({"a": [1, 2, 3]})
        assert detect_content_type(table) == "arrow/ipc"

    def test_detect_dict(self):
        from strata.notebook.serializer import detect_content_type

        assert detect_content_type({"a": 1}) == "json/object"

    def test_detect_list(self):
        from strata.notebook.serializer import detect_content_type

        assert detect_content_type([1, 2, 3]) == "json/object"

    def test_detect_scalar(self):
        from strata.notebook.serializer import detect_content_type

        assert detect_content_type(42) == "json/object"
        assert detect_content_type("hello") == "json/object"
        assert detect_content_type(True) == "json/object"

    def test_detect_custom_object(self):
        from strata.notebook.serializer import detect_content_type

        class MyClass:
            pass

        assert detect_content_type(MyClass()) == "pickle/object"

    def test_detect_ndarray_goes_to_arrow_ipc(self):
        import numpy as np

        from strata.notebook.serializer import detect_content_type

        assert detect_content_type(np.array([1, 2, 3])) == "arrow/ipc"
        assert detect_content_type(np.zeros((2, 3))) == "arrow/ipc"

    def test_detect_numpy_scalar_goes_to_arrow_ipc(self):
        import numpy as np

        from strata.notebook.serializer import detect_content_type

        assert detect_content_type(np.int64(42)) == "arrow/ipc"
        assert detect_content_type(np.float64(1.5)) == "arrow/ipc"

    def test_detect_typed_primitives_go_to_arrow_ipc(self):
        from datetime import datetime, timedelta
        from uuid import uuid4

        from strata.notebook.serializer import detect_content_type

        assert detect_content_type(datetime.now()) == "arrow/ipc"
        assert detect_content_type(date.today()) == "arrow/ipc"
        assert detect_content_type(timedelta(seconds=1)) == "arrow/ipc"
        assert detect_content_type(Decimal("3.14")) == "arrow/ipc"
        assert detect_content_type(b"bytes") == "arrow/ipc"
        assert detect_content_type(uuid4()) == "arrow/ipc"
        assert detect_content_type(1 + 2j) == "arrow/ipc"


class TestUnifiedArrowCodec:
    """Round-trip tests for the unified arrow/ipc content type."""

    def test_roundtrip_ndarray_1d(self):
        import numpy as np

        with tempfile.TemporaryDirectory() as tmp:
            arr = np.array([1, 2, 3, 4, 5])
            meta = serialize_value(arr, tmp, "x")
            assert meta["content_type"] == "arrow/ipc"
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
            assert isinstance(back, np.ndarray)
            assert back.shape == arr.shape
            assert back.dtype == arr.dtype
            assert (back == arr).all()

    def test_roundtrip_ndarray_multidim(self):
        import numpy as np

        with tempfile.TemporaryDirectory() as tmp:
            arr = np.arange(24, dtype=np.float32).reshape(2, 3, 4)
            meta = serialize_value(arr, tmp, "x")
            assert meta["content_type"] == "arrow/ipc"
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
            assert back.shape == (2, 3, 4)
            assert back.dtype == np.float32
            assert (back == arr).all()

    def test_roundtrip_numpy_scalar(self):
        import numpy as np

        with tempfile.TemporaryDirectory() as tmp:
            meta = serialize_value(np.int64(42), tmp, "x")
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
            # Numpy flavor is lost on round-trip; equality is preserved.
            assert back == 42

    def test_roundtrip_datetime(self):
        from datetime import datetime

        with tempfile.TemporaryDirectory() as tmp:
            dt = datetime(2026, 4, 16, 12, 34, 56)
            meta = serialize_value(dt, tmp, "x")
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
            assert isinstance(back, datetime)
            assert back == dt

    def test_roundtrip_date(self):
        with tempfile.TemporaryDirectory() as tmp:
            d = date(2026, 4, 16)
            meta = serialize_value(d, tmp, "x")
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
            assert back == d

    def test_roundtrip_decimal(self):
        with tempfile.TemporaryDirectory() as tmp:
            v = Decimal("3.14159")
            meta = serialize_value(v, tmp, "x")
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
            assert isinstance(back, Decimal)
            assert back == v

    def test_roundtrip_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            v = b"hello world"
            meta = serialize_value(v, tmp, "x")
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
            assert back == v

    def test_roundtrip_uuid(self):
        from uuid import UUID, uuid4

        with tempfile.TemporaryDirectory() as tmp:
            v = uuid4()
            meta = serialize_value(v, tmp, "x")
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
            assert isinstance(back, UUID)
            assert back == v

    def test_roundtrip_complex(self):
        with tempfile.TemporaryDirectory() as tmp:
            v = 3.0 + 4.0j
            meta = serialize_value(v, tmp, "x")
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
            assert isinstance(back, complex)
            assert back == v

    def test_roundtrip_dataframe_preserves_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            df = pd.DataFrame({"a": [1, 2], "b": [3.0, 4.0]})
            meta = serialize_value(df, tmp, "x")
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
            assert isinstance(back, pd.DataFrame)
            assert back.equals(df)

    def test_roundtrip_series_preserves_name(self):
        with tempfile.TemporaryDirectory() as tmp:
            s = pd.Series([1, 2, 3], name="my_series")
            meta = serialize_value(s, tmp, "x")
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
            assert isinstance(back, pd.Series)
            assert back.name == "my_series"
            assert list(back) == [1, 2, 3]

    def test_roundtrip_series_falsy_and_typed_names(self):
        """Falsy names (0, "", False) and int names survive with value and type intact."""
        for name in (0, "", False, 5, None, 2.5):
            with tempfile.TemporaryDirectory() as tmp:
                s = pd.Series([1, 2], name=name)
                meta = serialize_value(s, tmp, "x")
                back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])
                assert isinstance(back, pd.Series)
                assert back.name == name and type(back.name) is type(name), (
                    f"name {name!r} round-tripped as {back.name!r}"
                )


class TestLargeDataFrames:
    def test_serialize_large_dataframe(self):
        df = pd.DataFrame(
            {
                "id": range(1000),
                "value": [float(i) * 1.5 for i in range(1000)],
                "category": ["A", "B", "C"] * 333 + ["A"],
            }
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)

            meta = serialize_value(df, tmpdir, "large")

            assert meta["content_type"] == "arrow/ipc"
            assert meta["rows"] == 1000
            assert len(meta["preview"]) == 20

            file_path = tmpdir / meta["file"]
            df_loaded = deserialize_value(meta["content_type"], file_path)
            if isinstance(df_loaded, pa.Table):
                df_loaded = df_loaded.to_pandas()

            pd.testing.assert_frame_equal(df_loaded, df)


class TestRdsArtifactRefusal:
    """``application/x-r-rds`` artifacts are R-only: Python deserialization fails loudly.

    Python has no RDS reader, so the error must point the user back to R for an
    Arrow re-export rather than say "Unknown content type" or return raw bytes.
    """

    def test_content_type_registered(self):
        # Both tables need the RDS entry so executor._store_outputs's ``.rds`` ingestion
        # and the deserializer's dispatch stay in sync.
        assert ContentType.RDS_OBJECT == "application/x-r-rds"
        assert EXT_TO_CONTENT_TYPE[".rds"] == ContentType.RDS_OBJECT

    def test_deserialize_rds_raises_structured_error(self, tmp_path):
        rds_path = tmp_path / "model.rds"
        rds_path.write_bytes(b"\x1f\x8b\x08\x00fakerds")

        with pytest.raises(StrataRArtifactError) as excinfo:
            deserialize_value(ContentType.RDS_OBJECT, rds_path)

        err = excinfo.value
        assert err.code == "R_ONLY_ARTIFACT"
        assert err.file_path == rds_path
        # The default message (the harness fills in the variable name) points the user
        # at the fix.
        assert "saveRDS" in str(err)
        assert "data.frame" in str(err)

    def test_deserialize_rds_raises_via_raw_string_content_type(self, tmp_path):
        # Callers outside the notebook package pass the raw content-type string; both
        # forms must dispatch to the same handler.
        rds_path = tmp_path / "obj.rds"
        rds_path.write_bytes(b"rds")

        with pytest.raises(StrataRArtifactError):
            deserialize_value("application/x-r-rds", rds_path)

    def test_error_carries_variable_name_when_set(self, tmp_path):
        rds_path = tmp_path / "fit.rds"
        rds_path.write_bytes(b"rds")

        err = StrataRArtifactError(rds_path, variable_name="fit")

        assert err.variable_name == "fit"
        assert "fit" in str(err)


class TestPolarsSerialization:
    """polars values round-trip through arrow/ipc, degrading to pandas when polars is absent."""

    def test_detect_polars_dataframe_goes_to_arrow_ipc(self):
        pl = pytest.importorskip("polars")
        df = pl.DataFrame({"a": [1, 2, 3], "b": [4.0, 5.0, 6.0]})

        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(df, Path(tmpdir), "df")

        assert result["content_type"] == ContentType.ARROW_IPC
        assert result["rows"] == 3
        assert result["columns"] == ["a", "b"]

    def test_roundtrip_polars_dataframe(self):
        pl = pytest.importorskip("polars")
        orig = pl.DataFrame({"id": [1, 2, 3], "name": ["a", "b", "c"]})

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(orig, tmpdir, "data")
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])

        assert isinstance(loaded, pl.DataFrame)
        assert loaded.equals(orig)

    def test_roundtrip_polars_series_preserves_name(self):
        pl = pytest.importorskip("polars")
        orig = pl.Series("temps", [10, 20, 30])

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(orig, tmpdir, "s")
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])

        assert isinstance(loaded, pl.Series)
        assert loaded.name == "temps"
        assert loaded.to_list() == [10, 20, 30]

    def test_polars_degrades_to_pandas_when_polars_absent(self, monkeypatch):
        """Pandas beats pickle here: unpickling a polars value would need polars."""
        pl = pytest.importorskip("polars")
        orig = pl.DataFrame({"a": [1, 2], "b": [3, 4]})

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(orig, tmpdir, "data")
            # Simulate polars missing on the read side.
            monkeypatch.setitem(__import__("sys").modules, "polars", None)
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])

        assert isinstance(loaded, pd.DataFrame)
        assert list(loaded.columns) == ["a", "b"]


# Real torch / jax are too heavy for CI, so these use API-compatible stub modules.
# Array conversion still runs through the shared numpy tensor codec.
@pytest.fixture
def fake_torch(monkeypatch):
    import sys
    import types

    import numpy as np

    mod = types.ModuleType("torch")

    class Tensor:
        def __init__(self, arr):
            self._arr = np.asarray(arr)

        def detach(self):
            return self

        def cpu(self):
            return self

        def numpy(self):
            return self._arr

        def __dlpack__(self, *args, **kwargs):
            # Real torch.Tensor exports DLPack. Without it the generic dlpack rule never
            # matches and the tests below would pass with the rule order reversed.
            return self._arr.__dlpack__(*args, **kwargs)

        def __dlpack_device__(self):
            return self._arr.__dlpack_device__()

    mod.Tensor = Tensor
    mod.from_numpy = Tensor
    monkeypatch.setitem(sys.modules, "torch", mod)
    return mod


@pytest.fixture
def fake_jax(monkeypatch):
    import sys
    import types

    import numpy as np

    jax_mod = types.ModuleType("jax")
    jnp_mod = types.ModuleType("jax.numpy")

    class Array:
        def __init__(self, arr):
            self._arr = np.asarray(arr)

        @property
        def dtype(self):
            # Real jax.Arrays expose dtype, and the read path compares it
            # against the stored one to catch a silent narrowing.
            return self._arr.dtype

        def __array__(self, dtype=None):
            return self._arr if dtype is None else self._arr.astype(dtype)

        def __dlpack__(self, *args, **kwargs):
            # As with the torch fake: real jax.Arrays export DLPack, and
            # omitting it would leave the rule ordering untested.
            return self._arr.__dlpack__(*args, **kwargs)

        def __dlpack_device__(self):
            return self._arr.__dlpack_device__()

    jax_mod.Array = Array
    jnp_mod.asarray = Array
    monkeypatch.setitem(sys.modules, "jax", jax_mod)
    monkeypatch.setitem(sys.modules, "jax.numpy", jnp_mod)
    return jax_mod


@pytest.fixture
def fake_jax_x64(monkeypatch):
    """A jax whose ``asarray`` silently narrows 64-bit dtypes while ``mod.x64`` is False.

    Flipping ``mod.x64`` models the real bug: x64 on where a cell wrote, off in a reader
    that imported jax before the notebook's ``[env]`` applied.
    """
    import sys
    import types

    import numpy as np

    _NARROWED = {
        np.dtype("float64"): np.dtype("float32"),
        np.dtype("complex128"): np.dtype("complex64"),
        np.dtype("int64"): np.dtype("int32"),
    }

    jax_mod = types.ModuleType("jax")
    jnp_mod = types.ModuleType("jax.numpy")
    jax_mod.x64 = True

    class Array:
        def __init__(self, arr):
            arr = np.asarray(arr)
            if not jax_mod.x64 and arr.dtype in _NARROWED:
                arr = arr.astype(_NARROWED[arr.dtype])
            self._arr = arr

        @property
        def dtype(self):
            return self._arr.dtype

        def __array__(self, dtype=None):
            return self._arr if dtype is None else self._arr.astype(dtype)

        def __dlpack__(self, *args, **kwargs):
            return self._arr.__dlpack__(*args, **kwargs)

        def __dlpack_device__(self):
            return self._arr.__dlpack_device__()

    class _Config:
        """Real jax lets x64 be switched on after import; so does this."""

        def update(self, name, value):
            if name == "jax_enable_x64":
                jax_mod.x64 = bool(value)

    jax_mod.config = _Config()
    jax_mod.Array = Array
    jnp_mod.asarray = Array
    monkeypatch.setitem(sys.modules, "jax", jax_mod)
    monkeypatch.setitem(sys.modules, "jax.numpy", jnp_mod)
    return jax_mod


class TestJaxPrecisionGuard:
    """What a cell stores is what the next cell receives.

    A 64-bit jax.Array exists only where x64 was enabled; x64 is settable after
    import, so the reader turns it on rather than narrowing or refusing. Complex
    arrays are covered because Arrow has no complex type and they ride this path.
    """

    @pytest.mark.parametrize("dtype", ["float64", "int64", "complex128"])
    def test_a_64_bit_array_survives_a_reader_that_started_without_x64(
        self, fake_jax_x64, tmp_path, dtype
    ):
        import numpy as np

        from strata.notebook import serializer

        original = fake_jax_x64.Array(np.arange(4, dtype=np.dtype(dtype)))
        assert original.dtype == np.dtype(dtype), "written where x64 was on"
        payload = serializer.serialize_value(original, tmp_path, "arr")

        fake_jax_x64.x64 = False  # the reading process imported jax too early
        loaded = serializer.deserialize_value(payload["content_type"], tmp_path / payload["file"])

        assert loaded.dtype == np.dtype(dtype), "the consumer must get what the producer stored"
        assert isinstance(loaded, fake_jax_x64.Array)

    def test_a_dtype_jax_cannot_represent_raises_rather_than_narrowing(
        self, fake_jax_x64, tmp_path
    ):
        """The backstop: if enabling x64 does not repair it, never return a narrowed value."""
        import numpy as np

        from strata.notebook import serializer

        original = fake_jax_x64.Array(np.arange(4, dtype=np.float64))
        payload = serializer.serialize_value(original, tmp_path, "arr")

        fake_jax_x64.x64 = False
        fake_jax_x64.config.update = lambda *a, **k: None  # the switch does not help

        with pytest.raises(serializer.StrataPrecisionError) as excinfo:
            serializer.deserialize_value(payload["content_type"], tmp_path / payload["file"])

        assert excinfo.value.stored_dtype == "float64"
        assert excinfo.value.reconstructed_dtype == "float32"

    def test_throwing_the_switch_is_reported(self, fake_jax_x64, tmp_path, monkeypatch):
        """Flipping x64 changes the whole process, and later cells' provenance does not record it.

        So the author is told, and pointed at the notebook's env, where it is hashed.
        """
        import numpy as np

        from strata.notebook import serializer

        monkeypatch.setattr(serializer, "_x64_enabled_here", False)
        assert serializer.x64_was_enabled_here() is False

        original = fake_jax_x64.Array(np.arange(4, dtype=np.float64))
        payload = serializer.serialize_value(original, tmp_path, "arr")
        fake_jax_x64.x64 = False
        serializer.deserialize_value(payload["content_type"], tmp_path / payload["file"])

        assert serializer.x64_was_enabled_here() is True
        assert "JAX_ENABLE_X64" in serializer.X64_NOTE, (
            "the note has to name the setting that makes this deliberate"
        )

    def test_a_reader_that_never_needed_it_reports_nothing(
        self, fake_jax_x64, tmp_path, monkeypatch
    ):
        """Otherwise the note would appear in notebooks that never needed the switch."""
        import numpy as np

        from strata.notebook import serializer

        monkeypatch.setattr(serializer, "_x64_enabled_here", False)

        original = fake_jax_x64.Array(np.arange(4, dtype=np.float32))
        payload = serializer.serialize_value(original, tmp_path, "arr")
        fake_jax_x64.x64 = False
        serializer.deserialize_value(payload["content_type"], tmp_path / payload["file"])

        assert serializer.x64_was_enabled_here() is False

    def test_a_dtype_that_survives_is_returned_unchanged(self, fake_jax_x64, tmp_path):
        """The guard is about narrowing, not about jax reconstruction."""
        import numpy as np

        from strata.notebook import serializer

        original = fake_jax_x64.Array(np.arange(4, dtype=np.float32))
        payload = serializer.serialize_value(original, tmp_path, "arr")

        fake_jax_x64.x64 = False
        loaded = serializer.deserialize_value(payload["content_type"], tmp_path / payload["file"])

        assert isinstance(loaded, fake_jax_x64.Array)
        assert loaded.dtype == np.dtype("float32")


class TestComplexArrayEncoding:
    """Complex arrays travel as interleaved real/imag on the tensor path.

    Pickle records no dtype, so a complex128 read under a jax without x64 would
    become complex64 with no evidence of the change.
    """

    @pytest.mark.parametrize("dtype", ["complex64", "complex128"])
    def test_complex_arrays_round_trip_through_arrow(self, tmp_path, dtype):
        import numpy as np

        from strata.notebook import serializer

        original = (np.arange(6) + 1j * np.arange(6)).astype(dtype).reshape(2, 3)
        payload = serializer.serialize_value(original, tmp_path, "arr")

        assert payload["content_type"] == "arrow/ipc", "must not fall back to pickle"

        loaded = serializer.deserialize_value(payload["content_type"], tmp_path / payload["file"])
        assert loaded.dtype == np.dtype(dtype)
        assert loaded.shape == original.shape
        np.testing.assert_array_equal(loaded, original)


class TestTensorLibrarySerialization:
    """torch and jax arrays round-trip to their origin type via the _META_SOURCE tag."""

    def test_detect_torch_tensor_goes_to_arrow_ipc(self, fake_torch):
        import numpy as np

        tensor = fake_torch.Tensor(np.arange(6).reshape(2, 3))

        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value(tensor, Path(tmpdir), "t")

        assert result["content_type"] == ContentType.ARROW_IPC

    def test_roundtrip_torch_tensor(self, fake_torch):
        import numpy as np

        orig = fake_torch.Tensor(np.arange(6, dtype=np.float32).reshape(2, 3))

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(orig, tmpdir, "t")
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])

        assert isinstance(loaded, fake_torch.Tensor)
        np.testing.assert_array_equal(loaded.numpy(), orig.numpy())

    def test_a_loaded_torch_tensor_owns_writable_memory(self, fake_torch):
        """torch cannot mark a tensor read-only, so one over Arrow's buffer would let an
        in-place op write memory the tensor does not own (and torch warns in the cell)."""
        import numpy as np

        orig = fake_torch.Tensor(np.arange(6, dtype=np.float32).reshape(2, 3))

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(orig, tmpdir, "t")
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])

        assert loaded.numpy().flags.writeable

    def test_torch_tensor_degrades_to_ndarray_when_torch_absent(self, fake_torch):
        import sys

        import numpy as np

        orig = fake_torch.Tensor(np.arange(4.0).reshape(2, 2))
        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(orig, tmpdir, "t")
            del sys.modules["torch"]  # reader has no torch
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])

        assert isinstance(loaded, np.ndarray)
        np.testing.assert_array_equal(loaded, np.arange(4.0).reshape(2, 2))

    def test_roundtrip_jax_array(self, fake_jax):
        import numpy as np

        orig = fake_jax.Array(np.arange(4, dtype=np.int64).reshape(2, 2))

        with tempfile.TemporaryDirectory() as tmpdir:
            tmpdir = Path(tmpdir)
            meta = serialize_value(orig, tmpdir, "a")
            loaded = deserialize_value(meta["content_type"], tmpdir / meta["file"])

        assert isinstance(loaded, fake_jax.Array)
        np.testing.assert_array_equal(np.asarray(loaded), np.asarray(orig))

    def test_a_jax_random_key_is_pickled_without_a_warning(
        self, fake_jax, monkeypatch, tmp_path, caplog
    ):
        """It is a ``jax.Array`` too, of a type that NumPy does not know."""

        class Key:
            dtype = "key<fry>"
            seed = 3

        monkeypatch.setattr(fake_jax, "Array", Key)
        meta = serialize_value(Key(), tmp_path, "key")

        assert meta["content_type"] == ContentType.PICKLE_OBJECT
        assert deserialize_value(meta["content_type"], tmp_path / meta["file"]).seed == 3
        assert not caplog.records


class TestArrowTypeRegistry:
    """The detection registry is the single source of truth for arrow routing."""

    def test_unknown_type_still_pickles(self):
        # Not arrow-representable, JSON-safe, or a module/cell type, so it falls through
        # to the pickle catch-all.
        with tempfile.TemporaryDirectory() as tmpdir:
            result = serialize_value({1, 2, 3}, Path(tmpdir), "x")
        assert result["content_type"] == ContentType.PICKLE_OBJECT

    @pytest.mark.parametrize("value", [3, {"a": 1}, {1, 2}, b"x"])
    def test_a_plain_value_needs_no_numpy(self, value, tmp_path, monkeypatch):
        """A new notebook's environment has pyarrow and not NumPy."""
        monkeypatch.setitem(sys.modules, "numpy", None)
        meta = serialize_value(value, tmp_path, "x")
        assert deserialize_value(meta["content_type"], tmp_path / meta["file"]) == value

    def test_every_rule_predicate_is_callable(self):
        # Guards against registry drift (a rule missing one of its halves).
        for rule in serializer_module._ARROW_TYPE_RULES:
            assert callable(rule.matches)
            assert callable(rule.to_table)


class _CapsuleOnlyTable:
    """A table type pyarrow has never heard of, exporting only the capsule.

    Nothing in the registry names it, so serializing as Arrow proves
    ``_matches_arrow_capsule`` alone did the routing.
    """

    def __init__(self, table):
        self._table = table

    def __arrow_c_stream__(self, requested_schema=None):
        return self._table.__arrow_c_stream__(requested_schema)


class _HostileProxy:
    """A stand-in for a detached-session proxy whose ``__getattr__`` raises RuntimeError.

    ``hasattr`` swallows only AttributeError, so an instance-level probe would
    raise out of the assertion instead of returning the wrong answer.
    """

    def __getattr__(self, name):
        raise RuntimeError(f"session detached; cannot load {name!r}")


class _DeviceArrayStub:
    """A dlpack exporter whose buffer lives somewhere numpy cannot read.

    Module level so the pickle fallback takes cloudpickle's by-reference path, as
    a real cell variable would.
    """

    def __dlpack__(self, *args, **kwargs):
        raise BufferError("cannot export a device buffer to host memory")

    def __dlpack_device__(self):
        return (2, 0)  # kDLCUDA


class _DlpackOnlyArray:
    """An array type exporting only ``__dlpack__``, standing in for cupy / mlx."""

    def __init__(self, arr):
        self._arr = arr

    def __dlpack__(self, *args, **kwargs):
        return self._arr.__dlpack__(*args, **kwargs)

    def __dlpack_device__(self):
        return self._arr.__dlpack_device__()


@contextlib.contextmanager
def _capture_serializer_logs():
    """Collect this module's log records.

    ``caplog`` cannot see them: the ``strata`` logger sets ``propagate = False``.
    """
    records: list[logging.LogRecord] = []
    logger = logging.getLogger("strata.notebook.serializer")
    handler = logging.Handler()
    handler.emit = records.append
    logger.addHandler(handler)
    try:
        yield records
    finally:
        logger.removeHandler(handler)


class _CountingCapsuleTable:
    """A capsule exporter that counts stream pulls, standing in for a lazy query handle.

    The count says whether a value was written once or twice.
    """

    def __init__(self, table):
        self._table = table
        self.stream_pulls = 0

    def __arrow_c_stream__(self, requested_schema=None):
        self.stream_pulls += 1
        return self._table.__arrow_c_stream__(requested_schema)


class TestDisplayValueDeduplication:
    """A cell's last expression is often one of its own variables."""

    def test_display_that_is_a_variable_reuses_the_variable_payload(self):
        value = _CountingCapsuleTable(pa.table({"a": [1, 2, 3]}))

        with tempfile.TemporaryDirectory() as tmp:
            var = serialize_value(value, tmp, "frame")
            display = serializer_module.serialize_display_value(value, tmp, 0, [(value, var)])
            written = sorted(f.name for f in Path(tmp).iterdir())

        # One conversion, one file, and the display points at it.
        assert value.stream_pulls == 1
        assert written == ["frame.arrow"]
        assert display["file"] == var["file"]
        assert display["content_type"] == var["content_type"]

    def test_a_distinct_value_is_still_written(self):
        var_value = _CountingCapsuleTable(pa.table({"a": [1]}))
        display_value = _CountingCapsuleTable(pa.table({"b": [2]}))

        with tempfile.TemporaryDirectory() as tmp:
            var = serialize_value(var_value, tmp, "frame")
            display = serializer_module.serialize_display_value(
                display_value, tmp, 0, [(var_value, var)]
            )
            back = deserialize_value(display["content_type"], Path(tmp) / display["file"])

        assert display["file"] == "__display__0.arrow"
        assert display["file"] != var["file"]
        assert back.column_names == ["b"]

    def test_a_display_only_content_type_is_not_reused(self):
        # A figure is pickle/object as a variable and image/png as a display (the display
        # name unlocks a detection path). Reusing on identity alone would store the pickle
        # as the display and the UI would render nothing.
        value = _SerializerPngDisplay()

        with tempfile.TemporaryDirectory() as tmp:
            var = serialize_value(value, tmp, "fig")
            display = serializer_module.serialize_display_value(value, tmp, 0, [(value, var)])

        assert var["content_type"] == ContentType.PICKLE_OBJECT
        assert display["content_type"] == ContentType.IMAGE_PNG
        assert display["file"] != var["file"]

    def test_reuse_survives_a_drained_one_shot_source(self):
        # The case the __next__ guard cannot catch: a wrapper presenting the
        # capsule over a one-shot reader without being an iterator. The first
        # write drains it; reuse means the display never asks again, so the
        # zero-row second artifact cannot happen.
        table = pa.table({"a": [1, 2, 3]})
        reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches())
        value = _CountingCapsuleTable(reader)

        with tempfile.TemporaryDirectory() as tmp:
            var = serialize_value(value, tmp, "stream")
            display = serializer_module.serialize_display_value(value, tmp, 0, [(value, var)])

        assert var["rows"] == 3
        assert display["rows"] == 3


class TestGenericArrowProtocols:
    """The two hatches that keep unknown libraries out of the pickle path."""

    def test_capsule_only_type_serializes_as_arrow(self):
        value = _CapsuleOnlyTable(pa.table({"a": [1, 2, 3], "b": ["x", "y", "z"]}))
        with tempfile.TemporaryDirectory() as tmp:
            meta = serialize_value(value, tmp, "v")
            assert meta["content_type"] == ContentType.ARROW_IPC
            assert meta["rows"] == 3
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])

        # A pa.Table, not pandas: the reader's untagged default is to_pandas(),
        # so this asserts the capsule source tag is both written and honoured.
        assert isinstance(back, pa.Table)
        assert back.column("a").to_pylist() == [1, 2, 3]
        assert back.column("b").to_pylist() == ["x", "y", "z"]

    def test_dlpack_only_type_serializes_as_arrow(self):
        import numpy as np

        arr = np.arange(24, dtype=np.float32).reshape(2, 3, 4)
        with tempfile.TemporaryDirectory() as tmp:
            meta = serialize_value(_DlpackOnlyArray(arr), tmp, "v")
            assert meta["content_type"] == ContentType.ARROW_IPC
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])

        assert isinstance(back, np.ndarray)
        assert back.shape == (2, 3, 4)
        assert back.dtype == np.float32
        assert (back == arr).all()

    def test_duckdb_relation_serializes_as_arrow(self):
        # The real-world case for the capsule rule, with no shim: a duckdb relation is
        # not picklable.
        duckdb = pytest.importorskip("duckdb")

        rel = duckdb.sql("SELECT 1 AS a UNION ALL SELECT 2 ORDER BY a")
        with tempfile.TemporaryDirectory() as tmp:
            meta = serialize_value(rel, tmp, "v")
            assert meta["content_type"] == ContentType.ARROW_IPC
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])

        assert back.column("a").to_pylist() == [1, 2]

    def test_named_rules_still_win_over_the_generic_ones(self):
        # pandas / polars frames export __arrow_c_stream__ and ndarrays export
        # __dlpack__, so the generic rules can only sit at the end of the
        # registry. Reordering them ahead of the named rules downgrades all
        # three of these to pa.Table / ndarray, which is what this pins.
        import numpy as np

        values = {
            "df": pd.DataFrame({"a": [1, 2]}),
            "arr": np.array([1.5, 2.5]),
            # A RecordBatch exports the capsule too, and the generic rule would hand it back
            # as a pa.Table: the same identity loss, just quieter.
            "batch": pa.record_batch({"a": [1, 2]}),
        }
        pl = pytest.importorskip("polars")
        values["pdf"] = pl.DataFrame({"a": [1, 2]})
        values["pseries"] = pl.Series("n", [1, 2])

        with tempfile.TemporaryDirectory() as tmp:
            back = {}
            for name, value in values.items():
                meta = serialize_value(value, tmp, name)
                back[name] = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])

        assert isinstance(back["df"], pd.DataFrame)
        assert isinstance(back["arr"], np.ndarray)
        assert isinstance(back["batch"], pa.RecordBatch)
        assert isinstance(back["pdf"], pl.DataFrame)
        assert isinstance(back["pseries"], pl.Series)
        assert back["pseries"].name == "n"

    def test_one_shot_reader_is_left_on_the_pickle_path(self):
        # A RecordBatchReader is consumed by reading, and the harness serializes a value
        # twice when it is also the display output, so routing it through Arrow would
        # silently store a zero-row second artifact. Refusing keeps the failure visible.
        table = pa.table({"a": [1, 2, 3]})
        reader = pa.RecordBatchReader.from_batches(table.schema, table.to_batches())

        assert hasattr(reader, "__arrow_c_stream__")
        assert serializer_module._matches_arrow_capsule(reader) is False

        with tempfile.TemporaryDirectory() as tmp:
            with pytest.raises(TypeError):
                serialize_value(reader, tmp, "v")

        # Still readable afterwards: refusing it did not consume the stream.
        assert reader.read_all().num_rows == 3

    def test_class_objects_are_not_mistaken_for_their_instances(self):
        # ``Frame = pd.DataFrame`` binds a class, which carries its instances'
        # protocol methods. Detecting it as tabular sends it down the Arrow
        # path to fail, and the value is not tabular at all.
        import numpy as np

        assert serializer_module._matches_arrow_capsule(pd.DataFrame) is False
        assert serializer_module._matches_dlpack(np.ndarray) is False

        with tempfile.TemporaryDirectory() as tmp:
            meta = serialize_value(pd.DataFrame, tmp, "Frame")
            back = deserialize_value(meta["content_type"], Path(tmp) / meta["file"])

        assert meta["content_type"] == ContentType.PICKLE_OBJECT
        assert back is pd.DataFrame

    def test_hostile_getattr_is_never_invoked_by_detection(self):
        # An instance-level hasattr runs the object's __getattr__; a proxy raising
        # something other than AttributeError would escape serialize_value and lose a
        # value that pickles fine. Probing type(value) never calls it.
        value = _HostileProxy()

        assert serializer_module._matches_arrow_capsule(value) is False
        assert serializer_module._matches_dlpack(value) is False

        with tempfile.TemporaryDirectory() as tmp:
            meta = serialize_value(value, tmp, "proxy")

        assert meta["content_type"] == ContentType.PICKLE_OBJECT

    def test_generic_only_conversion_failure_is_not_warned_about(self):
        # A ChunkedArray exports a non-struct stream, so pa.table() refuses it and pickle
        # is right. The "downstream cells expecting tabular shape will break" warning is
        # for a named type that failed to encode.
        value = pa.chunked_array([[1, 2], [3]])
        assert serializer_module._matched_only_generic_rules(value) is True

        records = _capture_serializer_logs()
        with records as seen:
            with tempfile.TemporaryDirectory() as tmp:
                meta = serialize_value(value, tmp, "ca")

        assert meta["content_type"] == ContentType.PICKLE_OBJECT
        assert [r.levelno for r in seen if r.levelno >= logging.WARNING] == []

    def test_named_type_conversion_failure_still_warns(self):
        # The counterpart: a structured-dtype ndarray is matched by the *named*
        # numpy rule and then fails to encode, which does break a downstream
        # cell expecting an array. That path keeps its warning.
        import numpy as np

        value = np.array([(1, "x")], dtype=[("i", "i4"), ("s", "U1")])
        assert serializer_module._matched_only_generic_rules(value) is False

        records = _capture_serializer_logs()
        with records as seen:
            with tempfile.TemporaryDirectory() as tmp:
                meta = serialize_value(value, tmp, "sa")

        assert meta["content_type"] == ContentType.PICKLE_OBJECT
        assert [r.levelno for r in seen if r.levelno >= logging.WARNING] != []

    def test_device_buffer_falls_back_to_pickle(self):
        # np.from_dlpack refuses a non-host capsule; the arrow fallback has to
        # turn that into a pickle rather than failing the cell.
        value = _DeviceArrayStub()

        # Asserting the match is what gives this teeth. PICKLE_OBJECT on its
        # own is also what a value the dlpack rule never looked at would
        # produce; the pair says the rule claimed it and the fallback caught it.
        assert serializer_module._matches_dlpack(value) is True

        with tempfile.TemporaryDirectory() as tmp:
            meta = serialize_value(value, tmp, "v")

        assert meta["content_type"] == ContentType.PICKLE_OBJECT


def _arrow_blob(value, name="v"):
    """Serialize *value* the way the harness does and return the blob bytes."""
    with tempfile.TemporaryDirectory() as tmpdir:
        meta = serialize_value(value, Path(tmpdir), name)
        return (Path(tmpdir) / meta["file"]).read_bytes()


class TestReadTablePage:
    """read_table_page backs the interactive data viewer's lazy paging."""

    def test_paging_slices_and_reports_total(self):
        df = pd.DataFrame({"a": list(range(100)), "b": [x * 2 for x in range(100)]})
        blob = _arrow_blob(df)

        page = read_table_page(blob, offset=10, limit=5)

        assert page is not None
        assert page["total"] == 100
        assert page["columns"] == ["a", "b"]
        assert page["rows"] == [[10, 20], [11, 22], [12, 24], [13, 26], [14, 28]]

    def test_offset_past_end_returns_empty_page(self):
        blob = _arrow_blob(pd.DataFrame({"a": [1, 2, 3]}))

        page = read_table_page(blob, offset=999, limit=10)

        assert page is not None
        assert page["total"] == 3
        assert page["rows"] == []

    def test_sort_descending_orders_whole_table_before_slicing(self):
        df = pd.DataFrame({"a": [3, 1, 2, 5, 4], "b": ["c", "a", "b", "e", "d"]})
        blob = _arrow_blob(df)

        page = read_table_page(blob, offset=0, limit=2, sort_by="a", sort_dir="desc")

        # Global order is 5,4,3,2,1, so the first page holds the two largest.
        assert page is not None
        assert page["rows"] == [[5, "e"], [4, "d"]]

    def test_unknown_sort_column_is_ignored(self):
        blob = _arrow_blob(pd.DataFrame({"a": [2, 1, 3]}))

        page = read_table_page(blob, sort_by="nope")

        assert page is not None
        assert page["rows"] == [[2], [1], [3]]

    def test_datetime_values_are_json_safe(self):
        df = pd.DataFrame({"t": pd.to_datetime(["2026-01-01", "2026-01-02"])})
        blob = _arrow_blob(df)

        page = read_table_page(blob)

        assert page is not None
        assert all(isinstance(row[0], str) for row in page["rows"])
        json.dumps(page["rows"])  # must not raise

    def test_scalar_shape_is_not_pageable(self):
        # A numpy scalar serializes as arrow shape=scalar, not a table.
        import numpy as np

        page = read_table_page(_arrow_blob(np.int64(7)))

        assert page is None

    def test_nan_and_infinity_are_not_sent_as_null(self):
        table = pa.table({"x": [1.5, math.nan, math.inf, -math.inf, None]})

        page = read_table_page(_arrow_blob(table))

        assert page is not None
        assert [row[0] for row in page["rows"]] == [1.5, "NaN", "inf", "-inf", None]
        assert json.loads(json.dumps(page["rows"], allow_nan=False)) == page["rows"]

    def test_nan_and_infinity_inside_a_list_are_named_too(self):
        table = pa.table({"x": [[1.0, math.inf], [math.nan]]})

        page = read_table_page(_arrow_blob(table))

        assert page is not None
        assert page["rows"] == [[[1.0, "inf"]], [["NaN"]]]

    def test_a_summary_range_can_end_at_infinity(self):
        table = pa.table({"x": [1.5, math.inf, -math.inf]})

        summary = read_table_summary(_arrow_blob(table))

        assert summary is not None
        assert (summary["columns"][0]["min"], summary["columns"][0]["max"]) == ("-inf", "inf")

    def test_a_null_stays_null_and_an_empty_string_stays_empty(self):
        table = pa.table({"score": [1.5, None], "name": ["", None]})

        page = read_table_page(_arrow_blob(table))

        assert page["rows"] == [[1.5, ""], [None, None]]

    def test_non_arrow_blob_returns_none(self):
        assert read_table_page(b"not arrow at all") is None


class TestReadTablePageFiltering:
    """Filter and search narrow the frame before paging; total reflects it."""

    def _blob(self):
        df = pd.DataFrame(
            {
                "id": [1, 2, 3, 4, 5],
                "region": ["North", "South", "north", "East", "West"],
                "revenue": [10.0, 250.0, 99.0, 5.0, 300.0],
            }
        )
        return _arrow_blob(df)

    def test_global_search_is_case_insensitive_across_columns(self):
        page = read_table_page(self._blob(), search="north")

        assert page["total"] == 2  # "North" and "north"
        assert {row[1] for row in page["rows"]} == {"North", "north"}

    def test_search_matches_numeric_columns_cast_to_string(self):
        page = read_table_page(self._blob(), search="250")

        assert page["total"] == 1
        assert page["rows"][0][0] == 2

    def test_filter_greater_than_on_numeric_column(self):
        page = read_table_page(self._blob(), filters=[{"col": "revenue", "op": "gt", "value": 100}])

        assert page["total"] == 2
        assert sorted(row[0] for row in page["rows"]) == [2, 5]

    def test_filter_between_inclusive(self):
        page = read_table_page(
            self._blob(),
            filters=[{"col": "revenue", "op": "between", "value": 10, "value2": 99}],
        )

        assert sorted(row[0] for row in page["rows"]) == [1, 3]

    def test_filter_contains_on_string_column(self):
        page = read_table_page(
            self._blob(), filters=[{"col": "region", "op": "contains", "value": "th"}]
        )

        # "North", "South", "north" all contain "th" (case-insensitive)
        assert page["total"] == 3

    def test_filters_and_search_compose(self):
        page = read_table_page(
            self._blob(),
            filters=[{"col": "revenue", "op": "gt", "value": 50}],
            search="north",
        )

        assert page["total"] == 1
        assert page["rows"][0][0] == 3  # "north", revenue 99

    def test_uncoercible_filter_value_is_skipped(self):
        # "abc" can't coerce to the int column: the filter is a no-op, not a 500.
        page = read_table_page(self._blob(), filters=[{"col": "id", "op": "eq", "value": "abc"}])

        assert page["total"] == 5

    def test_unknown_column_filter_is_skipped(self):
        page = read_table_page(self._blob(), filters=[{"col": "nope", "op": "eq", "value": 1}])

        assert page["total"] == 5


class TestReadTableSummary:
    def test_summary_reports_dtype_nulls_distinct_and_extent(self):
        from strata.notebook.serializer import read_table_summary

        df = pd.DataFrame(
            {
                "n": [1, 2, 2, None],
                "label": ["a", "b", "a", "c"],
            }
        )
        summary = read_table_summary(_arrow_blob(df))

        assert summary["total"] == 4
        by_name = {c["name"]: c for c in summary["columns"]}
        assert by_name["n"]["nulls"] == 1
        assert by_name["n"]["distinct"] == 2  # {1, 2}
        assert by_name["n"]["min"] == 1
        assert by_name["n"]["max"] == 2
        # String columns get null/distinct but no min/max.
        assert by_name["label"]["distinct"] == 3
        assert by_name["label"]["min"] is None

    def test_summary_of_an_all_null_column(self):
        from strata.notebook.serializer import read_table_summary

        table = pa.table({"n": [1, 2], "gone": pa.nulls(2)})

        by_name = {c["name"]: c for c in read_table_summary(_arrow_blob(table))["columns"]}

        assert by_name["gone"]["nulls"] == 2
        assert by_name["gone"]["distinct"] == 0
        assert by_name["gone"]["min"] is None
        assert by_name["n"]["distinct"] == 2

    def test_summary_none_for_non_table(self):
        import numpy as np

        from strata.notebook.serializer import read_table_summary

        assert read_table_summary(_arrow_blob(np.int64(3))) is None


class TestWriteTableExport:
    def test_csv_export_roundtrips_and_respects_filter(self):
        from strata.notebook.serializer import write_table_export

        df = pd.DataFrame({"id": [1, 2, 3], "v": [10, 200, 30]})
        blob = _arrow_blob(df)

        raw = write_table_export(blob, "csv", filters=[{"col": "v", "op": "gt", "value": 50}])
        out = pd.read_csv(io.BytesIO(raw))

        assert list(out.columns) == ["id", "v"]
        assert out["id"].tolist() == [2]

    def test_parquet_export_roundtrips(self):
        from strata.notebook.serializer import write_table_export

        df = pd.DataFrame({"id": [1, 2], "v": [10, 20]})
        raw = write_table_export(_arrow_blob(df), "parquet")
        out = pd.read_parquet(io.BytesIO(raw))

        assert out["id"].tolist() == [1, 2]

    def test_unknown_format_returns_none(self):
        from strata.notebook.serializer import write_table_export

        assert write_table_export(_arrow_blob(pd.DataFrame({"a": [1]})), "xlsx") is None


class TestPandasIndexDisplay:
    """A pandas index is stored as a column for the reader, and shown as pandas shows it."""

    @staticmethod
    def _filtered():
        # Irregular positions: pyarrow stores this as a column, where an evenly spaced
        # result collapses to a range with none.
        df = pd.DataFrame({"a": [1, 2, 3, 4], "b": ["w", "x", "y", "z"]})
        return df[df["a"].isin([1, 2, 4])]

    def _preview(self, value):
        with tempfile.TemporaryDirectory() as tmpdir:
            return serialize_value(value, Path(tmpdir), "v")

    def test_the_stored_table_keeps_the_column_this_hides(self):
        """Without this the test below would pass against a serializer that dropped the data."""
        table = pa.ipc.open_stream(pa.BufferReader(_arrow_blob(self._filtered()))).read_all()
        assert "__index_level_0__" in table.column_names

    def test_the_preview_keeps_a_null_apart_from_an_empty_string(self):
        meta = self._preview(pa.table({"score": [1.5, None], "name": ["", None]}))
        assert meta["preview"] == [[1.5, ""], [None, None]]

    def test_the_preview_names_nan_and_infinity(self):
        meta = self._preview(pa.table({"x": [1.5, math.nan, math.inf, -math.inf, None]}))
        assert meta["preview"] == [[1.5], ["NaN"], ["inf"], ["-inf"], [None]]

    def test_the_positions_a_filter_left_are_hidden_from_the_preview(self):
        meta = self._preview(self._filtered())
        assert meta["columns"] == ["a", "b"]
        # Positional: consumers zip preview rows with columns.
        assert meta["preview"] == [[1, "w"], [2, "x"], [4, "z"]]
        assert meta["rows"] == 3

    def test_the_positions_a_filter_left_are_hidden_from_the_viewer(self):
        blob = _arrow_blob(self._filtered())
        page = read_table_page(blob)
        assert page["columns"] == ["a", "b"]
        assert page["rows"] == [[1, "w"], [2, "x"], [4, "z"]]
        assert [c["name"] for c in read_table_summary(blob)["columns"]] == ["a", "b"]

    def test_a_named_index_leads_as_pandas_prints_it(self):
        df = pd.DataFrame({"region": ["n", "s"], "units": [1, 2], "price": [3.0, 4.0]})
        indexed = df.set_index("region")

        meta = self._preview(indexed)
        assert meta["columns"] == ["region", "units", "price"]
        assert meta["preview"] == [["n", 1, 3.0], ["s", 2, 4.0]]

        blob = _arrow_blob(indexed)
        assert read_table_page(blob)["columns"] == ["region", "units", "price"]
        assert [c["name"] for c in read_table_summary(blob)["columns"]] == [
            "region",
            "units",
            "price",
        ]

    def test_a_multiindex_keeps_its_named_levels_in_order(self):
        df = pd.DataFrame({"x": ["a", "b"], "y": ["c", "d"], "v": [1, 2]}).set_index(["x", "y"])
        assert self._preview(df)["columns"] == ["x", "y", "v"]
        # A level with no name takes its position, as reset_index names it, and
        # is hidden on its own when it only counts.
        df.index = df.index.set_names(["x", None])
        assert self._preview(df)["columns"] == ["x", "level_1", "v"]
        df.index = pd.MultiIndex.from_tuples([("a", 4), ("b", 9)], names=["x", None])
        assert self._preview(df)["columns"] == ["x", "v"]

    def test_an_unnamed_index_of_labels_leads(self):
        """What describe() gives is unreadable without it."""
        summary = pd.DataFrame({"a": [1.0, 3.0]}).describe()
        meta = self._preview(summary)
        assert meta["columns"] == ["index", "a"]
        assert meta["preview"][:2] == [["count", 2.0], ["mean", 2.0]]
        blob = _arrow_blob(summary)
        assert read_table_page(blob)["rows"][1] == ["mean", 2.0]
        assert read_table_summary(blob)["columns"][0]["name"] == "index"
        assert write_table_export(blob, "csv").decode().splitlines()[1:3] == [
            '"count",2',
            '"mean",2',
        ]
        hours = pd.Series([0.1, 0.2, 0.9], index=[0.0, 0.5, 2.0], name="od")
        assert self._preview(hours)["columns"] == ["index", "od"]

    def test_the_labels_of_an_index_are_searched_sorted_and_filtered(self):
        blob = _arrow_blob(pd.DataFrame({"a": [1, 2, 3]}, index=["y", "z", "x"]))
        assert read_table_page(blob, search="z")["rows"] == [["z", 2]]
        assert [r[0] for r in read_table_page(blob, sort_by="index")["rows"]] == ["x", "y", "z"]
        only_x = [{"col": "index", "op": "eq", "value": "x"}]
        assert read_table_page(blob, filters=only_x)["rows"] == [["x", 3]]
        # Parquet keeps the name pandas restores the index from.
        kept = pd.read_parquet(io.BytesIO(write_table_export(blob, "parquet", filters=only_x)))
        pd.testing.assert_frame_equal(kept, pd.DataFrame({"a": [3]}, index=["x"]))

    @pytest.mark.parametrize(
        "index",
        [
            pd.CategoricalIndex(["b", "a"]),
            pd.period_range("2020-01", periods=2, freq="M"),
            pd.interval_range(0, 2),
            pd.to_timedelta([1, 2], "h"),
        ],
        ids=["category", "period", "interval", "duration"],
    )
    def test_an_unnamed_index_arrow_cannot_work_with_is_hidden(self, index):
        blob = _arrow_blob(pd.DataFrame({"a": [1, 2]}, index=index))
        assert read_table_page(blob, sort_by="index")["columns"] == ["a"]
        assert [c["name"] for c in read_table_summary(blob)["columns"]] == ["a"]
        assert write_table_export(blob, "csv").decode() == '"a"\n1\n2\n'

    @pytest.mark.parametrize("day", [pd.Timestamp("2020-01-05"), datetime.date(2020, 1, 5)])
    def test_dates_are_labels(self, day):
        blob = _arrow_blob(pd.DataFrame({"a": [1]}, index=[day]))
        page = read_table_page(blob, sort_by="index")
        assert page["columns"] == ["index", "a"] and "2020-01-05" in page["rows"][0][0]
        assert read_table_summary(blob)["columns"][0]["distinct"] == 1

    def test_a_table_with_two_columns_of_one_name_is_shown(self):
        table = pa.table([pa.array([1]), pa.array([2])], names=["a", "a"])
        meta = self._preview(table)
        assert (meta["content_type"], meta["preview"]) == ("arrow/ipc", [[1, 2]])

    def test_a_filter_on_what_is_no_name_is_skipped(self):
        blob = _arrow_blob(pd.DataFrame({"a": [1]}))
        assert read_table_page(blob, filters=[{"col": ["a"], "op": "eq", "value": 9}])["total"] == 1
        assert read_table_page(blob, filters=[{"op": "eq", "value": 9}])["total"] == 1

    def test_an_index_is_not_shown_under_a_columns_name(self):
        df = pd.DataFrame({"index": [1, 2], "level_0": [3, 4]}, index=["p", "q"])
        assert self._preview(df)["columns"] == ["level_0_", "index", "level_0"]
        assert self._preview(df)["preview"][0] == ["p", 1, 3]

    def test_a_default_index_has_nothing_to_hide(self):
        df = pd.DataFrame({"a": [1, 2]})
        assert self._preview(df)["columns"] == ["a"]
        # Evenly spaced after a filter, so pyarrow stores it as a range with no column.
        trimmed = pd.DataFrame({"a": [1, 2, 3]})
        assert self._preview(trimmed[trimmed["a"] > 1])["columns"] == ["a"]

    def test_the_decision_reads_the_metadata_not_the_name(self):
        """A user's column can be called this; only the metadata says it is an index."""
        df = pd.DataFrame({"__index_level_0__": [1, 2], "a": [3, 4]})
        assert self._preview(df)["columns"] == ["__index_level_0__", "a"]
        assert read_table_page(_arrow_blob(df))["columns"] == ["__index_level_0__", "a"]

    def test_a_table_with_no_pandas_metadata_is_left_alone(self):
        table = pa.table({"__index_level_0__": [1], "a": [2]})
        assert self._preview(table)["columns"] == ["__index_level_0__", "a"]

    def test_a_pyarrow_table_from_pandas_gets_the_same_view(self):
        table = pa.Table.from_pandas(self._filtered())
        assert self._preview(table)["columns"] == ["a", "b"]

    def test_a_series_index_is_hidden_too(self):
        series = self._filtered()["a"]
        assert self._preview(series)["columns"] == ["a"]

    def test_search_and_sort_see_only_what_is_shown(self):
        df = pd.DataFrame({"a": [1, 2, 3]}, index=[77, 10, 20])
        blob = _arrow_blob(df)
        # 77 is only in the hidden index: a match would show a row with no visible reason.
        assert read_table_page(blob, search="77")["total"] == 0
        assert read_table_page(blob, search="2")["rows"] == [[2]]
        # A stale request sorting by the hidden name still returns the shown columns.
        assert read_table_page(blob, sort_by="__index_level_0__")["columns"] == ["a"]

    def test_csv_matches_the_screen_and_parquet_keeps_the_data(self):
        import pyarrow.parquet as papq

        filtered = self._filtered()
        blob = _arrow_blob(filtered)

        csv = write_table_export(blob, "csv").decode()
        assert csv.splitlines()[0] == '"a","b"'
        assert write_table_export(blob, "csv", search="w").decode().count("\n") == 2

        parquet = papq.read_table(pa.BufferReader(write_table_export(blob, "parquet")))
        assert "__index_level_0__" in parquet.column_names
        pd.testing.assert_frame_equal(parquet.to_pandas(), filtered)
        # The same rows the screen shows: search does not reach the hidden index.
        # Position 3 is only in the index of the row whose value is 4.
        searched = write_table_export(blob, "parquet", search="3")
        assert papq.read_table(pa.BufferReader(searched)).num_rows == 0

    @pytest.mark.parametrize(
        "value",
        [
            pd.DataFrame({"a": [1, 2, 3]}, index=[7, 3, 9]),
            pd.DataFrame({"a": [1, 2]}, index=pd.Index(["x", "y"], name="key")),
            pd.DataFrame(
                {"a": [1, 2]},
                index=pd.MultiIndex.from_tuples([(1, "p"), (2, "q")], names=["i", None]),
            ),
        ],
        ids=["unnamed", "named", "multi"],
    )
    def test_the_original_index_round_trips(self, value):
        with tempfile.TemporaryDirectory() as tmpdir:
            meta = serialize_value(value, Path(tmpdir), "v")
            restored = deserialize_value(meta["content_type"], Path(tmpdir) / meta["file"])
        pd.testing.assert_frame_equal(restored, value)


def test_a_value_is_shown_without_importing_matplotlib_or_pil(tmp_path):
    # A figure or image implies its library is loaded. Importing it to ask costs every
    # display the import, and matplotlib's first one on a machine builds its font list.
    pytest.importorskip("matplotlib.figure")
    pytest.importorskip("PIL.Image")
    probe = (
        "import sys\n"
        "from strata.notebook.serializer import serialize_display_value\n"
        "import struct, zlib\n"
        "def chunk(kind, data):\n"
        "    body = kind + data\n"
        "    return struct.pack('>I', len(data)) + body + struct.pack('>I', zlib.crc32(body))\n"
        "header = struct.pack('>IIBBBBB', 2, 1, 8, 0, 0, 0, 0)\n"
        "png = b'\\x89PNG\\r\\n\\x1a\\n' + chunk(b'IHDR', header)\n"
        "png += chunk(b'IDAT', zlib.compress(b'\\x00\\x00\\x00')) + chunk(b'IEND', b'')\n"
        "class Shows:\n"
        "    def _repr_png_(self):\n"
        "        return png\n"
        f"serialize_display_value(246, {str(tmp_path)!r}, 0)\n"
        f"shown = serialize_display_value(Shows(), {str(tmp_path)!r}, 1)\n"
        "assert (shown['width'], shown['height']) == (2, 1), shown\n"
        "print(sorted(m for m in ('matplotlib', 'PIL') if m in sys.modules))\n"
    )
    shown = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True)
    assert shown.returncode == 0, shown.stderr
    assert shown.stdout.strip() == "[]"


def test_a_figure_is_still_shown_as_a_png(tmp_path):
    figure_module = pytest.importorskip("matplotlib.figure")
    figure = figure_module.Figure(figsize=(1, 1), dpi=10)
    figure.add_subplot().plot([1, 2])
    shown = serializer_module.serialize_display_value(figure, tmp_path, 0)
    assert shown["content_type"] == "image/png"


def test_a_figure_keeps_a_label_past_its_edge(tmp_path):
    """Nothing in a cell asks for a tight layout, so a long label was cut off in the display,
    and so in what was published from it."""
    figure_module = pytest.importorskip("matplotlib.figure")
    image_module = pytest.importorskip("PIL.Image")
    figure = figure_module.Figure(figsize=(2, 2), dpi=50)
    figure.add_subplot().set_xlabel("\n".join(["label"] * 12))
    shown = serializer_module.serialize_display_value(figure, tmp_path, 0)
    assert shown["height"] > 100
    with image_module.open(tmp_path / shown["file"]) as image:
        assert image.size == (shown["width"], shown["height"])


def test_a_note_far_outside_a_figure_does_not_make_the_image_that_large(tmp_path):
    """A note on a point zoomed out of view is drawn thousands of pixels away, and the whole
    distance came out as the image."""
    figure_module = pytest.importorskip("matplotlib.figure")
    figure = figure_module.Figure(figsize=(2, 2), dpi=50)
    axes = figure.add_subplot()
    axes.set_xlim(0, 1)
    axes.text(500, 0.5, "far")
    shown = serializer_module.serialize_display_value(figure, tmp_path, 0)
    assert (shown["width"], shown["height"]) == (100, 100)


def test_an_image_is_shown_as_a_png_of_its_size(tmp_path):
    image = pytest.importorskip("PIL.Image").new("RGB", (7, 3))
    shown = serializer_module.serialize_display_value(image, tmp_path, 0)
    assert (shown["content_type"], shown["width"], shown["height"]) == ("image/png", 7, 3)


class TestPickledPreview:
    """A pickled value previews as Python prints it, built without the cell's code."""

    def test_containers_json_cannot_hold_show_their_contents(self, tmp_path):
        tuples = serialize_value([(1, 0.5), (2, 0.9)], tmp_path, "pairs")
        int_keys = serialize_value({101: 2.5}, tmp_path, "by_id")

        assert tuples["content_type"] == "pickle/object"
        assert tuples["preview"] == "[(1, 0.5), (2, 0.9)]"
        assert int_keys["preview"] == "{101: 2.5}"

    def test_a_dict_keeps_its_order(self):
        # A ranking, as `dict(sorted(..., key=...))` makes one.
        assert serializer_module._object_preview({102: 0.9, 101: 0.5}) == "{102: 0.9, 101: 0.5}"

    @pytest.mark.parametrize(
        ("value", "preview"),
        [
            ((1,), "(1,)"),
            (set(), "set()"),
            (frozenset({3}), "frozenset({3})"),
            (collections.namedtuple("Point", "x y")(1, 2), "Point(x=1, y=2)"),
            ([date(2026, 11, 20)], "[datetime.date(2026, 11, 20)]"),
            ([Decimal("1.5")], "[Decimal('1.5')]"),
            pytest.param(2**20_000, "<int of 20001 bits>", id="huge-int"),
            # numbers.Rational's ABCMeta: not printed, as any class with a metaclass of its own.
            (fractions.Fraction(1, 3), "<Fraction object>"),
            ([PurePosixPath("/a")], "[PurePosixPath('/a')]"),
            pytest.param(range(2**20_000), "<range object>", id="huge-range"),
        ],
    )
    def test_the_standard_shapes(self, value, preview):
        assert serializer_module._object_preview(value) == preview

    def test_numpy_numbers_print_as_numpy_prints_them(self):
        assert serializer_module._object_preview([np.float64(0.5)]) == f"[{np.float64(0.5)!r}]"
        assert serializer_module._object_preview(np.str_("x")) == "<str_ object>"

    def test_the_standard_dicts_print_in_their_own_order(self):
        ordered = collections.OrderedDict(a=1, b=2)
        ordered.move_to_end("a")
        counts = collections.Counter("abb")
        lists = collections.defaultdict(list, {1: [2]})

        mixed = collections.Counter(a=1)
        mixed["b"] = "x"

        for value in (
            ordered,
            counts,
            lists,
            mixed,
            collections.Counter(),
            collections.OrderedDict(),
        ):
            assert serializer_module._object_preview(value) == repr(value)

    def test_counts_not_of_pythons_own_numbers_keep_their_order(self, recwarn):
        # numpy's compare with errors (timedelta64s of two units, a float against an int
        # past its range) or warnings; they are left in the order they were counted.
        for counts in (
            {"a": np.int64(1), "b": np.int64(3)},
            {"a": np.timedelta64(1, "D"), "b": 1},
            {"a": np.float64(1), "b": 10**400},
        ):
            preview = serializer_module._object_preview(collections.Counter(counts))
            assert preview.startswith("Counter({'a': ")
        assert not recwarn.list

    def test_a_lowered_digit_limit_names_the_int(self, monkeypatch):
        monkeypatch.setattr(sys, "get_int_max_str_digits", lambda: 640)

        assert serializer_module._object_preview(10**700) == "<int of 2326 bits>"

    def test_a_large_or_deep_value_is_cut_whole(self):
        flat = serializer_module._object_preview([(i, i) for i in range(10_000)])
        nested = serializer_module._object_preview([[[["x" * 300] * 20] * 20] * 20] * 20)

        assert flat.endswith(", ...]")
        assert nested.endswith("...") and len(nested) <= 1003

    def test_no_repr_of_the_cells_runs(self):
        class Loud:
            def __repr__(self) -> str:
                raise AssertionError("the preview ran the cell's __repr__")

        class Listing(list):
            def __repr__(self) -> str:
                raise AssertionError("the preview ran the cell's __repr__")

        class Day(date):
            def __repr__(self) -> str:
                raise AssertionError("the preview ran the cell's __repr__")

        class Zone(datetime.tzinfo):
            def __repr__(self) -> str:
                raise AssertionError("the preview ran the cell's __repr__")

        class Meta(type):
            def __eq__(cls, other: object) -> bool:
                raise AssertionError("the preview compared with the cell's metaclass")

            __hash__ = type.__hash__

            @property
            def __module__(cls) -> str:  # type: ignore[override]
                raise AssertionError("the preview read the cell's metaclass")

        class Precise(np.float64):
            __module__ = "numpy"

            def __repr__(self) -> str:
                raise AssertionError("the preview ran the cell's __repr__")

        class Ordered:
            def __lt__(self, other: object) -> bool:
                raise AssertionError("the preview compared the cell's values")

            __gt__ = __lt__

        class Named(type):
            @property
            def __name__(cls) -> str:  # type: ignore[override]
                raise AssertionError("the preview read the cell's metaclass")

        class Odder(metaclass=Named):
            pass

        class Odd(metaclass=Meta):
            pass

        assert serializer_module._object_preview(Loud()) == "<Loud object>"
        assert serializer_module._object_preview([Loud()]) == "[<Loud object>]"
        assert serializer_module._object_preview(Listing([1])) == "<Listing object>"
        assert serializer_module._object_preview(Day(2020, 1, 1)) == "<Day object>"
        zoned = datetime.datetime(2020, 1, 1, tzinfo=Zone())
        assert serializer_module._object_preview(zoned) == "<datetime object>"
        assert serializer_module._object_preview([Odd()]) == "[<Odd object>]"
        assert serializer_module._object_preview(Precise(0.5)) == "<Precise object>"
        counted = serializer_module._object_preview(collections.Counter(a=Ordered(), b=Ordered()))
        assert counted == "Counter({'a': <Ordered object>, 'b': <Ordered object>})"
        assert serializer_module._object_preview(Odder()) == "<Odder object>"

        class Field(str):
            def __format__(self, spec: str) -> str:
                raise AssertionError("the preview formatted the cell's field name")

            __str__ = __format__  # type: ignore[assignment]

        class Pair(tuple):
            _fields = (Field("x"),)

        class Module:
            def __eq__(self, other: object) -> bool:
                raise AssertionError("the preview compared the cell's __module__")

            __hash__ = object.__hash__

        class Factory:
            pass

        Factory.__module__ = Module()  # type: ignore[assignment]

        assert serializer_module._object_preview(Pair((1,))) == "<Pair object>"
        made = serializer_module._object_preview(collections.defaultdict(Factory))
        assert made == "defaultdict(<factory>, {})"

    def test_named_tuples_and_default_dicts_stop_at_the_depth(self):
        point = collections.namedtuple("P", "a")
        deep = point(1)
        for _ in range(20):
            deep = point(deep)

        assert serializer_module._object_preview(deep).count("P(") == 6
        nested = collections.defaultdict(list)
        for _ in range(20):
            nested = collections.defaultdict(list, {1: nested})
        assert serializer_module._object_preview(nested).count("defaultdict(") == 6

    def test_a_function_shows_no_address(self):
        assert serializer_module._object_preview(lambda: 1) == "<function object>"


_BY_PATH = """
import importlib.util, sys
from pathlib import Path

def load(file, name):
    spec = importlib.util.spec_from_file_location(name, Path(sys.argv[1]) / file)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module
"""


def test_a_strata_put_handle_loads_where_no_client_module_is(tmp_path):
    """A cell's tests, the inspect REPL and a prompt cell's text load only the serializer."""
    package = Path(serializer_module.__file__).parent
    stored = tmp_path / "stored"
    keep = _BY_PATH + (
        "ser = load('serializer.py', '_nb_serializer')\n"
        "client = load('notebook_client.py', '_nb_client')\n"
        "handle = client.Artifact(None, 'nb_x_kept', 3)\n"
        "print(ser.serialize_value(handle, sys.argv[2], 'kept')['file'])\n"
    )
    made = subprocess.run(
        [sys.executable, "-c", keep, str(package), str(stored)],
        capture_output=True,
        text=True,
        check=True,
    )
    # What a prompt cell reads it with: its text, from a process that loads the serializer.
    loaded = subprocess.run(
        [
            sys.executable,
            str(package / "object_text_harness.py"),
            "pickle/object",
            str(stored / made.stdout.strip()),
            "200",
        ],
        capture_output=True,
        text=True,
    )
    assert loaded.returncode == 0, loaded.stderr
    assert json.loads(loaded.stdout) == {
        "type": "Artifact",
        "text": "Artifact(strata://artifact/nb_x_kept@v=3)",
    }
