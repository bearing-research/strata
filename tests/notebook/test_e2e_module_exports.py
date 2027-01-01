"""E2E tests: cross-cell source-backed module exports."""

from __future__ import annotations

import tempfile
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from tests.notebook.e2e_fixtures import (
    NotebookBuilder,
    create_test_app,
    execute_cell_and_wait,
    open_notebook_session,
    serving_client,
    ws_connect,
)


@pytest.fixture
def setup():
    """Create app, client, and temp directory."""
    with serving_client(create_test_app()) as client, tempfile.TemporaryDirectory() as tmpdir:
        yield client, Path(tmpdir)


def _put_notebook_workers(client: TestClient, session_id: str, workers: list[dict]) -> dict:
    response = client.put(
        f"/v1/notebooks/{session_id}/workers",
        json={"workers": workers},
    )
    assert response.status_code == 200
    return response.json()


def _put_notebook_worker(client: TestClient, session_id: str, worker: str | None) -> dict:
    response = client.put(
        f"/v1/notebooks/{session_id}/worker",
        json={"worker": worker},
    )
    assert response.status_code == 200
    return response.json()


BOX = """
from dataclasses import dataclass


@dataclass
class Box:
    size: int

    def side(self):
        return self.size + base


def add(x):
    return x + base
"""


class TestLocalModuleExports:
    """Local execution should support source-backed exports across cells."""

    def test_a_shared_function_keeps_what_the_cell_registers_on_it(self, setup):
        """Without it, ``size_in_words(3)`` is the general answer, and nothing says so."""
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                "from functools import singledispatch\n\n"
                "@singledispatch\ndef size_in_words(x):\n    return 'something'\n\n"
                "def of_a_number(x):\n    return f'the number {x}'\n\n"
                "size_in_words.register(int, of_a_number)\n",
            )
            .add_cell("c2", "said = size_in_words(3)\nprint(said)", after="c1")
        )
        with open_notebook_session(client, nb.path) as (sid, _):
            with ws_connect(client, sid) as ws:
                assert execute_cell_and_wait(ws, "c1")["type"] == "cell_output"
                result = execute_cell_and_wait(ws, "c2")
        assert result["type"] == "cell_output"
        assert "the number 3" in str(result["payload"])

    def test_cross_cell_function_export(self, setup):
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                "import math\n\ndef area(r):\n    return math.pi * r * r",
            )
            .add_cell("c2", "result = round(area(2), 5)", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                result1 = execute_cell_and_wait(ws, "c1")
                assert result1["type"] == "cell_output"
                assert result1["payload"]["outputs"]["area"]["content_type"] == "module/cell"

                result2 = execute_cell_and_wait(ws, "c2")
                assert result2["type"] == "cell_output"
                assert result2["payload"]["outputs"]["result"]["preview"] == 12.56637

    def test_cross_cell_runtime_value_injection(self, setup):
        """A def closing over an upstream runtime value exports via injection, and the downstream
        consumer gets that value hydrated.
        """
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "base = 10 + len('abc')")  # runtime value = 13
            .add_cell("c2", "def addbase(y):\n    return base + y", after="c1")
            .add_cell("c3", "result = addbase(5)", after="c2")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                execute_cell_and_wait(ws, "c1")
                result2 = execute_cell_and_wait(ws, "c2")
                assert result2["type"] == "cell_output"
                # The def exports as a synthetic module despite closing over `base`.
                assert result2["payload"]["outputs"]["addbase"]["content_type"] == "module/cell"

                result3 = execute_cell_and_wait(ws, "c3")
                assert result3["type"] == "cell_output"
                assert result3["payload"]["outputs"]["result"]["preview"] == 18

    def test_same_cell_runtime_value_injection(self, setup):
        """A def closing over a same-cell runtime value is shareable: the value is stored and
        hydrated into the synthetic module.
        """
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "data = list(range(5))\n\ndef total(e):\n    return sum(data) + e")
            .add_cell("c2", "result = total(100)", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                result1 = execute_cell_and_wait(ws, "c1")
                assert result1["type"] == "cell_output"
                assert result1["payload"]["outputs"]["total"]["content_type"] == "module/cell"

                result2 = execute_cell_and_wait(ws, "c2")
                assert result2["type"] == "cell_output"
                assert result2["payload"]["outputs"]["result"]["preview"] == 110

    @pytest.mark.parametrize("later_first", [False, True])
    @pytest.mark.parametrize("own", [False, True])
    def test_a_later_cell_with_the_same_name_changes_nothing(self, setup, own, later_first):
        """Its value is not what the function uses, whether that cell has run or not."""
        client, tmp = setup
        data, total = "data = list(range(5))", "def total(e):\n    return sum(data) + e"
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "ready = 1" if own else data)
            .add_cell("c2", f"{data}\n\n{total}" if own else total, after="c1")
            .add_cell("c3", "result = total(100)", after="c2")
            .add_cell("c4", "data = list(range(50))", after="c3")
            .add_cell("c5", "len(data)", after="c4")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                order = ["c4", "c1", "c2", "c3"] if later_first else ["c1", "c2", "c3"]
                for cell_id in order:
                    ran = execute_cell_and_wait(ws, cell_id)
                    assert ran["type"] == "cell_output", ran["payload"]["error"]

        assert ran["payload"]["outputs"]["result"]["preview"] == 110

    @pytest.mark.parametrize("source", ["fit(9.0)", "fit(9.0) + loss(9.0) - 16"])
    @pytest.mark.parametrize("run_all", [False, True])
    def test_a_function_reached_through_another_keeps_its_names(self, setup, run_all, source):
        """``fit`` calls ``loss``, which reads two names of a third cell. A cell that calls both
        loads ``fit`` first."""
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "import math as m\nbase = 10 + len('abc')")
            .add_cell("c2", "def loss(x):\n    return m.sqrt(x) + base", after="c1")
            .add_cell("c3", "def fit(x):\n    return loss(x) + 1", after="c2")
            .add_cell("c4", source, after="c3")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                for cell_id in ("c1", "c2", "c3"):
                    assert execute_cell_and_wait(ws, cell_id)["type"] == "cell_output"
                if run_all:
                    # The cells above are cached, so the batch loads them from the store.
                    ws.run_all()
                    while (msg := ws.receive())["type"] != "cell_error":
                        if msg["type"] == "cell_output" and msg["payload"]["cell_id"] == "c4":
                            break
                else:
                    msg = execute_cell_and_wait(ws, "c4")

        assert msg["type"] == "cell_output", msg["payload"]["error"]
        assert "17.0" in str(msg["payload"]["display"])

    def test_a_value_read_at_every_level_of_a_long_chain_is_loaded_once(self, setup, monkeypatch):
        """Each function reads ``base`` and calls the two before it: a file per path to a
        value would be hundreds, and a name per level too long for one."""
        from strata.notebook.executor import CellExecutor

        client, tmp = setup
        names = [f"a_function_with_a_long_enough_name_{n}" for n in range(10)]
        nb = NotebookBuilder(tmp).add_cell("c0", "base = 10 + len('abc')")
        for n, name in enumerate(names):
            calls = " + ".join(["base", *(f"{called}()" for called in names[max(0, n - 2) : n])])
            nb.add_cell(
                f"f{n}", f"def {name}():\n    return {calls}", after=f"f{n - 1}" if n else "c0"
            )
        nb.add_cell("last", f"{names[-1]}()", after="f9")

        written: list[str] = []
        write = CellExecutor._write_ready_input_file

        def spy(self, target, *args, **kwargs):
            written.append(target.name)
            return write(self, target, *args, **kwargs)

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                for cell_id in ("c0", *(f"f{n}" for n in range(10))):
                    assert execute_cell_and_wait(ws, cell_id)["type"] == "cell_output"
                monkeypatch.setattr(CellExecutor, "_write_ready_input_file", spy)
                msg = execute_cell_and_wait(ws, "last")

        assert msg["type"] == "cell_output", msg["payload"]["error"]
        # 13 times 1, 2, 4, 7, 12 ... of base.
        assert "1859" in str(msg["payload"]["display"])
        assert len(written) == len(set(written)) == 11

    def test_the_functions_of_an_each_cell_keep_their_names(self, setup):
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "base = 10 + len('abc')\nrows = [{'id': 1}, {'id': 2}]")
            .add_cell(
                "c2",
                "# @each row in rows key=id\nstep = row['id']\n"
                "def add(x):\n    return x + base + step",
                after="c1",
            )
            .add_cell("c3", "total = sum(add(1) for add in add.values())\ntotal", after="c2")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                for cell_id in ("c1", "c2"):
                    assert execute_cell_and_wait(ws, cell_id)["type"] == "cell_output"
                msg = execute_cell_and_wait(ws, "c3")

        assert msg["type"] == "cell_output", msg["payload"]["error"]
        assert "31" in str(msg["payload"]["display"])

    def test_a_constant_the_cell_reassigns_is_read_as_it_ended(self, setup):
        """``epoch = 0`` before a loop: the def that uses it has its last value, and it does
        not keep a number beside it from being read."""
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                "noise = 0.2\nepoch, best = 0, None\nfor epoch in range(1, 4):\n    pass\n"
                "def progress():\n    return [epoch, best]\n",
            )
            .add_cell("c2", "a = noise * 10", after="c1")
            .add_cell("c3", "b = progress()", after="c2")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                assert execute_cell_and_wait(ws, "c1")["type"] == "cell_output"
                read = execute_cell_and_wait(ws, "c2")
                assert read["payload"]["outputs"]["a"]["preview"] == 2.0
                called = execute_cell_and_wait(ws, "c3")
                assert called["payload"]["outputs"]["b"]["preview"] == [3, None]

    def test_a_dict_the_cell_fills_is_read_filled(self, setup):
        """``squares = {}`` before the loop that fills it, beside a def another cell uses."""
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                "def look(n):\n    return squares[n]\n"
                "squares = {}\nfor n in range(4):\n    squares[n] = n * n\n",
            )
            .add_cell("c2", "a = [len(squares), look(3)]", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                assert execute_cell_and_wait(ws, "c1")["type"] == "cell_output"
                read = execute_cell_and_wait(ws, "c2")

        assert read["type"] == "cell_output", read["payload"]["error"]
        assert read["payload"]["outputs"]["a"]["preview"] == [4, 9]

    @pytest.mark.parametrize("run_all", [False, True])
    def test_a_cache_that_cannot_be_stored_is_filled_again(self, setup, run_all):
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                "import threading\nlocks = {}\n"
                "def get(name):\n    if name not in locks:\n"
                "        locks[name] = threading.Lock()\n    return locks[name]\n"
                "get('a').locked()",
            )
            .add_cell("c2", "free = not get('a').locked()", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                if run_all:
                    ws.run_all()
                    while (msg := ws.receive())["type"] != "cell_error":
                        if msg["type"] == "cell_output" and msg["payload"]["cell_id"] == "c2":
                            break
                else:
                    first = execute_cell_and_wait(ws, "c1")
                    assert first["type"] == "cell_output", first["payload"]["error"]
                    msg = execute_cell_and_wait(ws, "c2")

        assert msg["type"] == "cell_output", msg["payload"]["error"]

    @pytest.mark.parametrize(
        ("code", "holder", "reader", "expected"),
        [
            pytest.param(
                BOX,
                "def twice(x):\n    return 2 * add(x)\nv = {'f': twice, 'boxes': [Box(3)]}",
                "a = [v['f'](1), v['boxes'][0].side()]",
                [22, 13],
                id="read alone",
            ),
            # Whichever of the two loads first, there is one of each.
            pytest.param(
                BOX,
                "v = [Box(3), add]",
                "a = [isinstance(v[0], Box), v[1] is add]",
                [True, True],
                id="read with its code",
            ),
            pytest.param(
                BOX,
                "a_box = Box(3)",
                "a = a_box.side()",
                13,
                id="an instance alone",
            ),
            pytest.param(
                "import functools\n@functools.cache\ndef square(x):\n    return x * x\n"
                "def use(x):\n    return square(x) + base",
                "v = [square, use]",
                "a = [f(3) for f in v]",
                [9, 19],
                id="a cached function",
            ),
            pytest.param(
                "import threading\ndef get(n):\n    seen[n] = threading.Lock()\n"
                "    return len(seen)",
                "get('a')\nget('b')\nv = [get]",
                "a = v[0]('c')",
                1,
                id="after a call left what does not pickle",
            ),
            pytest.param(
                "class Box:\n    def __init__(self):\n        seen['last'] = self",
                "v = [Box()]",
                "a = len(v)",
                1,
                id="after a call left an instance",
            ),
        ],
    )
    def test_a_value_keeps_the_code_of_another_cell(self, setup, code, holder, reader, expected):
        """In a dict, a list or a model; the reader need not read the code itself."""
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c0", "base = int('10')\nseen = dict()")
            .add_cell("c1", code, after="c0")
            .add_cell("c2", holder, after="c1")
            .add_cell("c3", reader, after="c2")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                for cell_id in ("c0", "c1", "c2"):
                    ran = execute_cell_and_wait(ws, cell_id)
                    assert ran["type"] == "cell_output", ran["payload"]["error"]
                read = execute_cell_and_wait(ws, "c3")

        assert read["type"] == "cell_output", read["payload"]["error"]
        assert read["payload"]["outputs"]["a"]["preview"] == expected
        assert not read["payload"].get("mutation_warnings")

    @pytest.mark.parametrize("base", ["", "base = int('10')\n"], ids=["alone", "with a value"])
    def test_a_cells_class_is_one_class_in_every_cell(self, setup, base):
        """The cell's own functions know it, read from another cell too."""
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                f"{base}class Grid:\n    size = {'base' if base else '10'}\n"
                "def is_grid(x):\n    return isinstance(x, Grid)",
            )
            .add_cell("c2", "def check(kind):\n    return is_grid(kind())", after="c1")
            .add_cell("c3", "a = [is_grid(Grid()), check(Grid)]", after="c2")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                for cell_id in ("c1", "c2"):
                    ran = execute_cell_and_wait(ws, cell_id)
                    assert ran["type"] == "cell_output", ran["payload"]["error"]
                read = execute_cell_and_wait(ws, "c3")

        assert read["type"] == "cell_output", read["payload"]["error"]
        assert read["payload"]["outputs"]["a"]["preview"] == [True, True]

    def test_a_value_brings_only_what_its_code_uses(self, setup):
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c0", "base = int('10')\nbig = 'x' * 10_000_000")
            .add_cell(
                "c1",
                "def small(x):\n    return x + base\ndef large():\n    return len(big)",
                after="c0",
            )
            .add_cell("c2", "v = [small]", after="c1")
            .add_cell("c3", "a = [v[0](1), large(), v[0] is small]", after="c2")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                for cell_id in ("c0", "c1"):
                    assert execute_cell_and_wait(ws, cell_id)["type"] == "cell_output"
                held = execute_cell_and_wait(ws, "c2")
                read = execute_cell_and_wait(ws, "c3")

        assert held["payload"]["outputs"]["v"]["bytes"] < 10_000
        assert read["type"] == "cell_output", read["payload"]["error"]
        assert read["payload"]["outputs"]["a"]["preview"] == [11, 10_000_000, True]

    def test_using_the_code_of_another_cell_does_not_warn_that_it_changed(self, setup):
        """cloudpickle writes the loaded submodules a function's code may use beside it, so its
        bytes are others once the cell imports one."""
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                "import xml\nclass Reader:\n    def tag(self, text):\n"
                "        return xml.dom.minidom.parseString(text).documentElement.tagName\n"
                "    class Inner:\n        def far(self):\n            return xml.dom.minidom\n"
                "def read():\n    return xml.dom.minidom\n",
            )
            .add_cell("c2", "tools = [Reader.Inner, read]", after="c1")
            .add_cell(
                "c3",
                "import xml.dom.minidom\nv = [Reader().tag('<a/>'), len(tools)]",
                after="c2",
            )
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                for cell_id in ("c1", "c2"):
                    assert execute_cell_and_wait(ws, cell_id)["type"] == "cell_output"
                used = execute_cell_and_wait(ws, "c3")

        assert used["type"] == "cell_output", used["payload"]["error"]
        assert not used["payload"].get("mutation_warnings")

    def test_a_function_of_another_cell_can_be_sent_to_a_process(self, setup):
        """As joblib sends it: a cloudpickle, which the process loads with plain pickle."""
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "def add(x):\n    return x + 10")
            .add_cell(
                "c2",
                "import cloudpickle, subprocess, sys\n"
                "load = 'import pickle, sys; print(pickle.load(sys.stdin.buffer)(1))'\n"
                "a = int(subprocess.run([sys.executable, '-c', load], check=True,\n"
                "    input=cloudpickle.dumps(add), capture_output=True).stdout)",
                after="c1",
            )
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                assert execute_cell_and_wait(ws, "c1")["type"] == "cell_output"
                read = execute_cell_and_wait(ws, "c2")

        assert read["type"] == "cell_output", read["payload"]["error"]
        assert read["payload"]["outputs"]["a"]["preview"] == 11

    def test_run_all_shares_code_over_a_same_cell_value(self, setup):
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "data = list(range(5))\n\ndef total(e):\n    return sum(data) + e")
            .add_cell("c2", "result = total(100)\nresult", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                ws.run_all()
                while (msg := ws.receive())["type"] != "cell_error":
                    if msg["type"] == "cell_output" and msg["payload"]["cell_id"] == "c2":
                        break

        assert msg["type"] == "cell_output", msg["payload"]["error"]
        assert "110" in str(msg["payload"]["display"])

    def test_cross_cell_class_export(self, setup):
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                "class Box:\n    def __init__(self, value):\n        self.value = value\n",
            )
            .add_cell("c2", "result = Box(7).value", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                result1 = execute_cell_and_wait(ws, "c1")
                assert result1["type"] == "cell_output"
                assert result1["payload"]["outputs"]["Box"]["content_type"] == "module/cell"

                result2 = execute_cell_and_wait(ws, "c2")
                assert result2["type"] == "cell_output"
                assert result2["payload"]["outputs"]["result"]["preview"] == 7

    def test_literal_constant_coexists_with_def_in_module_cell(self, setup):
        """A literal constant beside a def exports in the same module, with no cell split; both
        names reach downstream.
        """
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                "STEP_SIZE = 0.5\n\ndef scaled(x):\n    return x * STEP_SIZE\n",
            )
            .add_cell("c2", "result = scaled(10) + STEP_SIZE", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                result1 = execute_cell_and_wait(ws, "c1")
                assert result1["type"] == "cell_output"
                # The def and the literal constant ride the same synthetic module.
                assert result1["payload"]["outputs"]["scaled"]["content_type"] == "module/cell"
                assert result1["payload"]["outputs"]["STEP_SIZE"]["content_type"] == "module/cell"

                result2 = execute_cell_and_wait(ws, "c2")
                assert result2["type"] == "cell_output"
                # Downstream resolves STEP_SIZE to 0.5 and scaled(10) to 5.0, sum = 5.5
                assert result2["payload"]["outputs"]["result"]["preview"] == 5.5

    def test_pure_constant_cell_uses_normal_artifact_path(self, setup):
        """A cell defining only a literal constant is plain data, not a synthetic module."""
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "THRESHOLD = 42\n")
            .add_cell("c2", "result = THRESHOLD * 2\n", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                result1 = execute_cell_and_wait(ws, "c1")
                assert result1["type"] == "cell_output"
                # json/object, not module/cell: the constant flows as data.
                assert result1["payload"]["outputs"]["THRESHOLD"]["content_type"] != "module/cell"
                assert result1["payload"]["outputs"]["THRESHOLD"]["preview"] == 42

                result2 = execute_cell_and_wait(ws, "c2")
                assert result2["type"] == "cell_output"
                assert result2["payload"]["outputs"]["result"]["preview"] == 84

    def test_cross_cell_def_export_with_runtime_state_alongside(self, setup):
        """The producer mixes a runtime statement with a self-contained def: slicing exports the
        def, and the runtime variable goes through the regular artifact path.
        """
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                """
df_size = len([1, 2, 3, 4, 5])
THRESHOLD = 3

def is_big(n):
    return n > THRESHOLD
""".strip(),
            )
            # c2 consumes the runtime variable (df_size, via the regular artifact path)
            # and the def (via module export); THRESHOLD exercises the
            # literal-const-alongside-def path under slicing.
            .add_cell(
                "c2",
                "result = [df_size, is_big(df_size), THRESHOLD]",
                after="c1",
            )
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                result1 = execute_cell_and_wait(ws, "c1")
                assert result1["type"] == "cell_output"
                # is_big and THRESHOLD ride the synthetic module
                # because c2 consumes them and a def is also kept.
                assert result1["payload"]["outputs"]["is_big"]["content_type"] == "module/cell"
                assert result1["payload"]["outputs"]["THRESHOLD"]["content_type"] == "module/cell"
                # df_size flows through the regular artifact path.
                assert result1["payload"]["outputs"]["df_size"]["content_type"] != "module/cell"
                assert result1["payload"]["outputs"]["df_size"]["preview"] == 5

                result2 = execute_cell_and_wait(ws, "c2")
                assert result2["type"] == "cell_output"
                # is_big(5) > THRESHOLD(3) → True; result is [5, True, 3]
                assert result2["payload"]["outputs"]["result"]["preview"] == [5, True, 3]

    def test_cross_cell_exported_class_instance(self, setup):
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                "class Person:\n"
                "    name = 'John'\n"
                "    age = 20\n"
                "\n"
                "    def __str__(self):\n"
                "        return f'{self.name}:{self.age}'\n",
            )
            .add_cell("c2", "p = Person()", after="c1")
            .add_cell("c3", "rendered = str(p)", after="c2")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                result1 = execute_cell_and_wait(ws, "c1")
                assert result1["type"] == "cell_output"
                assert result1["payload"]["outputs"]["Person"]["content_type"] == "module/cell"

                result2 = execute_cell_and_wait(ws, "c2")
                assert result2["type"] == "cell_output"
                assert result2["payload"]["outputs"]["p"]["content_type"] == "module/cell-instance"

                result3 = execute_cell_and_wait(ws, "c3")
                assert result3["type"] == "cell_output"
                assert result3["payload"]["outputs"]["rendered"]["preview"] == "John:20"

    @pytest.mark.parametrize(
        ("code", "value", "seen"),
        [
            (
                "from typing import NamedTuple\nclass Rules(NamedTuple):\n    size: int\n",
                "Rules(3)",
                "Rules(size=3) True",
            ),
            (
                "from enum import Enum\nclass Rules(Enum):\n    BIG = 3\n",
                "Rules.BIG",
                "<Rules.BIG: 3> True",
            ),
            ("class Rules(frozenset):\n    pass\n", "Rules([3])", "Rules({3}) True"),
            (
                "class Rules(Exception):\n"
                "    def __init__(self, code, text):\n"
                "        super().__init__(text)\n"
                "        self.code = code\n"
                "    def __repr__(self):\n"
                "        return f'{self.code} {self.args}'\n",
                "Rules(3, 'big')",
                "3 ('big',) True",
            ),
            ("class Rules(SystemExit):\n    pass\n", "Rules(3)", "Rules(3) True"),
        ],
        ids=["named tuple", "enum", "frozenset", "exception", "exception as its base"],
    )
    @pytest.mark.parametrize("codec", ["cloudpickle", "pickle"])
    def test_an_instance_keeps_what_it_was_made_with(
        self, setup, monkeypatch, codec, code, value, seen
    ):
        """Its class is one cell's and the instance another's: a third cell reads it whole."""
        monkeypatch.setenv("STRATA_NOTEBOOK_OBJECT_CODEC", codec)
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", code)
            .add_cell("c2", f"rules = {value}", after="c1")
            .add_cell("c3", "seen = f'{rules!r} {type(rules) is Rules}'", after="c2")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            with ws_connect(client, sid) as ws:
                for cell_id in ("c1", "c2"):
                    ran = execute_cell_and_wait(ws, cell_id)
                    assert ran["type"] == "cell_output", ran["payload"]["error"]
                read = execute_cell_and_wait(ws, "c3")

        assert read["type"] == "cell_output", read["payload"]["error"]
        assert read["payload"]["outputs"]["seen"]["preview"] == seen


class TestDirectHttpModuleExports:
    """Direct HTTP workers should preserve source-backed exports too."""

    def test_function_export_over_direct_http_worker(self, setup, notebook_executor_server):
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                "import math\n\ndef area(r):\n    return math.pi * r * r",
            )
            .add_cell("c2", "result = round(area(2), 5)", after="c1")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            catalog = _put_notebook_workers(
                client,
                sid,
                [
                    {
                        "name": "gpu-http",
                        "backend": "executor",
                        "runtime_id": "gpu-http-a100",
                        "config": {"url": notebook_executor_server["execute_url"]},
                    }
                ],
            )
            assert any(worker["name"] == "gpu-http" for worker in catalog["workers"])
            _put_notebook_worker(client, sid, "gpu-http")

            with ws_connect(client, sid) as ws:
                result1 = execute_cell_and_wait(ws, "c1")
                assert result1["type"] == "cell_output"
                assert result1["payload"]["execution_method"] == "executor"
                assert result1["payload"]["remote_worker"] == "gpu-http"
                assert result1["payload"]["remote_transport"] == "direct"
                assert result1["payload"]["outputs"]["area"]["content_type"] == "module/cell"

                result2 = execute_cell_and_wait(ws, "c2")
                assert result2["type"] == "cell_output"
                assert result2["payload"]["execution_method"] == "executor"
                assert result2["payload"]["remote_worker"] == "gpu-http"
                assert result2["payload"]["remote_transport"] == "direct"
                assert result2["payload"]["outputs"]["result"]["preview"] == 12.56637

    def test_injection_export_over_direct_http_worker(self, setup, notebook_executor_server):
        """A def closing over a runtime value, and one calling it, work when the consumer runs on
        a remote HTTP worker; the injected blobs and specs must ride the worker transport.
        """
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell("c1", "base = 10 + len('abc')\n\ndef addbase(y):\n    return base + y")
            .add_cell("c2", "def addmore(y):\n    return addbase(y) + base - 12", after="c1")
            .add_cell("c3", "result = addmore(5)", after="c2")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            _put_notebook_workers(
                client,
                sid,
                [
                    {
                        "name": "gpu-http",
                        "backend": "executor",
                        "runtime_id": "gpu-http-a100",
                        "config": {"url": notebook_executor_server["execute_url"]},
                    }
                ],
            )
            _put_notebook_worker(client, sid, "gpu-http")

            with ws_connect(client, sid) as ws:
                result1 = execute_cell_and_wait(ws, "c1")
                assert result1["type"] == "cell_output"
                assert result1["payload"]["outputs"]["addbase"]["content_type"] == "module/cell"
                assert execute_cell_and_wait(ws, "c2")["type"] == "cell_output"

                result3 = execute_cell_and_wait(ws, "c3")
                assert result3["type"] == "cell_output"
                assert result3["payload"]["remote_transport"] == "direct"
                assert result3["payload"]["outputs"]["result"]["preview"] == 19

    def test_class_instance_export_over_direct_http_worker(
        self,
        setup,
        notebook_executor_server,
    ):
        client, tmp = setup
        nb = (
            NotebookBuilder(tmp)
            .add_cell(
                "c1",
                "class Person:\n"
                "    name = 'John'\n"
                "    age = 20\n"
                "\n"
                "    def __str__(self):\n"
                "        return f'{self.name}:{self.age}'\n",
            )
            .add_cell("c2", "p = Person()", after="c1")
            .add_cell("c3", "rendered = str(p)", after="c2")
        )

        with open_notebook_session(client, nb.path) as (sid, session):
            catalog = _put_notebook_workers(
                client,
                sid,
                [
                    {
                        "name": "gpu-http",
                        "backend": "executor",
                        "runtime_id": "gpu-http-a100",
                        "config": {"url": notebook_executor_server["execute_url"]},
                    }
                ],
            )
            assert any(worker["name"] == "gpu-http" for worker in catalog["workers"])
            _put_notebook_worker(client, sid, "gpu-http")

            with ws_connect(client, sid) as ws:
                result1 = execute_cell_and_wait(ws, "c1")
                result2 = execute_cell_and_wait(ws, "c2")
                result3 = execute_cell_and_wait(ws, "c3")

                assert result1["type"] == "cell_output"
                assert result1["payload"]["remote_transport"] == "direct"
                assert result1["payload"]["outputs"]["Person"]["content_type"] == "module/cell"

                assert result2["type"] == "cell_output"
                assert result2["payload"]["remote_transport"] == "direct"
                assert result2["payload"]["outputs"]["p"]["content_type"] == "module/cell-instance"

                assert result3["type"] == "cell_output"
                assert result3["payload"]["remote_transport"] == "direct"
                assert result3["payload"]["outputs"]["rendered"]["preview"] == "John:20"
