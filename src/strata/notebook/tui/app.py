"""Read-only Textual spectator app for a live notebook session.

Resolves a session (flag, path, or interactive picker), opens the WS, sends
``notebook_sync``, and renders ``notebook_state`` plus the live cell status,
console and output stream. No editing and no run keybindings.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import io
import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import websockets
from PIL import Image as PILImage
from rich.markdown import Markdown
from rich.syntax import Syntax
from rich.table import Table
from rich.text import Text
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.screen import ModalScreen
from textual.widgets import (
    DataTable,
    Footer,
    Header,
    OptionList,
    Static,
    TabbedContent,
    TabPane,
)
from textual.widgets.option_list import Option
from textual_image.renderable import Image as TerminalImage

from strata.notebook.tui.client import TuiClient, TuiClientError
from strata.notebook.tui.dag_render import render_dag
from strata.notebook.tui.viewmodel import (
    CELL_STATES,
    CellView,
    NotebookViewModel,
    cell_state,
    state_glyph,
)


def _utc_iso_z() -> str:
    return datetime.now(tz=UTC).isoformat().replace("+00:00", "Z")


def _upgrade_refused(exc: Exception) -> bool:
    """Whether the server refused the WebSocket upgrade: the session id is unknown."""
    return isinstance(exc, websockets.exceptions.InvalidStatus) and exc.response.status_code == 403


def _state_cell(cell: CellView) -> Text:
    """The cell list's state column. The glyph tells the states apart; the color only repeats it."""
    if cell.language == "markdown":
        return Text("")
    state = cell_state(cell)
    return Text(state_glyph(state), style=CELL_STATES[state][1] if state in CELL_STATES else "")


def _literal(value: Any) -> Any:
    """Wrap a bare string so Rich/Textual render it verbatim.

    Everything shown is user content, and a bare ``str`` is parsed as console
    markup: ``print(data[key])`` would render as ``print(data)`` and
    ``counts[/tmp/x]`` raises ``MarkupError``, taking the panel down. Renderables
    pass through untouched.
    """
    return Text(value) if isinstance(value, str) else value


def _source_preview(source: str) -> str:
    """First line of actual code for the cell-list label.

    Skips the leading ``#`` annotation block so a named cell shows its code; falls
    back to the first non-blank line, or ``(empty)``.
    """
    lines = source.splitlines()
    for line in lines:
        stripped = line.strip()
        if stripped and not stripped.startswith("#"):
            return stripped
    for line in lines:
        if line.strip():
            return line.strip()
    return "(empty)"


class SessionPickerScreen(ModalScreen[str]):
    """Modal list of running sessions; dismisses with the chosen ``session_id``."""

    BINDINGS = [Binding("escape", "dismiss_none", "Cancel")]

    def __init__(self, sessions: list[dict[str, Any]]) -> None:
        super().__init__()
        self._sessions = sessions

    def compose(self) -> ComposeResult:
        yield Static("Select a session to watch", classes="panel-title")
        options = [
            Option(
                f"{s.get('name') or '(unnamed)'}   {s.get('path') or ''}",
                id=str(s.get("session_id")),
            )
            for s in self._sessions
        ]
        yield OptionList(*options, id="session-picker")

    def on_option_list_option_selected(self, event: OptionList.OptionSelected) -> None:
        self.dismiss(str(event.option.id))

    def action_dismiss_none(self) -> None:
        self.app.exit(message="No session selected.")


class DagScreen(ModalScreen[None]):
    """Full-screen layered ASCII view of the notebook DAG (read-only)."""

    BINDINGS = [Binding("escape,d,q", "dismiss", "Close")]

    CSS = """
    DagScreen { align: center middle; }
    #dag-box { width: 90%; height: 90%; border: solid $accent; }
    #dag-art { width: auto; height: auto; padding: 1 2; }
    """

    def __init__(self, dag_text: str) -> None:
        super().__init__()
        self._dag_text = dag_text

    def compose(self) -> ComposeResult:
        yield Static("DAG  (Esc/d/q to close · arrows to scroll)", classes="panel-title")
        with VerticalScroll(id="dag-box"):
            # The art embeds cell names: user content, see _literal.
            yield Static(_literal(self._dag_text), id="dag-art")


class ImageScreen(ModalScreen[None]):
    """Full-screen view of a cell's image output, larger than the panel."""

    BINDINGS = [Binding("escape,i,q", "dismiss", "Close")]

    CSS = """
    ImageScreen { align: center middle; }
    #image-box { width: 95%; height: 95%; border: solid $accent; }
    #image-art { width: auto; height: auto; padding: 1 2; }
    """

    def __init__(self, renderable: Any) -> None:
        super().__init__()
        self._renderable = renderable

    def compose(self) -> ComposeResult:
        yield Static("Image  (Esc/i/q to close · arrows to scroll)", classes="panel-title")
        with VerticalScroll(id="image-box"):
            yield Static(self._renderable, id="image-art")


class HelpScreen(ModalScreen[None]):
    """Full-screen keybinding reference (read-only)."""

    BINDINGS = [Binding("escape,question_mark,q", "dismiss", "Close")]

    CSS = """
    HelpScreen { align: center middle; }
    #help-box { width: 60%; height: auto; max-height: 90%; border: solid $accent; }
    #help-art { width: auto; height: auto; padding: 1 2; }
    """

    # (key, action) rows, mirroring docs/notebook/tui.md.
    _ROWS = [
        ("1", "Focus the cell list (↑/↓ move the selection)"),
        ("2 / 3", "Top: Source / Tests source"),
        ("4 / 5 / 6 / 7", "Bottom: Output / Console / Agent / Results"),
        ("↑ ↓ PgUp PgDn Home End", "Scroll the focused pane"),
        ("n / p", "Data viewer: next / previous page (large tables)"),
        ("s", "Data viewer: sort by the focused column (asc → desc → off)"),
        ("e", "Data viewer: export the table to a CSV in the current dir"),
        ("f", "Toggle follow mode (auto-select the running cell)"),
        ("d", "Show the notebook DAG"),
        ("i", "Enlarge the selected cell's image output"),
        ("r", "Force an immediate resync; after the server closed the session, reopen it"),
        ("[ / ]", "Resize the cell-list ↔ detail boundary (narrower / wider list)"),
        ("- / =", "Resize the top ↔ bottom detail boundary (shorter / taller top)"),
        ("\\", "Reset the panel layout to defaults"),
        ("?", "Show this help"),
        ("q", "Quit"),
    ]

    def compose(self) -> ComposeResult:
        yield Static("Keybindings  (Esc/?/q to close)", classes="panel-title")
        table = Table(show_header=True, header_style="bold", expand=False, box=None)
        table.add_column("Key", style="bold cyan", no_wrap=True)
        table.add_column("Action")
        for key, action in self._ROWS:
            table.add_row(key, action)
        with VerticalScroll(id="help-box"):
            yield Static(table, id="help-art")


# Percent of column width / detail height. Textual has no splitter widget, so
# [ ] and - = nudge these.
_DEFAULT_CELLS_PCT = 38
_DEFAULT_TOP_PCT = 50
_MIN_PCT = 20
_MAX_PCT = 75
_CELLS_STEP = 4
_TOP_STEP = 5


def _nudge(pct: int, delta: int) -> int:
    """Clamp a split percentage to the resizable range ``[_MIN_PCT, _MAX_PCT]``."""
    return max(_MIN_PCT, min(_MAX_PCT, pct + delta))


class NotebookTUI(App[None]):
    """Top-level spectator app."""

    # Detail area: code tabs on top, runtime tabs below. Tabs, so the active
    # pane gets the group's full height.
    CSS = """
    #cells { width: 38%; border: solid $primary; }
    #detail { width: 62%; }
    #detail-top, #detail-bottom { height: 1fr; }
    .scroll-panel { height: 1fr; }
    #source, #testsrc-body, #output, #console-body, #agent, #results-body {
        height: auto; width: 1fr; padding: 0 1;
    }
    #cells:focus, .scroll-panel:focus { background: $boost; }
    .panel-title { background: $primary; color: $text; padding: 0 1; }
    /* Interactive data viewer, hidden until a pageable table output is shown. */
    #output-table { display: none; height: 1fr; border: solid $primary; }
    #output-table:focus { border: solid $accent; }
    """

    BINDINGS = [
        Binding("q", "quit", "Quit"),
        Binding("question_mark", "show_help", "Help"),
        Binding("r", "refresh", "Resync"),
        Binding("d", "show_dag", "DAG"),
        Binding("i", "view_image", "Image"),
        Binding("f", "toggle_follow", "Follow"),
        Binding("1", "focus_cells", "Cells"),
        Binding("2", "show_tab('tab-source')", "Source"),
        Binding("3", "show_tab('tab-testsrc')", "Tests"),
        Binding("4", "show_tab('tab-output')", "Output"),
        Binding("5", "show_tab('tab-console')", "Console"),
        Binding("6", "show_tab('tab-agent')", "Agent"),
        Binding("7", "show_tab('tab-results')", "Results"),
        # Data viewer (only while a pageable table output is shown).
        Binding("n", "table_next", "Next page", show=False),
        Binding("p", "table_prev", "Prev page", show=False),
        Binding("s", "table_sort", "Sort column", show=False),
        Binding("e", "table_export", "Export CSV", show=False),
        # Resize panel boundaries. Printable keys: macOS reserves ctrl+arrows for
        # Mission Control, so the terminal never receives them.
        Binding("right_square_bracket", "resize_cells(1)", "Wider list", show=False),
        Binding("left_square_bracket", "resize_cells(-1)", "Narrower list", show=False),
        Binding("equals_sign", "resize_top(1)", "Taller top", show=False),
        Binding("minus", "resize_top(-1)", "Shorter top", show=False),
        Binding("backslash", "reset_layout", "Reset layout", show=False),
    ]

    # Tab id -> (its TabbedContent group, the scroll region to focus).
    _TAB_INFO = {
        "tab-source": ("#detail-top", "#source-scroll"),
        "tab-testsrc": ("#detail-top", "#testsrc-scroll"),
        "tab-output": ("#detail-bottom", "#output-scroll"),
        "tab-console": ("#detail-bottom", "#console-scroll"),
        "tab-agent": ("#detail-bottom", "#agent-scroll"),
        "tab-results": ("#detail-bottom", "#results-scroll"),
    }

    def __init__(
        self,
        *,
        client: TuiClient,
        session_id: str | None = None,
        notebook_path: str | None = None,
    ) -> None:
        super().__init__()
        self._client = client
        self._session_id = session_id
        self._notebook_path = notebook_path
        self._ws: Any = None
        self.vm = NotebookViewModel()
        self._selected: str | None = None
        self._conn_state = "connecting…"
        # None unless the current output is a server-backed table.
        self._table_view: _TableView | None = None
        # From add_columns: update_cell needs keys, and labels aren't keys.
        self._col_keys: list[Any] = []
        # Enlarged by `i`.
        self._current_image: Any = None
        # So a no-change resync is a no-op (no flicker, no selection jump).
        self._render_sig: tuple[Any, ...] = ()
        # Follow mode: auto-select the cell that starts running.
        self._follow = True
        # The ``session_closed`` payload once the server ends this session.
        self._session_closed: dict[str, Any] | None = None

        self._cells_pct = _DEFAULT_CELLS_PCT
        self._top_pct = _DEFAULT_TOP_PCT

    # -- layout --------------------------------------------------------------

    def compose(self) -> ComposeResult:
        yield Header(show_clock=False)
        with Horizontal():
            yield DataTable(id="cells", cursor_type="row", zebra_stripes=True)
            with Vertical(id="detail"):
                # Top group: cell source + test source.
                with TabbedContent(id="detail-top", initial="tab-source"):
                    with TabPane("Source", id="tab-source"):
                        with VerticalScroll(id="source-scroll", classes="scroll-panel"):
                            yield Static("", id="source")
                    with TabPane("Tests", id="tab-testsrc"):
                        with VerticalScroll(id="testsrc-scroll", classes="scroll-panel"):
                            yield Static("(no tests for this cell)", id="testsrc-body")
                # Bottom group: output, console, agent, test results.
                with TabbedContent(id="detail-bottom", initial="tab-output"):
                    with TabPane("Output", id="tab-output"):
                        with VerticalScroll(id="output-scroll", classes="scroll-panel"):
                            yield Static("", id="output")
                        # Replaces the static preview when a backing artifact exists.
                        yield DataTable(id="output-table", cursor_type="cell", zebra_stripes=True)
                    with TabPane("Console", id="tab-console"):
                        with VerticalScroll(id="console-scroll", classes="scroll-panel"):
                            yield Static("", id="console-body")
                    with TabPane("Agent", id="tab-agent"):
                        with VerticalScroll(id="agent-scroll", classes="scroll-panel"):
                            yield Static("(no agent activity)", id="agent")
                    with TabPane("Results", id="tab-results"):
                        with VerticalScroll(id="results-scroll", classes="scroll-panel"):
                            yield Static("(no tests run)", id="results-body")
        yield Footer()

    # -- lifecycle -----------------------------------------------------------

    async def on_mount(self) -> None:
        table = self.query_one("#cells", DataTable)
        # Time before the label, which clips: it is where a cache hit shows, at any width.
        self._col_keys = list(table.add_columns(" ", "time", "cell"))
        self.query_one("#output-table", DataTable).display = False
        self._set_connection("connecting…")
        self.run_worker(self._bootstrap(), name="bootstrap", exclusive=True)
        # Source edits and add/remove/reorder only arrive in a full snapshot, so
        # poll one. A no-change rebuild is a no-op (see _rebuild_cells).
        self.set_interval(2.5, self._send_sync)

    # -- layout resize -------------------------------------------------------

    def _apply_split(self) -> None:
        """Drive the panel boundaries from the current split ratios."""
        self.query_one("#cells").styles.width = f"{self._cells_pct}%"
        self.query_one("#detail").styles.width = f"{100 - self._cells_pct}%"
        self.query_one("#detail-top").styles.height = f"{self._top_pct}%"
        self.query_one("#detail-bottom").styles.height = f"{100 - self._top_pct}%"

    def action_resize_cells(self, direction: int) -> None:
        """Move the cell-list ↔ detail boundary ([ / ])."""
        self._cells_pct = _nudge(self._cells_pct, direction * _CELLS_STEP)
        self._apply_split()

    def action_resize_top(self, direction: int) -> None:
        """Move the top ↔ bottom detail boundary (- / =)."""
        self._top_pct = _nudge(self._top_pct, direction * _TOP_STEP)
        self._apply_split()

    def action_reset_layout(self) -> None:
        """Restore the default split ratios (backslash)."""
        self._cells_pct = _DEFAULT_CELLS_PCT
        self._top_pct = _DEFAULT_TOP_PCT
        self._apply_split()

    async def _bootstrap(self) -> None:
        try:
            session_id = await self._resolve_session()
        except TuiClientError as exc:
            self.exit(message=str(exc))
            return
        if session_id is None:
            return  # picker cancelled: app already exiting
        self._session_id = session_id
        await self._ws_loop(session_id)

    async def _resolve_session(self) -> str | None:
        if self._session_id:
            return self._session_id
        if self._notebook_path:
            data = await self._client.open_notebook(self._notebook_path)
            sid = data.get("session_id")
            return str(sid) if sid else None

        sessions = await self._client.list_sessions()
        if not sessions:
            raise TuiClientError(
                "No running notebook sessions. Open one (in the web UI or via "
                "`POST /v1/notebooks/open`), or pass --notebook <path>."
            )
        if len(sessions) == 1:
            sid = str(sessions[0].get("session_id"))
        else:
            sid = await self.push_screen_wait(SessionPickerScreen(sessions))
        # Kept so a session the server closes can be reopened by path.
        paths = {str(s.get("session_id")): s.get("path") for s in sessions}
        self._notebook_path = paths.get(sid) or None
        return sid

    async def action_refresh(self) -> None:
        if self._session_closed is not None:
            self._reopen()
            return
        await self._send_sync()

    def _reopen(self) -> None:
        """Open the closed notebook again by path, as a new session."""
        if not self._notebook_path:
            self._notify_closed()
            return
        self.run_worker(
            self._reopen_and_attach(self._notebook_path), name="bootstrap", exclusive=True
        )

    async def _reopen_and_attach(self, path: str) -> None:
        self._set_connection("reopening…")
        try:
            data = await self._client.open_notebook(path)
        except TuiClientError as exc:
            self._set_connection("session closed  ·  r to reopen")
            self.notify(str(exc), severity="error", title="Reopen failed")
            return
        self._session_closed = None
        self._session_id = str(data["session_id"])
        await self._ws_loop(self._session_id)

    def action_show_dag(self) -> None:
        """Open the layered DAG view of the current cells/edges."""
        if not self.vm.cell_order:
            return
        labels = {cid: (self.vm.cells[cid].name or cid) for cid in self.vm.cell_order}
        statuses = {cid: cell_state(self.vm.cells[cid]) for cid in self.vm.cell_order}
        dag_text = render_dag(
            self.vm.cell_order, labels, statuses, self.vm.edges, selected=self._selected
        )
        self.push_screen(DagScreen(dag_text))

    def action_view_image(self) -> None:
        """Enlarge the selected cell's image output to (almost) full screen."""
        if self._current_image is not None:
            self.push_screen(ImageScreen(self._current_image))

    def action_show_help(self) -> None:
        """Show the keybinding reference."""
        self.push_screen(HelpScreen())

    def action_focus_cells(self) -> None:
        """Focus the cell list so up/down move the selection."""
        try:
            self.query_one("#cells", DataTable).focus()
        except Exception:  # noqa: BLE001 (not mounted yet)
            return

    def action_show_tab(self, tab_id: str) -> None:
        """Switch to a detail tab (in its group) and focus its scroll region."""
        try:
            group_id, scroll_id = self._TAB_INFO[tab_id]
            self.query_one(group_id, TabbedContent).active = tab_id
            self.query_one(scroll_id, VerticalScroll).focus()
        except Exception:  # noqa: BLE001 (not mounted yet)
            return

    # -- WS loop -------------------------------------------------------------

    async def _ws_loop(self, session_id: str) -> None:
        url = self._client.ws_url(session_id)
        backoff = 1.0
        # A closed session refuses reconnects, so ``session_closed`` ends the loop.
        while self._session_closed is None:
            try:
                # max_size=None: display outputs routinely exceed the 1 MiB
                # default, and a 1009 close becomes a reconnect storm as the
                # server resends the same frame. The browser has no cap either.
                async with websockets.connect(url, max_size=None) as ws:
                    self._ws = ws
                    backoff = 1.0
                    self._set_connection("connected")
                    await self._send_sync()
                    async for raw in ws:
                        self._dispatch(raw)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 (any drop → reconnect with backoff)
                self._ws = None
                if self._session_closed is None and _upgrade_refused(exc):
                    # The server no longer has this session (most often it restarted),
                    # and every retry would be refused the same way.
                    self._session_closed = {
                        "reason": "not found",
                        "message": "The server no longer has this session; it may have restarted.",
                    }
                    self._notify_closed()
                if self._session_closed is not None:
                    break
                self._set_connection(f"reconnecting… ({type(exc).__name__})")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 10.0)
        self._ws = None

    async def _send_sync(self) -> None:
        if self._ws is None:
            return
        await self._ws.send(
            json.dumps({"type": "notebook_sync", "seq": 0, "ts": _utc_iso_z(), "payload": {}})
        )

    def _dispatch(self, raw: str | bytes) -> None:
        try:
            message = json.loads(raw)
        except (ValueError, TypeError):
            return
        if not isinstance(message, dict):
            return
        msg_type = message.get("type")
        payload = message.get("payload")
        if not isinstance(msg_type, str) or not isinstance(payload, dict):
            return

        if msg_type == "notebook_state":
            self.vm.apply_notebook_state(payload)
            self._rebuild_cells()
            self._render_status()
            return
        if msg_type == "session_closed":
            self._session_closed = payload
            self._notify_closed()
            return
        changed = self.vm.apply_frame(msg_type, payload)
        for cid in changed:
            self._refresh_cell(cid)
        if self._follow and msg_type == "cell_status":
            cid = payload.get("cell_id")
            if isinstance(cid, str):
                cell = self.vm.cells.get(cid)
                if cell is not None and cell.status == "running":
                    self._select_cell(cid)
        # Notebook-level activity updates the header even when no cell changed.
        self._render_status()
        if msg_type.startswith("agent_"):
            self._render_agent()

    def _notify_closed(self) -> None:
        """Say the server closed the session, why, and how to get it back."""
        closed = self._session_closed or {}
        reason = closed.get("reason")
        if self._notebook_path:
            self._set_connection(f"session closed ({reason})  ·  r to reopen")
            hint = "Press r to reopen it."
        else:
            self._set_connection(f"session closed ({reason})")
            hint = "Reopen it with `strata watch PATH` (or in the web UI) to start a new session."
        message = closed.get("message")
        self.notify(
            f"{message} {hint}",
            title="Session closed",
            severity="warning",
            timeout=60,
            markup=False,
        )

    # -- rendering -----------------------------------------------------------

    def _set_connection(self, state: str) -> None:
        self._conn_state = state
        self._render_status()

    def action_toggle_follow(self) -> None:
        self._follow = not self._follow
        self._render_status()

    def _render_status(self) -> None:
        self.title = self.vm.notebook_name or "Strata Notebook"
        bits = [self._conn_state]
        if self._follow:
            bits.append("⏵ follow")
        if self.vm.banner:
            bits.append(self.vm.banner)
        self.sub_title = "  ·  ".join(bits)

    def _select_cell(self, cid: str) -> None:
        """Move the cell-list cursor to *cid* (which refreshes the detail panels)."""
        if cid not in self.vm.cell_order:
            return
        table = self.query_one("#cells", DataTable)
        try:
            table.move_cursor(row=self.vm.cell_order.index(cid), animate=False)
        except Exception:  # noqa: BLE001 (row not materialized yet)
            return

    def _render_agent(self) -> None:
        body = "\n".join(self.vm.agent_feed) if self.vm.agent_feed else "(no agent activity)"
        self.query_one("#agent", Static).update(_literal(body))
        label = f"Agent · {self.vm.agent_status}" if self.vm.agent_status else "Agent"
        try:
            self.query_one("#detail", TabbedContent).get_tab("tab-agent").label = label
        except Exception:  # noqa: BLE001 (tab not mounted yet)
            pass
        self.query_one("#agent-scroll", VerticalScroll).scroll_end(animate=False)

    def _rebuild_cells(self) -> None:
        self._set_connection("connected")
        sig = tuple(
            (
                cid,
                c.status,
                c.name,
                c.iteration,
                c.duration_ms,
                c.cache_hit,
                c.remote_worker,
                c.blocked,
                c.source,
                c.test_summary,
            )
            for cid in self.vm.cell_order
            for c in (self.vm.cells[cid],)
        )
        if sig == self._render_sig:
            return
        self._render_sig = sig

        table = self.query_one("#cells", DataTable)
        table.clear()
        for cid in self.vm.cell_order:
            cell = self.vm.cells[cid]
            table.add_row(
                _state_cell(cell), _time_str(cell), _literal(self._cell_label(cell)), key=cid
            )
        if self.vm.cell_order:
            if self._selected not in self.vm.cells:
                self._selected = self.vm.cell_order[0]
            # clear() reset the cursor to row 0.
            try:
                table.move_cursor(row=self.vm.cell_order.index(self._selected), animate=False)
            except Exception:  # noqa: BLE001 (row not materialized yet)
                pass
            self._show_detail(self._selected)

    def _cell_label(self, cell: CellView) -> str:
        name = cell.name or cell.id[:8]
        bits = []
        if cell.iteration:
            bits.append(f"[{cell.iteration}]")
        if cell.test_summary:
            bits.append(cell.test_summary)
        suffix = ("  " + "  ".join(bits)) if bits else ""
        return f"{name}  {_source_preview(cell.source)[:40]}{suffix}"

    def _refresh_cell(self, cid: str) -> None:
        cell = self.vm.cells.get(cid)
        if cell is None:
            return
        if not self._col_keys:
            return
        table = self.query_one("#cells", DataTable)
        status_col, time_col, cell_col = self._col_keys
        # update_width=True, or columns keep their pre-run width and clip later
        # values ("cached" -> "cach").
        try:
            table.update_cell(cid, status_col, _state_cell(cell), update_width=True)
            table.update_cell(cid, cell_col, _literal(self._cell_label(cell)), update_width=True)
            table.update_cell(cid, time_col, _time_str(cell), update_width=True)
        except Exception:  # noqa: BLE001 (row may not exist yet, pre-snapshot frame)
            return
        if cid == self._selected:
            self._show_detail(cid)

    def on_data_table_row_highlighted(self, event: DataTable.RowHighlighted) -> None:
        cid = event.row_key.value if event.row_key else None
        if isinstance(cid, str):
            self._selected = cid
            self._show_detail(cid)

    def _show_detail(self, cid: str) -> None:
        cell = self.vm.cells.get(cid)
        if cell is None:
            return
        self.query_one("#source", Static).update(_literal(_source_renderable(cell)))
        self.query_one("#testsrc-body", Static).update(_literal(_test_source_renderable(cell)))
        output = self.query_one("#output", Static)
        output_scroll = self.query_one("#output-scroll")
        output_table = self.query_one("#output-table", DataTable)
        markdown = _single_markdown(cell)
        table = None if markdown is not None else _single_table(cell)
        uri = _single_table_uri(cell) if table is not None else None
        image = None if (markdown is not None or table is not None) else _image_renderable(cell)
        self._current_image = image  # for `i` to enlarge

        if table is not None and uri is not None and self._session_id:
            output_scroll.display = False
            output_table.display = True
            self._start_table_view(cid, uri, [str(c) for c in table[0]])
        else:
            output_scroll.display = True
            output_table.display = False
            self._table_view = None
            if markdown is not None:
                output.update(Markdown(markdown))
            elif table is not None:
                output.update(_render_table(*table))
            elif image is not None:
                output.update(image)
            else:
                output.update(_literal(_render_outputs(cell)))

        self.query_one("#console-body", Static).update(
            _literal(cell.console or "(no console output)")
        )
        self.query_one("#results-body", Static).update(_literal(_render_tests(cell)))

    # -- data viewer ---------------------------------------------------------

    def _table_active(self) -> bool:
        """True when the interactive table is the visible output (keys apply)."""
        return self._table_view is not None and self.query_one("#output-table", DataTable).display

    def _start_table_view(self, cell_id: str, uri: str, columns: list[str]) -> None:
        """Begin a fresh windowed view of *uri* and fetch its first page."""
        self._table_view = _TableView(cell_id=cell_id, artifact_uri=uri, columns=columns)
        table = self.query_one("#output-table", DataTable)
        table.clear(columns=True)
        table.border_title = "loading…"
        # Text, not str: a str is markup, where ``[n]`` is a style tag and vanishes.
        table.border_subtitle = Text("[n]ext [p]rev  [s]ort col  [e]xport csv")
        self.run_worker(self._load_table_page(), group="table", exclusive=True)

    async def _load_table_page(self) -> None:
        view = self._table_view
        if view is None or not self._session_id:
            return
        try:
            page = await self._client.get_cell_data_page(
                self._session_id,
                view.cell_id,
                view.artifact_uri,
                offset=view.offset,
                limit=view.limit,
                sort_by=view.sort_by,
                sort_dir=view.sort_dir,
            )
        except TuiClientError as exc:
            self.notify(str(exc), severity="error", title="Data viewer")
            return
        # A cell switch may have replaced the view mid-fetch.
        if self._table_view is not view or not page.get("pageable"):
            return
        self._render_table_page(page)

    def _render_table_page(self, page: dict[str, Any]) -> None:
        view = self._table_view
        if view is None:
            return
        columns = [str(c) for c in page.get("columns", [])]
        rows = [r for r in (page.get("rows") or []) if isinstance(r, list)]
        view.columns = columns
        view.total = int(page.get("total") or 0)
        view.offset = int(page.get("offset") or 0)
        table = self.query_one("#output-table", DataTable)
        table.clear(columns=True)
        if columns:
            table.add_columns(*[_literal(c) for c in columns])
        for row in rows:
            table.add_row(*[_literal(_cell_str(v)) for v in row])
        start = view.offset + 1 if rows else 0
        end = view.offset + len(rows)
        sort_note = f"  ·  sort {view.sort_by} {view.sort_dir}" if view.sort_by else ""
        table.border_title = f"{start:,}–{end:,} of {view.total:,} rows{sort_note}"

    def action_table_next(self) -> None:
        view = self._table_view
        if not self._table_active() or view is None:
            return
        if view.offset + view.limit >= view.total:
            return
        view.offset += view.limit
        self.run_worker(self._load_table_page(), group="table", exclusive=True)

    def action_table_prev(self) -> None:
        view = self._table_view
        if not self._table_active() or view is None or view.offset == 0:
            return
        view.offset = max(0, view.offset - view.limit)
        self.run_worker(self._load_table_page(), group="table", exclusive=True)

    def action_table_sort(self) -> None:
        view = self._table_view
        if not self._table_active() or view is None or not view.columns:
            return
        col_index = self.query_one("#output-table", DataTable).cursor_column
        if col_index >= len(view.columns):
            return
        col = view.columns[col_index]
        if view.sort_by != col:
            view.sort_by, view.sort_dir = col, "asc"
        elif view.sort_dir == "asc":
            view.sort_dir = "desc"
        else:
            view.sort_by, view.sort_dir = None, "asc"  # third press clears the sort
        view.offset = 0
        self.run_worker(self._load_table_page(), group="table", exclusive=True)

    def action_table_export(self) -> None:
        if self._table_active():
            self.run_worker(self._export_table(), group="table-export", exclusive=True)

    async def _export_table(self) -> None:
        view = self._table_view
        if view is None or not self._session_id:
            return
        try:
            data = await self._client.export_cell_data(
                self._session_id,
                view.cell_id,
                view.artifact_uri,
                fmt="csv",
                sort_by=view.sort_by,
                sort_dir=view.sort_dir,
            )
        except TuiClientError as exc:
            self.notify(str(exc), severity="error", title="Export")
            return
        dest = Path.cwd() / f"{view.cell_id}.csv"
        try:
            dest.write_bytes(data)
        except OSError as exc:
            self.notify(f"write failed: {exc}", severity="error", title="Export")
            return
        self.notify(f"{len(data):,} bytes → {dest}", title="Exported CSV")


def _test_source_renderable(cell: CellView):
    """Syntax-highlighted test source for the top Tests tab (the test *code*)."""
    if not cell.test_source:
        return "(no tests for this cell)"
    try:
        return Syntax(cell.test_source, "python", theme="one-dark", word_wrap=True)
    except Exception:  # noqa: BLE001 (pygments hiccup → raw source)
        return cell.test_source


_TEST_GLYPH = {"passed": "✓", "failed": "✗", "error": "⚠", "skipped": "○"}
_TEST_STYLE = {"passed": "green", "failed": "red", "error": "yellow", "skipped": "dim"}


def _render_tests(cell: CellView):
    """The 'pytest window': per-test outcomes + failure messages for the cell."""
    if cell.test_unavailable:
        return "pytest is not available in this notebook's environment."
    if not cell.test_cases:
        # A summary with no cases means 0 tests collected; no summary, nothing ran.
        return cell.test_summary or "(no tests run)"
    text = Text()
    if cell.test_summary:
        text.append(f"{cell.test_summary}\n\n", style="bold")
    for case in cell.test_cases:
        outcome = str(case.get("outcome") or "")
        name = str(case.get("name") or case.get("nodeid") or "?")
        text.append(f"{_TEST_GLYPH.get(outcome, '?')} {name}\n", style=_TEST_STYLE.get(outcome, ""))
        message = str(case.get("message") or "")
        if message and outcome in ("failed", "error"):
            for line in message.splitlines():
                text.append(f"    {line}\n", style="dim")
    return text


def _single_markdown(cell: CellView) -> str | None:
    """Return markdown to render in the Output tab, else None.

    Either a markdown-language cell's own source, or a cell whose single display
    output is one markdown block.
    """
    if cell.error or cell.stream_text or cell.outputs:
        return None
    if cell.language == "markdown" and not cell.display_outputs:
        return cell.source or None
    if len(cell.display_outputs) != 1:
        return None
    output = cell.display_outputs[0]
    if output.get("content_type") == "text/markdown" and isinstance(
        output.get("markdown_text"), str
    ):
        return output["markdown_text"]
    return None


_SOURCE_LEXERS = {
    "python": "python",
    "sql": "sql",
    "markdown": "markdown",
    "r": "r",
    "prompt": "markdown",  # prompt cells are templated text
}


def _source_renderable(cell: CellView):
    """Syntax-highlighted source for the cell's language (plain text on failure)."""
    if not cell.source:
        return "(empty)"
    lexer = _SOURCE_LEXERS.get(cell.language, "python")
    try:
        # Matches the web UI's theme; Textual downsamples on non-truecolor terminals.
        return Syntax(cell.source, lexer, theme="one-dark", word_wrap=True)
    except Exception:  # noqa: BLE001 (unknown lexer or pygments hiccup → raw source)
        return cell.source


def _time_str(cell: CellView) -> str:
    """The cell list's text beside the glyph: a state's label, or a finished run's '0.4s'."""
    state = cell_state(cell)
    if state not in ("idle", "ready"):
        return state
    ms = cell.duration_ms
    if ms is None:
        return ""
    return f"{ms / 1000:.1f}s" if ms >= 1000 else f"{ms}ms"


@dataclass
class _TableView:
    """Live state for the interactive data viewer (the #output-table DataTable).

    Paging and sorting are server-side, so each move refetches. ``columns`` mirrors
    the last page so the sort action can name the focused column.
    """

    cell_id: str
    artifact_uri: str
    offset: int = 0
    limit: int = 50
    total: int = 0
    sort_by: str | None = None
    sort_dir: str = "asc"
    columns: list[str] = field(default_factory=list)


def _is_table(output: dict[str, Any]) -> bool:
    """True for a tabular output (arrow/ipc with named columns + a row preview)."""
    return (
        str(output.get("content_type") or "").startswith("arrow")
        and isinstance(output.get("columns"), list)
        and bool(output.get("columns"))
        and isinstance(output.get("preview"), list)
    )


def _output_candidates(cell: CellView) -> list[dict[str, Any]]:
    """What the Output tab may render whole: the displayed values, else the variables.

    A displayed variable is also a stored one, so taking both would count it twice.
    """
    return [o for o in (cell.display_outputs or cell.outputs) if isinstance(o, dict)]


def _single_table(cell: CellView) -> tuple[list[str], list[Any], int | None] | None:
    """Return ``(columns, preview_rows, total_rows)`` for a single tabular output, else None."""
    if cell.error or cell.stream_text:
        return None
    candidates = _output_candidates(cell)
    if len(candidates) != 1 or not _is_table(candidates[0]):
        return None
    output = candidates[0]
    rows = output.get("rows")
    return (
        [str(c) for c in output["columns"]],
        output["preview"],
        rows if isinstance(rows, int) else None,
    )


def _single_table_uri(cell: CellView) -> str | None:
    """The ``artifact_uri`` of the cell's single tabular output, if any.

    Selects the same output as ``_single_table``. ``None`` when there is no single
    table or it has no artifact URI to page.
    """
    if cell.error or cell.stream_text:
        return None
    candidates = _output_candidates(cell)
    if len(candidates) != 1 or not _is_table(candidates[0]):
        return None
    uri = candidates[0].get("artifact_uri")
    return uri if isinstance(uri, str) and uri else None


# More columns than this are illegible in a terminal; the caption notes the rest.
_MAX_TABLE_COLS = 8


def _render_table(columns: list[str], preview: list[Any], total: int | None) -> Table:
    """Build a Rich table from a serialized preview (at most 20 rows by 8 columns).

    Values truncate to one line; extra rows and columns are noted in the caption.
    """
    table = Table(show_header=True, header_style="bold", expand=False)
    shown = columns[:_MAX_TABLE_COLS]
    extra_cols = len(columns) - len(shown)
    for name in shown:
        table.add_column(_literal(name), overflow="ellipsis", max_width=24, no_wrap=True)
    if extra_cols:
        table.add_column("…")
    for row in preview[:20]:
        if isinstance(row, list):
            cells = [_literal(_cell_str(v)) for v in row[: len(shown)]]
        elif isinstance(row, dict):  # defensive: map by column name
            cells = [_literal(_cell_str(row.get(name))) for name in shown]
        else:
            continue
        if extra_cols:
            cells.append("…")
        table.add_row(*cells)
    shown_rows = len(preview[:20])
    notes = []
    if total is not None and total > shown_rows:
        notes.append(f"{shown_rows} of {total} rows")
    if extra_cols:
        notes.append(f"+{extra_cols} more cols")
    if notes:
        table.caption = "showing " + ", ".join(notes)
    return table


def _cell_str(value: Any) -> str:
    text = "" if value is None else str(value)
    return text if len(text) <= 40 else text[:37] + "…"


def _decode_data_url(url: str) -> bytes | None:
    """Decode a ``data:image/...;base64,<...>`` URL to raw bytes (None if malformed)."""
    marker = "base64,"
    idx = url.find(marker)
    if not url.startswith("data:image/") or idx == -1:
        return None
    try:
        return base64.b64decode(url[idx + len(marker) :])
    except (ValueError, binascii.Error):
        return None


def _single_image(cell: CellView) -> str | None:
    """Return the data URL when the cell's output is exactly one image, else None."""
    if cell.error or cell.stream_text:
        return None
    candidates = _output_candidates(cell)
    if len(candidates) != 1:
        return None
    output = candidates[0]
    if output.get("content_type") == "image/png" and isinstance(output.get("inline_data_url"), str):
        return output["inline_data_url"]
    return None


def _image_renderable(cell: CellView) -> Any | None:
    """A terminal-image renderable for a single-image cell, or None to fall back.

    ``TerminalImage`` picks kitty / iTerm / Sixel, else Unicode half-blocks.
    """
    url = _single_image(cell)
    if url is None:
        return None
    raw = _decode_data_url(url)
    if raw is None:
        return None
    try:
        # auto/auto keeps the aspect ratio and fills the container, inline or full-screen.
        return TerminalImage(PILImage.open(io.BytesIO(raw)), width="auto", height="auto")
    except (OSError, ValueError):  # not a decodable image
        return None


def _render_outputs(cell: CellView) -> str:
    """Best-effort text rendering of a cell's outputs (rich types → 'open in Vue')."""
    if cell.error:
        return f"[error]\n{cell.error}"

    parts: list[str] = []
    shown = None
    for output in cell.display_outputs:
        # A @per_variant cell shows each variant's in turn, an @each cell each item's, as
        # its console names them.
        instance = next(
            ((label, output[label]) for label in ("variant", "item") if output.get(label)), None
        )
        if instance and instance != shown:
            parts.append(f"[{instance[0]}={instance[1]}]")
        shown = instance
        content_type = str(output.get("content_type") or "")
        if content_type == "text/markdown" and isinstance(output.get("markdown_text"), str):
            parts.append(output["markdown_text"])
        elif content_type in ("image/png", "text/html"):
            parts.append(f"[{content_type}: open in the web UI to view]")
        elif output.get("preview") is not None:
            parts.append(str(output["preview"]))
        elif content_type:
            parts.append(f"[{content_type}]")

    if cell.stream_text:
        parts.append(cell.stream_text)

    for output in cell.outputs:
        if not isinstance(output, dict):
            continue
        name = output.get("name") or output.get("variable") or "?"
        content_type = output.get("content_type") or ""
        preview = output.get("preview")
        summary = f"{name}: {content_type}"
        if preview is not None:
            summary += f" = {preview}"
        parts.append(summary)

    return "\n\n".join(parts) if parts else "(no output)"
