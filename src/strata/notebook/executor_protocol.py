"""What the server and a notebook worker agree on, apart from the worker's HTTP app.

The CLI dispatches to workers too; importing these from ``remote_executor`` loaded
FastAPI into every ``strata run`` (#1848).
"""

from __future__ import annotations

NOTEBOOK_EXECUTOR_PROTOCOL_VERSION = "notebook-cell-v1"
NOTEBOOK_EXECUTOR_TRANSFORM_REF = "notebook_cell@v1"
