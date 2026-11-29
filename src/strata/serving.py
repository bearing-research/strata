"""Whether this process is the Strata server, asked without importing it.

Importing ``strata.server`` builds every route, about a second; a process that has not
imported it is not the server, so a CLI command finds out here for nothing (#1730).
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from strata.config import StrataConfig


def server_config() -> StrataConfig | None:
    """The running server's config, or None outside the server."""
    server = sys.modules.get("strata.server")
    if server is None:
        return None
    try:
        return server.get_state().config
    except RuntimeError:
        return None
