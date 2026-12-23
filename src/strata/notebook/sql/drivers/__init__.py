"""SQL driver adapters: the built-in ones, and those of installed packages.

Each module exposes ``register()``, which ``register_default_adapters`` calls.
A driver module must import its ADBC package lazily (inside ``open()``), so the
module always imports and registers, and ``open()`` raises a ``RuntimeError``
with the install hint. ``ImportError`` is therefore never swallowed here.

A package adds a driver with an entry point in the ``strata.sql_drivers`` group that
names a ``DriverAdapter`` class or a function returning one
(``docs/reference/sql-drivers.md``).
"""

from __future__ import annotations

import importlib
import logging
from importlib.metadata import entry_points

from strata.notebook.sql.registry import known_drivers, register_adapter

logger = logging.getLogger(__name__)

DRIVER_GROUP = "strata.sql_drivers"

# Add an entry only once the module exists and exposes ``register()``.
_BUILTIN_DRIVERS: tuple[str, ...] = (
    "postgresql",
    "sqlite",
    "snowflake",
    "bigquery",
    "duckdb",
)


def register_default_adapters() -> None:
    """Import each built-in driver module and call its ``register()``.

    Explicit, not import-time registration, because a cached module does not
    re-run on import and a registry reset by ``_reset_for_tests`` would stay
    empty. Idempotent. ``ImportError`` from a built-in module propagates as a bug.
    Installed packages' drivers follow.
    """
    for module_name in _BUILTIN_DRIVERS:
        mod = importlib.import_module(f"strata.notebook.sql.drivers.{module_name}")
        register_fn = getattr(mod, "register", None)
        if not callable(register_fn):
            raise RuntimeError(
                f"built-in driver module {module_name!r} is missing a "
                "callable ``register()``; every driver module must expose one"
            )
        register_fn()
    _register_installed_drivers()


def _register_installed_drivers() -> None:
    """Register each installed package's driver. One that fails to load, or takes a name
    already registered, is logged and left out: a notebook that uses it reports
    ``connection_driver_unknown``, and every other notebook still opens."""
    for entry in entry_points(group=DRIVER_GROUP):
        try:
            adapter = entry.load()()
        except Exception:  # noqa: BLE001 - another package's code
            logger.exception("SQL driver %s (%s) did not load", entry.name, entry.value)
            continue
        if adapter.name in known_drivers():
            logger.error(
                "SQL driver %s (%s) is left out: the name is taken", adapter.name, entry.value
            )
            continue
        register_adapter(adapter)


def builtin_driver_names() -> tuple[str, ...]:
    """Names of the built-in driver modules ``register_default_adapters`` imports."""
    return _BUILTIN_DRIVERS
