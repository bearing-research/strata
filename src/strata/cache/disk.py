"""Disk cache for Arrow IPC row group data."""

import logging
import os
import re
import shutil
import threading
from collections.abc import Iterator
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Protocol

import pyarrow as pa
import pyarrow.ipc as ipc
import recondo
from recondo.arrow import encode_pyarrow, put_arrow
from vestigo.file_modes import private_dir

from strata.cache.metrics import get_eviction_tracker
from strata.cache.stats import get_cache_histogram
from strata.config import StrataConfig
from strata.fetcher import Fetcher, create_fetcher
from strata.observability.metrics import MetricsCollector
from strata.observability.tracing import trace_span
from strata.types import CacheGranularity, CacheKey, ReadPlan, Task

# Bump when an entry's content changes for the same key. Baked into the directory layout; a
# DiskCache deletes other versions' directories at startup, since nothing else would evict them.
# What a version's directory holds is recondo's layout, which has a version of its own.
CACHE_VERSION = 8

# A cache directory of some version, current or not: ``v`` and digits only.
_VERSION_DIR = re.compile(r"v\d+")
# What every version has written under its directory: recondo's own version directory (from 8 on),
# then hex-named directories (a tenant prefix of 8, then two levels of 2; version 1 had no tenant
# prefix) holding entries, their metadata sidecars and write temp files.
_CACHE_SUBDIR = re.compile(r"v\d+|[0-9a-f]{2}|[0-9a-f]{8}")
_CACHE_FILE_SUFFIXES = (".arrowstream", ".meta.json", ".tmp", ".pin", "boot_id")

# One entry's blocks and its sidecar's, the least a recondo cache can be limited to.
_LEAST_CACHE_BYTES = 8192

logger = logging.getLogger(__name__)


@dataclass
class CacheEntryMetadata:
    """Sidecar metadata for one cached row group.

    ``columns`` is ``None`` for all columns; ``created_at`` is epoch seconds.
    """

    table_id: str
    file_path: str
    row_group_id: int
    columns: list[str] | None
    num_rows: int
    size_bytes: int
    created_at: float


@dataclass
class CacheStats:
    """Aggregate statistics for the disk cache (current cache version only).

    Timestamps are epoch seconds, ``None`` when empty.
    """

    total_entries: int
    total_size_bytes: int
    max_size_bytes: int
    usage_percent: float
    oldest_entry: float | None
    newest_entry: float | None
    entries_by_table: dict[str, int]


class Cache(Protocol):
    """Interface for cache backends."""

    def get(self, key: CacheKey) -> pa.RecordBatch | None:
        """Return the cached record batch for ``key``, or ``None`` on a miss."""
        ...

    def put(self, key: CacheKey, batch: pa.RecordBatch) -> None:
        """Store ``batch`` under ``key``."""
        ...

    def contains(self, key: CacheKey) -> bool:
        """Return whether ``key`` is cached."""
        ...

    def clear(self) -> None:
        """Remove all cached data."""
        ...


def _not_a_cache_entry(tree: Path) -> Path | None:
    """The first thing under *tree* that a cache does not write, or ``None``."""
    for root, dirs, files in os.walk(tree):
        for name in dirs:
            if not _CACHE_SUBDIR.fullmatch(name):
                return Path(root) / name
        for name in files:
            if not name.endswith(_CACHE_FILE_SUFFIXES):
                return Path(root) / name
    return None


@dataclass(frozen=True)
class _EntryKey:
    """A :class:`CacheKey` as recondo takes one: its tenant and its hash at one granularity."""

    key: CacheKey
    granularity: CacheGranularity

    @property
    def tenant(self) -> str:
        return self.key.tenant_id

    def hex(self) -> str:
        return self.key.to_hex(self.granularity)


class DiskCache:
    """Row groups in a :class:`recondo.Cache`, each an Arrow IPC stream file named by its key hash.

    The on-disk format is the network format, so a hit is a file read with no Arrow parsing.
    """

    def __init__(
        self,
        config: StrataConfig,
        metrics: MetricsCollector | None = None,
    ) -> None:
        """Create the cache directory and remove other cache versions' directories."""
        self.cache_dir = config.cache_dir
        self.max_size_bytes = config.max_cache_size_bytes
        self.granularity = config.cache_granularity
        self.metrics = metrics or MetricsCollector()

        # Row groups of every tenant's tables: no other account on the host reads them.
        private_dir(self.cache_dir)
        self._remove_other_versions()
        self._store = recondo.Cache(
            self.cache_dir / f"v{CACHE_VERSION}",
            # A smaller limit than recondo takes holds no row group either way.
            max_bytes=max(self.max_size_bytes, _LEAST_CACHE_BYTES),
            # The limit holds in a burst too; a row group evicted at once is read again.
            grace_seconds=0,
            on_evict=self._record_eviction,
        )
        self._recorded_writes = 0
        self._recording = threading.Lock()

    def _remove_other_versions(self) -> None:
        """Delete the directories of other cache versions.

        Size accounting and eviction only walk the current version, so old ones would never be
        evicted. Only ``v<N>`` directories holding nothing but cache files are removed, since
        ``cache_dir`` may hold the user's own files.
        """
        current = f"v{CACHE_VERSION}"
        for item in self.cache_dir.iterdir():
            if item.name == current or not _VERSION_DIR.fullmatch(item.name):
                continue
            if not item.is_dir():
                continue
            foreign = _not_a_cache_entry(item)
            if foreign is not None:
                logger.warning(
                    "Left %s in the cache directory: it holds %s, which the cache did not write",
                    item,
                    foreign,
                )
                continue
            try:
                shutil.rmtree(item)
            except OSError as e:
                # Another process sharing the cache may be removing it too; a
                # leftover directory is not worth failing startup over.
                logger.warning("Could not remove cache directory %s: %s", item, e)
                continue
            logger.info("Removed cache directory %s left by another cache version", item)

    def _record_eviction(self, report: recondo.EvictionReport) -> None:
        self.metrics.record_cache_eviction(report.evicted, report.bytes_evicted)
        get_eviction_tracker().record_eviction(
            files_evicted=report.evicted,
            bytes_evicted=report.bytes_evicted,
            cache_size_before=report.size_bytes + report.bytes_evicted,
            cache_size_after=report.size_bytes,
            reason="size_limit",
        )

    def _key(self, key: CacheKey) -> _EntryKey:
        return _EntryKey(key, self.granularity)

    def get(self, key: CacheKey) -> pa.RecordBatch | None:
        """Return the cached record batch for ``key``, or ``None`` on a miss.

        Parses the stream; use :meth:`get_as_stream_bytes` for the zero-parse path. An entry that
        fails to parse is treated as corrupt and removed; one that fails to read is a miss.
        """
        # Not memory-mapped: a disk that fails under a map kills the process, not the read.
        stream_bytes = self.get_as_stream_bytes(key)
        if stream_bytes is None:
            return None
        try:
            batches = list(ipc.open_stream(stream_bytes))
        except (pa.ArrowException, OSError):
            # The bytes are in memory, so either error is the entry's: corrupt, remove it.
            self._store.delete(self._key(key))
            return None
        return batches[0] if batches else None

    def get_as_stream_bytes(self, key: CacheKey) -> bytes | None:
        """Return cached Arrow IPC stream bytes, unparsed, or ``None`` on a miss or read failure.

        Only the stream's first and last bytes are checked, which catches a zeroed, empty or
        truncated entry; :meth:`get` finds the rest by parsing.
        """
        return self._store.get_bytes(self._key(key))

    def get_path(self, key: CacheKey) -> Path | None:
        """Return the cache file path for ``key``, or ``None`` on a miss."""
        return self._store.get_path(self._key(key))

    def put(self, key: CacheKey, batch: pa.RecordBatch) -> None:
        """Store ``batch`` under ``key``; one the disk refuses is logged, and a miss later."""
        if not self._store.root.exists():
            private_dir(self._store.root)  # the cache directory is safe to delete at any time
        put_arrow(
            self._store,
            self._key(key),
            # A Table would drop a batch with no rows, which a row group deleted whole is.
            pa.RecordBatchReader.from_batches(batch.schema, [batch]),
            attrs={
                "table_id": key.table_id,
                "file_path": key.file_path,
                "row_group_id": key.row_group_id,
                "num_rows": batch.num_rows,
            },
            encoder=encode_pyarrow,
        )
        with self._recording:
            # What was written since the last look, by this put or one beside it: each byte once.
            written = self._store.stats().bytes_written
            self.metrics.record_cache_write(written - self._recorded_writes)
            self._recorded_writes = written

    def contains(self, key: CacheKey) -> bool:
        """Return whether ``key`` is cached."""
        return self._store.contains(self._key(key))

    def clear(self) -> None:
        """Remove all cached data (preserving ``metadata.sqlite``).

        Raises:
            OSError: some of it is still there.
        """
        if left := self._store.clear():
            raise OSError(f"{left} cached row groups could not be removed")
        for item in self.cache_dir.iterdir():
            # Skip the metadata database (MetadataStore's) and its -wal / -shm sidecars. In WAL mode
            # those hold committed, uncheckpointed transactions and the index every live connection
            # maps; deleting them can lose metadata and raise SQLITE_IOERR.
            if item == self._store.root or item.name.startswith("metadata.sqlite"):
                continue
            if item.is_dir():
                shutil.rmtree(item)
            else:
                item.unlink()

    def get_size_bytes(self) -> int:
        """Return the disk the cache takes in bytes, as this process last counted it."""
        return self._store.size_bytes

    def get_stats(self) -> CacheStats:
        """Compute aggregate cache statistics (current version only)."""
        entries = self.list_entries()
        total_size = sum(entry.size_bytes for entry in entries)
        by_table: dict[str, int] = {}
        for entry in entries:
            by_table[entry.table_id] = by_table.get(entry.table_id, 0) + 1
        return CacheStats(
            total_entries=len(entries),
            total_size_bytes=total_size,
            max_size_bytes=self.max_size_bytes,
            usage_percent=total_size / self.max_size_bytes * 100,
            oldest_entry=min((entry.created_at for entry in entries), default=None),
            newest_entry=max((entry.created_at for entry in entries), default=None),
            entries_by_table=by_table,
        )

    def entries(self) -> Iterator[recondo.Entry]:
        """Every cached entry (current version only), one whose sidecar is corrupt with no attrs."""
        return self._store.entries()

    def list_entries(self) -> list[CacheEntryMetadata]:
        """Return every cached entry's metadata (current version only), but one whose sidecar is
        corrupt."""
        return [
            CacheEntryMetadata(
                table_id=str(entry.attrs["table_id"]),
                file_path=str(entry.attrs["file_path"]),
                row_group_id=int(str(entry.attrs["row_group_id"])),
                columns=None,
                num_rows=int(str(entry.attrs["num_rows"])),
                size_bytes=entry.size_bytes,
                created_at=entry.created_at,
            )
            for entry in self.entries()
            if entry.attrs
        ]


class _Flight:
    """One storage read of a row group, which concurrent misses on its key share."""

    def __init__(self) -> None:
        self.done = threading.Event()
        self.batch: pa.RecordBatch | None = None


class CachedFetcher:
    """A :class:`~strata.fetcher.Fetcher` wrapper that adds transparent caching."""

    def __init__(
        self,
        config: StrataConfig,
        fetcher: Fetcher | None = None,
        cache: Cache | None = None,
        metrics: MetricsCollector | None = None,
    ) -> None:
        """Compose the fetcher and cache, creating defaults for any omitted."""
        self.config = config
        self.metrics = metrics or MetricsCollector()

        if fetcher is None:
            s3_filesystem = None
            if config.s3_region or config.s3_access_key or config.s3_anonymous:
                s3_filesystem = config.get_s3_filesystem()
            self.fetcher = create_fetcher(
                self.metrics,
                s3_filesystem=s3_filesystem,
                max_equality_delete_rows=config.max_equality_delete_rows,
            )
        else:
            self.fetcher = fetcher

        self.cache = cache or DiskCache(config, self.metrics)
        # Row groups being read from storage right now, by cache key, so concurrent scans that miss
        # on one row group read it once.
        self._flights: dict[CacheKey, _Flight] = {}
        self._flights_lock = threading.Lock()

    @staticmethod
    def _project_batch(batch: pa.RecordBatch, columns: list[str] | None) -> pa.RecordBatch:
        """Return ``batch`` projected to ``columns`` (or unchanged if ``None``)."""
        if columns is None:
            return batch
        if batch.schema.names == columns:
            return batch
        if not columns:
            # ``from_arrays`` of nothing has no rows; a row count needs the batch's.
            return batch.select([])
        # Index by NAME: ``get_field_index`` returns -1 for an unknown name, and
        # ``batch.column(-1)`` is the last column, so an unknown column would silently hold another
        # column's values.
        return pa.RecordBatch.from_arrays(
            [batch.column(name) for name in columns],
            names=columns,
        )

    def fetch(self, task: Task) -> pa.RecordBatch:
        """Fetch a row group, serving from cache when possible.

        On a miss, caches the full row group and returns the requested projection. Concurrent
        misses on one key share a single storage read. Sets ``task.cached`` and ``task.bytes_read``.
        """
        cached_batch = self.cache.get(task.cache_key)
        if cached_batch is not None:
            return self._serve_hit(task, cached_batch)

        with self._flights_lock:
            in_flight = self._flights.get(task.cache_key)
            if in_flight is None:
                flight = _Flight()
                self._flights[task.cache_key] = flight

        if in_flight is not None:
            in_flight.done.wait()
            if in_flight.batch is not None:
                return self._serve_hit(task, in_flight.batch)
            # The shared read failed. Try again rather than every scan failing
            # on one transient error, and still one read at a time: one waiter
            # leads the retry and the rest wait on it.
            return self.fetch(task)

        try:
            # A read of this key may have landed between our miss and taking
            # the lead; it is in the cache now.
            cached_batch = self.cache.get(task.cache_key)
            if cached_batch is not None:
                flight.batch = cached_batch
                return self._serve_hit(task, cached_batch)
            return self._fetch_from_storage(task, flight)
        finally:
            with self._flights_lock:
                del self._flights[task.cache_key]
            flight.done.set()

    def _serve_hit(self, task: Task, batch: pa.RecordBatch) -> pa.RecordBatch:
        """Answer *task* from a row group already read, by the cache or a peer."""
        result_batch = self._project_batch(batch, task.columns)
        task.cached = True
        task.bytes_read = result_batch.nbytes
        self.metrics.record_fetch(
            bytes_read=result_batch.nbytes,
            rows_read=result_batch.num_rows,
            elapsed_ms=0.0,
            from_cache=True,
        )
        get_cache_histogram().record_hit(
            bytes_accessed=result_batch.nbytes,
            table_id=task.cache_key.table_id,
        )
        return result_batch

    def _fetch_from_storage(self, task: Task, flight: _Flight) -> pa.RecordBatch:
        """Read *task*'s row group from storage, cache it, and hand it to *flight*."""
        histogram = get_cache_histogram()
        cache_full_row_groups = self.config.cache_granularity == CacheGranularity.ROW_GROUP

        with trace_span(
            "fetch_row_group",
            file_path=task.file_path,
            row_group_id=task.row_group_id,
            cache_hit=False,
        ) as span:
            fetch_task = task
            if cache_full_row_groups and task.columns is not None:
                fetch_task = replace(task, columns=None)
            batch = self.fetcher.fetch(fetch_task)
            task.storage_bytes = fetch_task.storage_bytes
            span.set_attribute("bytes_read", batch.nbytes)
            span.set_attribute("num_rows", batch.num_rows)

        histogram.record_miss(
            bytes_accessed=batch.nbytes,
            table_id=task.cache_key.table_id,
        )

        try:
            self.cache.put(task.cache_key, batch)
        except OSError as exc:
            # The row group was read; a full disk or a clear() under the write costs only the
            # next read of it.
            logger.warning("Could not cache row group %s: %s", task.cache_key.file_path, exc)
        flight.batch = batch

        result_batch = self._project_batch(batch, task.columns)
        task.bytes_read = result_batch.nbytes
        return result_batch

    def execute_plan(self, plan: ReadPlan) -> list[pa.RecordBatch]:
        """Execute a read plan and return one batch per task, in plan order."""
        batches = []
        for task in plan.tasks:
            batch = self.fetch(task)
            batches.append(batch)
        return batches

    def stream_plan(self, plan: ReadPlan):
        """Execute a read plan, yielding one batch per task in plan order."""
        for task in plan.tasks:
            yield self.fetch(task)

    def stream_plan_as_ipc(self, plan: ReadPlan):
        """Execute a read plan, yielding each batch as Arrow IPC stream bytes."""
        for task in plan.tasks:
            batch = self.fetch(task)
            sink = pa.BufferOutputStream()
            writer = ipc.new_stream(sink, batch.schema)
            writer.write_batch(batch)
            writer.close()
            yield sink.getvalue().to_pybytes()

    def fetch_as_stream_bytes(self, task: Task) -> bytes:
        """Fetch a row group as Arrow IPC stream bytes (the hot path).

        A hit whose cached bytes already match the requested projection is returned without
        parsing; otherwise this fetches, projects and serializes. Sets ``task.cached`` and
        ``task.bytes_read`` (the IPC size).
        """
        histogram = get_cache_histogram()
        cache_full_row_groups = self.config.cache_granularity == CacheGranularity.ROW_GROUP

        if isinstance(self.cache, DiskCache) and not (
            cache_full_row_groups and task.columns is not None
        ):
            stream_bytes = self.cache.get_as_stream_bytes(task.cache_key)
            if stream_bytes is not None:
                task.cached = True
                task.bytes_read = len(stream_bytes)
                self.metrics.record_fetch(
                    bytes_read=len(stream_bytes),
                    rows_read=0,  # We don't parse the batch, so row count unknown
                    elapsed_ms=0.0,
                    from_cache=True,
                )
                histogram.record_hit(
                    bytes_accessed=len(stream_bytes),
                    table_id=task.cache_key.table_id,
                )
                return stream_bytes

        batch = self.fetch(task)

        sink = pa.BufferOutputStream()
        writer = ipc.new_stream(sink, batch.schema)
        writer.write_batch(batch)
        writer.close()
        stream_bytes = sink.getvalue().to_pybytes()

        # Report the IPC stream size, overriding the bytes_read that fetch() set.
        task.bytes_read = len(stream_bytes)
        # task.cached was already set by fetch().

        return stream_bytes
