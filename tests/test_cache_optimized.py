"""Tests for the cache's unparsed read path and entry lifecycle."""

import os
from pathlib import Path

import pyarrow as pa
import pyarrow.ipc as ipc
import pytest

from strata.cache.disk import CACHE_VERSION, CachedFetcher, DiskCache
from strata.config import StrataConfig
from strata.types import CacheKey, TableIdentity


@pytest.fixture
def strata_config(tmp_path):
    """A test configuration."""
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    return StrataConfig(cache_dir=cache_dir)


@pytest.fixture
def sample_batch():
    """A sample record batch."""
    return pa.RecordBatch.from_pydict(
        {
            "id": [1, 2, 3, 4, 5],
            "value": [1.0, 2.0, 3.0, 4.0, 5.0],
            "name": ["a", "b", "c", "d", "e"],
        }
    )


@pytest.fixture
def cache_key():
    """A sample cache key."""
    identity = TableIdentity.from_table_id("test_db.events")
    return CacheKey(
        tenant_id="_default",
        table_identity=identity,
        file_size=1024,
        file_path="/data/file.parquet",
        row_group_id=0,
        projection_fingerprint="abc123",
    )


class TestDiskCacheGetAsStreamBytes:
    def test_returns_none_for_missing_key(self, strata_config, cache_key):
        cache = DiskCache(strata_config)

        result = cache.get_as_stream_bytes(cache_key)

        assert result is None

    def test_returns_stream_bytes_for_cached_data(self, strata_config, cache_key, sample_batch):
        cache = DiskCache(strata_config)

        cache.put(cache_key, sample_batch)

        stream_bytes = cache.get_as_stream_bytes(cache_key)

        assert isinstance(stream_bytes, bytes)
        assert len(stream_bytes) > 0

        reader = ipc.open_stream(pa.BufferReader(stream_bytes))
        batches = list(reader)
        assert len(batches) == 1
        assert batches[0].num_rows == sample_batch.num_rows

    def test_stream_bytes_data_matches_original(self, strata_config, cache_key, sample_batch):
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)

        stream_bytes = cache.get_as_stream_bytes(cache_key)

        reader = ipc.open_stream(pa.BufferReader(stream_bytes))
        result_batch = list(reader)[0]

        assert result_batch.column("id").to_pylist() == [1, 2, 3, 4, 5]
        assert result_batch.column("value").to_pylist() == [1.0, 2.0, 3.0, 4.0, 5.0]
        assert result_batch.column("name").to_pylist() == ["a", "b", "c", "d", "e"]

    def test_a_read_error_is_a_miss_that_keeps_the_entry(
        self, strata_config, cache_key, sample_batch, monkeypatch
    ):
        """Out of file handles is the process's problem, not the entry's: deleting a valid
        entry on any OSError made the next read refetch it."""
        import errno

        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)

        def out_of_handles(path):
            raise OSError(errno.EMFILE, "Too many open files")

        with monkeypatch.context() as patched:
            patched.setattr(Path, "read_bytes", out_of_handles)
            assert cache.get_as_stream_bytes(cache_key) is None

        assert cache.get_as_stream_bytes(cache_key) is not None


class TestDiskCacheGetPath:
    def test_returns_none_for_missing_key(self, strata_config, cache_key):
        cache = DiskCache(strata_config)

        result = cache.get_path(cache_key)

        assert result is None

    def test_returns_path_for_cached_data(self, strata_config, cache_key, sample_batch):
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)

        path = cache.get_path(cache_key)

        assert path is not None
        assert path.exists()
        assert path.suffix == ".arrowstream"


class TestDiskCacheStatsAndCleanup:
    def test_stats_use_actual_stream_file_size(self, strata_config, cache_key, sample_batch):
        """Reported cache size matches the stored Arrow stream bytes."""
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)

        path = cache.get_path(cache_key)
        assert path is not None

        stats = cache.get_stats()

        assert stats.total_entries == 1
        assert stats.total_size_bytes == path.stat().st_size
        # The limit counts whole blocks, the metadata file's too.
        assert cache.get_size_bytes() == 8192

    def test_corrupted_data_removes_sidecar_and_disappears_from_stats(
        self, strata_config, cache_key, sample_batch
    ):
        """A corrupted read removes both the data and metadata files."""
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)

        path = cache.get_path(cache_key)
        assert path is not None
        meta_path = path.with_suffix(".meta.json")
        assert meta_path.exists()

        path.write_bytes(b"CORRUPTED DATA - NOT VALID ARROW IPC")

        assert cache.get(cache_key) is None
        assert not path.exists()
        assert not meta_path.exists()
        assert cache.get_stats().total_entries == 0

    def test_a_truncated_entry_is_removed(self, strata_config, cache_key, sample_batch):
        """pyarrow reports a stream cut short as an OSError, though the bytes are in memory."""
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)
        path = cache.get_path(cache_key)
        assert path is not None
        path.write_bytes(path.read_bytes()[: path.stat().st_size // 2])

        assert cache.get(cache_key) is None
        assert not path.exists()

    def test_an_entry_damaged_between_its_ends_is_removed(
        self, strata_config, cache_key, sample_batch
    ):
        """pyarrow raises an OSError for a message it cannot read, which must not fail the scan."""
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)
        path = cache.get_path(cache_key)
        assert path is not None
        data = bytearray(path.read_bytes())
        batch_message = data.index(b"\xff\xff\xff\xff", 4) + 8
        data[batch_message : batch_message + 64] = bytes(64)
        path.write_bytes(data)

        assert cache.get(cache_key) is None
        assert not path.exists()

    def test_a_failed_read_is_a_miss_that_keeps_the_entry(
        self, strata_config, cache_key, sample_batch, monkeypatch
    ):
        """Out of file handles, say: the entry is fine, so the next read serves it."""
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)
        path = cache.get_path(cache_key)
        assert path is not None

        def no_handles(self):
            raise OSError(24, "Too many open files")

        with monkeypatch.context() as patch:
            patch.setattr(Path, "read_bytes", no_handles)
            assert cache.get(cache_key) is None

        assert path.exists()
        assert cache.get(cache_key) == sample_batch

    def test_other_cache_versions_are_removed_on_startup(
        self, strata_config, cache_key, sample_batch, caplog
    ):
        """An old version's directory would never be counted or evicted."""
        cache_dir = strata_config.cache_dir
        current = cache_dir / f"v{CACHE_VERSION}"
        DiskCache(strata_config).put(cache_key, sample_batch)
        old = cache_dir / "v3" / "ab" / "cd"
        old.mkdir(parents=True)
        (old / "abcd.arrowstream").write_bytes(b"0.8.0 row group")
        (cache_dir / "v1").mkdir()
        # Only v<N> directories are the cache's to remove.
        keep = [cache_dir / "vendor", cache_dir / "v3.bak", cache_dir / "notes"]
        for path in keep:
            path.mkdir()
        (cache_dir / "v2").write_text("a file, not a cache directory")
        (cache_dir / "metadata.sqlite").write_bytes(b"")

        with caplog.at_level("INFO", logger="strata.cache.disk"):
            cache = DiskCache(strata_config)

        assert sorted(p.name for p in cache_dir.iterdir()) == sorted(
            [current.name, "metadata.sqlite", "v2", *(p.name for p in keep)]
        )
        assert cache.get(cache_key) is not None
        assert cache.get_size_bytes() > 0
        assert str(cache_dir / "v3") in caplog.text
        assert str(cache_dir / "v1") in caplog.text

    def test_a_version_named_directory_the_cache_did_not_write_is_left(self, strata_config, caplog):
        """``cache_dir`` may hold other things and ``v1`` is an ordinary name, so a tree is removed
        only if it holds just hex-named directories and entry files.
        """
        cache_dir = strata_config.cache_dir
        cache_dir.mkdir(parents=True, exist_ok=True)
        notes = cache_dir / "v1" / "my_notes.txt"
        notes.parent.mkdir()
        notes.write_text("user data")
        plan = cache_dir / "v2" / "ab" / "drafts" / "plan.md"
        plan.parent.mkdir(parents=True)
        plan.write_text("not a cache entry")
        # Cache-shaped, but for one file: the whole tree is left, not pruned.
        entry = cache_dir / "v3" / "0a1b2c3d" / "ab" / "cd" / "abcd.arrowstream"
        entry.parent.mkdir(parents=True)
        entry.write_bytes(b"row group")
        readme = cache_dir / "v3" / "README"
        readme.write_text("mine")

        with caplog.at_level("WARNING", logger="strata.cache.disk"):
            DiskCache(strata_config)

        assert notes.read_text() == "user data"
        assert plan.read_text() == "not a cache entry"
        assert entry.exists() and readme.exists()
        for name in ("v1", "v2", "v3"):
            assert str(cache_dir / name) in caplog.text


class TestCachedFetcherFetchAsStreamBytes:
    def test_returns_stream_bytes_for_cache_hit(self, strata_config, cache_key, sample_batch):
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)

        fetcher = CachedFetcher(strata_config, cache=cache)

        from strata.types import Task

        task = Task(
            file_path="/data/file.parquet",
            row_group_id=0,
            columns=None,
            cache_key=cache_key,
            num_rows=sample_batch.num_rows,
        )

        stream_bytes = fetcher.fetch_as_stream_bytes(task)

        assert isinstance(stream_bytes, bytes)
        assert len(stream_bytes) > 0

        assert task.cached is True
        assert task.bytes_read > 0

        reader = ipc.open_stream(pa.BufferReader(stream_bytes))
        batches = list(reader)
        assert len(batches) == 1
        assert batches[0].num_rows == sample_batch.num_rows


class TestARowGroupWithNoRows:
    def test_it_is_a_hit(self, strata_config, cache_key, sample_batch):
        """Deletes can take every row; an entry read as a miss would be fetched every time."""
        cache = DiskCache(strata_config)
        empty = sample_batch.slice(0, 0)
        cache.put(cache_key, empty)

        assert cache.get(cache_key) == empty


class TestTheCacheDirectoryIsSafeToDelete:
    def test_a_put_after_it_is_gone_is_stored(self, strata_config, cache_key, sample_batch):
        import shutil

        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)
        shutil.rmtree(strata_config.cache_dir)
        assert cache.get(cache_key) is None

        cache.put(cache_key, sample_batch)

        assert cache.get(cache_key) == sample_batch


class TestAFailedCacheWriteIsAMiss:
    """CK-4: a scan that read its row group returns it, though the cache could not keep it."""

    @staticmethod
    def _fetcher(strata_config, batch):
        class Storage:
            def fetch(self, task):
                return batch

        return CachedFetcher(strata_config, fetcher=Storage())

    @staticmethod
    def _task(cache_key, batch):
        from strata.types import Task

        return Task(
            file_path="/data/file.parquet",
            row_group_id=0,
            columns=None,
            cache_key=cache_key,
            num_rows=batch.num_rows,
        )

    def test_a_clear_under_the_write_does_not_fail_the_scan(
        self, strata_config, cache_key, sample_batch, monkeypatch
    ):
        from strata.cache import disk

        fetcher = self._fetcher(strata_config, sample_batch)
        encode = disk.encode_pyarrow

        def cleared_first(data, file):
            # Another request's cache clear lands between the put's mkdir and its write.
            fetcher.cache.clear()
            encode(data, file)

        monkeypatch.setattr(disk, "encode_pyarrow", cleared_first)

        assert fetcher.fetch(self._task(cache_key, sample_batch)).equals(sample_batch)
        assert fetcher.fetch(self._task(cache_key, sample_batch)).equals(sample_batch)

    def test_a_write_that_fails_does_not_fail_the_scan(
        self, strata_config, cache_key, sample_batch, monkeypatch
    ):
        from strata.cache import disk

        fetcher = self._fetcher(strata_config, sample_batch)

        def no_space(data, file):
            raise OSError(28, "No space left on device")

        monkeypatch.setattr(disk, "encode_pyarrow", no_space)

        assert fetcher.fetch(self._task(cache_key, sample_batch)).equals(sample_batch)
        assert not fetcher.cache.contains(cache_key)


class TestDamagedEntriesSelfHeal:
    """A damaged entry on the zero-parse path must not poison its key forever.

    ``get_as_stream_bytes`` skips Arrow parsing, and keys are never invalidated, so a damaged entry
    would be served on every request. The stream's head and end-of-stream markers make the check
    free.
    """

    @pytest.mark.parametrize(
        "label,damage",
        [
            ("truncated", lambda raw: raw[: len(raw) // 2]),
            ("zeroed", lambda raw: b"\x00" * len(raw)),
            ("tail_lost", lambda raw: raw[:64] + b"\x00" * (len(raw) - 64)),
            ("emptied", lambda raw: b""),
        ],
    )
    def test_damaged_entry_is_a_miss_and_is_dropped(
        self, strata_config, sample_batch, cache_key, label, damage
    ):
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)
        path = cache.get_path(cache_key)
        assert path is not None
        path.write_bytes(damage(path.read_bytes()))

        assert cache.get_as_stream_bytes(cache_key) is None, label
        # Dropped, so the next fetch repopulates it instead of re-serving damage.
        assert not path.exists(), label
        assert not path.with_suffix(".meta.json").exists(), label

    def test_an_intact_entry_round_trips(self, strata_config, sample_batch, cache_key):
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)

        raw = cache.get_as_stream_bytes(cache_key)
        assert raw is not None
        assert ipc.open_stream(pa.py_buffer(raw)).read_all().num_rows == sample_batch.num_rows


class TestClearPreservesTheMetadataDatabase:
    """``clear`` preserves ``metadata.sqlite`` and its ``-wal`` and ``-shm`` sidecars.

    Under WAL mode the sidecars are part of the database; removing them under an open connection can
    lose committed metadata or raise SQLITE_IOERR. The live connection here keeps SQLite from
    removing them itself, as on a running server.
    """

    def _live_store(self, cache_dir):
        import sqlite3

        from strata.cache.metadata_store import MetadataStore

        db = cache_dir / "metadata.sqlite"
        store = MetadataStore(db)
        store.put_manifest(
            "cat", "db.t", 1, [{"file_path": "a.parquet", "actual_path": "/w/a.parquet"}]
        )

        held = sqlite3.connect(str(db))
        held.execute("PRAGMA journal_mode=WAL")
        held.execute("SELECT count(*) FROM manifest_cache").fetchone()
        return store, held

    def test_the_wal_sidecars_survive_a_clear(self, strata_config):
        cache_dir = strata_config.cache_dir
        store, held = self._live_store(cache_dir)
        try:
            assert {"metadata.sqlite-wal", "metadata.sqlite-shm"} <= {
                p.name for p in cache_dir.iterdir()
            }

            DiskCache(strata_config).clear()

            names = {p.name for p in cache_dir.iterdir()}
            assert "metadata.sqlite" in names
            assert "metadata.sqlite-wal" in names
            assert "metadata.sqlite-shm" in names
        finally:
            held.close()

    def test_the_metadata_is_still_readable_after_a_clear(self, strata_config):
        cache_dir = strata_config.cache_dir
        store, held = self._live_store(cache_dir)
        try:
            DiskCache(strata_config).clear()
            assert store.get_manifest("cat", "db.t", 1) is not None
        finally:
            held.close()

    def test_clear_still_removes_cached_row_groups(self, strata_config, sample_batch, cache_key):
        """``clear`` still removes cached row groups."""
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)
        assert cache.get_as_stream_bytes(cache_key) is not None

        cache.clear()
        assert cache.get_as_stream_bytes(cache_key) is None

        cache.put(cache_key, sample_batch)
        assert cache.get_as_stream_bytes(cache_key) is not None


class TestAnIncompleteClear:
    def test_it_raises(self, strata_config, cache_key, sample_batch, monkeypatch):
        """``POST /v1/cache/clear`` must not answer "cleared" with a row group still served."""
        cache = DiskCache(strata_config)
        cache.put(cache_key, sample_batch)
        entry = cache.get_path(cache_key)
        unlink = Path.unlink

        def refuse(self, missing_ok=False):
            if self == entry:
                raise PermissionError(13, "Permission denied")
            unlink(self, missing_ok)

        monkeypatch.setattr(Path, "unlink", refuse)
        with pytest.raises(OSError, match="1 cached row groups"):
            cache.clear()


class TestEviction:
    """The limit holds, oldest entries first, and what goes is reported.

    When to walk the directory, races with other processes and what a crash leaves are recondo's,
    and tested there.
    """

    # An entry this small takes a 4 KiB block, and its metadata file another.
    ENTRY = 8192

    @staticmethod
    def _key(i: int) -> CacheKey:
        return CacheKey(
            tenant_id="_default",
            table_identity=TableIdentity.from_table_id("test_db.events"),
            file_size=1024,
            file_path="/data/file.parquet",
            row_group_id=i,
            projection_fingerprint="abc123",
        )

    def _put(self, cache: DiskCache, i: int, batch) -> None:
        """Put entry ``i``, dated ``i`` so eviction goes in put order."""
        cache.put(self._key(i), batch)
        path = cache.get_path(self._key(i))
        assert path is not None
        os.utime(path, (i, i))

    def _limited(self, tmp_path, entries: float) -> DiskCache:
        limit = int(self.ENTRY * entries)
        return DiskCache(StrataConfig(cache_dir=tmp_path / "cache", max_cache_size_bytes=limit))

    def test_over_the_limit_the_oldest_go(self, tmp_path, sample_batch):
        cache = self._limited(tmp_path, 3.5)

        for i in range(4):
            self._put(cache, i, sample_batch)

        # Four entries pass 3.5; eviction goes down to 80% of the limit, 2.8 entries.
        assert [cache.contains(self._key(i)) for i in range(4)] == [False, False, True, True]
        assert cache.get_size_bytes() == 2 * self.ENTRY

    @pytest.mark.parametrize("read", ["get", "get_as_stream_bytes"])
    def test_a_row_group_that_is_read_outlives_newer_ones(self, tmp_path, sample_batch, read):
        cache = self._limited(tmp_path, 3.5)
        for i in range(3):
            self._put(cache, i, sample_batch)

        assert getattr(cache, read)(self._key(0)) is not None
        cache.put(self._key(3), sample_batch)

        assert [cache.contains(self._key(i)) for i in range(4)] == [True, False, False, True]

    def test_the_limit_holds_in_a_burst(self, tmp_path, sample_batch):
        """No entry is spared for being new: a cold scan would fill the disk."""
        cache = self._limited(tmp_path, 3.5)

        for i in range(20):
            cache.put(self._key(i), sample_batch)
            assert cache.get_stats().total_entries <= 3

    def test_a_cache_already_over_the_limit_is_counted_on_start(self, tmp_path, sample_batch):
        first = self._limited(tmp_path, 100)
        for i in range(4):
            self._put(first, i, sample_batch)

        second = self._limited(tmp_path, 3.5)
        self._put(second, 4, sample_batch)

        assert not second.contains(self._key(0))
        assert second.get_size_bytes() <= second.max_size_bytes

    def test_an_eviction_is_in_the_metrics(self, tmp_path, sample_batch):
        from strata.cache.metrics import get_eviction_tracker

        cache = self._limited(tmp_path, 3.5)
        before = get_eviction_tracker().get_stats().total_evictions

        for i in range(4):
            self._put(cache, i, sample_batch)

        assert cache.metrics.cache_evictions_count == 2
        assert cache.metrics.cache_evicted_bytes == 2 * self.ENTRY
        assert get_eviction_tracker().get_stats().total_evictions == before + 1

    def test_a_limit_no_entry_fits_in_caches_nothing(self, tmp_path, sample_batch):
        """The setting takes any positive number, and a tiny one turns the cache off."""
        cache = self._limited(tmp_path, 0.1)
        batch = pa.RecordBatch.from_pydict({"id": list(range(10_000))})

        cache.put(self._key(0), batch)

        assert not cache.contains(self._key(0))


class TestWriteMetrics:
    def test_each_byte_written_is_counted_once(self, strata_config, sample_batch):
        """Puts beside each other share the count, which a put twice must not raise."""
        from concurrent.futures import ThreadPoolExecutor

        cache = DiskCache(strata_config)
        keys = [TestEviction._key(i) for i in range(40)]

        with ThreadPoolExecutor(8) as pool:
            list(pool.map(lambda key: cache.put(key, sample_batch), keys * 2))

        # Two threads may both write an entry they both missed.
        assert cache.metrics.total_bytes_written_to_cache == cache._store.stats().bytes_written
        assert cache.metrics.total_bytes_written_to_cache >= cache.get_stats().total_size_bytes


class TestStaleTempFilesAreSwept:
    """A crash between writing a put's temp file and renaming it leaves the temp file behind."""

    @staticmethod
    def _temp_file(strata_config, cache_key, batch, mtime: float) -> Path:
        cache = DiskCache(strata_config)
        cache.put(cache_key, batch)
        entry = cache.get_path(cache_key)
        assert entry is not None
        path = entry.with_name("abcd.1234abcd.tmp")
        path.write_bytes(b"partial")
        os.utime(path, (mtime, mtime))
        return path

    def test_an_old_temp_file_is_removed_on_start(self, strata_config, cache_key, sample_batch):
        stale = self._temp_file(strata_config, cache_key, sample_batch, 0)

        DiskCache(strata_config)

        assert not stale.exists()

    def test_a_fresh_temp_file_is_kept(self, strata_config, cache_key, sample_batch):
        """Another process sharing the cache may be about to rename it into place."""
        import time

        fresh = self._temp_file(strata_config, cache_key, sample_batch, time.time())

        DiskCache(strata_config)

        assert fresh.exists()
