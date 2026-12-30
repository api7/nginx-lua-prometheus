# Changelog

This file only calls out major changes. Please see [the list of Git commits](
https://github.com/api7/nginx-lua-prometheus/commits/main) for the full list
of changes.

## 2.0.1

- Retry the series index lock when a delayed coroutine resumes after the
  deadline. If the lock is still busy, return a timeout without sleeping again.
- Wait up to 2 seconds for the series index lock in timers and up to 500 ms in
  the init phases, up from 50 ms. This keeps the first samples when processes
  start together on a slow host. Replay of deferred series still waits up to
  50 ms because it can delay a scrape. Request phases keep their short limits.

## 2.0.0

- Replace flat string-keyed shared-dict storage and worker-mirrored `KeyIndex`
  with an ID-addressed structured `SeriesStore` and single-bucket discrete
  histograms (#34).
- Upgrade & behavior notes:
  - The series index now requires atomic `ngx.shared.DICT:compare_expire`
    (OpenResty 1.31.9.1 or an equivalent build). An expired lock owner can no
    longer release a successor's lock.
  - Start v2 with a fresh shared dictionary. Initialization rejects detected
    v1 or unnamespaced development indexes without flushing application data.
    Each directory has a random identifier from `resty.random`. Timer sync
    can restore an evicted metric descriptor from a verified recovery copy.
  - Coalesce pending observations, retry lock timeouts in batches and honor
    cross-worker deletes and resets. Configure the per-client queue with
    `deferred_max_entries` and `deferred_max_bytes`. Inspect pending work
    and per-metric lookup counters with `stats()`.
  - Reuse short label length prefixes and streamline gauge writes. Gauge
    set and increment return `true` on success and `nil, err` on failure.
    Use `lookup_max_size_per_metric` for specific high-cardinality metrics.
  - Histogram exposition now emits complete `0`-count leading `le` buckets per
    the Prometheus text format specification, keeping buckets monotonically
    non-decreasing under prefix sums. For high-latency or sparse histograms,
    this may increase scrape exposition payload size and downstream TSDB active
    series count compared to 1.x. Each histogram supports `0` to `254` finite
    bucket boundaries (`{}` emits `+Inf`, `_count`, and `_sum`; `> 254` finite
    boundaries are rejected).
  - When enabling per-metric TTL expiration (`exptime`), omit or set `0` to
    disable expiration, and use `exptime >= 3600` seconds in production (hourly
    scale, well above `sync_interval`) so leases do not expire before worker
    counter synchronization.
  - Default `lookup_max_size` increased from `1000` to `4096` per generation in
    a two-generation (`hot`/`cold`) worker cache (up to `8192` series/metric).
  - `key_index:list()` returns logical series names instead of internal bucket
    suffixes or raw `shdict` value keys (shared dictionary entries now use a
    compact binary key layout).
  - Added `watermark_free_ratio` (default `0.05` / 5% admission threshold, with
    a default floor of `min(64 KiB, 10% of capacity)` and a ceiling of `8 MiB`,
    while allowing recycled positions in `F<top>` to be reused via non-evicting
    `safe_set`; set `0` to disable), `on_full` (`"drop_new"` by default, or
    `"overflow"`), `max_series_per_metric`, and `on_full_callback` options to
    avoid evicting active series during normal cardinality spikes (full
    dictionary exhaustion or `watermark_free_ratio = 0` can still trigger
    lock/control-key LRU eviction, logged at `ERR` level).
  - `metric_data()` and `collect()` emit locally registered metric families in
    registration order (followed by peer-only metric families in first-seen
    scan-position order, and series in dense scan-position order) without global
    lexicographical sorting across metric families.

## 1.3.0

- Accept an optional exact label filter in `metric_data()` and `collect()`.
  Samples without the selected label remain visible.

## 1.2.0

- Accept an optional `error_metric_labels` map in `metric_data()` and
  `collect()` to label the built-in error metric on output. Errors are still
  counted under the bare name; an invalid map is logged, counted as an error,
  and the bare metric is output (#30).

## 1.1.1

- Update a metric's pending increment in place instead of allocating a new
  entry on every `incr()` before `sync()`, which removes the per-call
  allocation for counters and histogram observations (#28).

## 1.1.0

- Reuse expired index slots while their dictionary nodes still exist, avoid
  expiry-driven broadcasts, renew known slots without synchronizing the full
  index, and detect a re-created `key_count` (#25).
- Stagger worker cleanup timers, skip slots whose deadlines have not passed,
  yield between groups of TTL checks, and log a cleanup timer that fails to
  start (#23).
- Reclaim expired entries once per `remove_expired_keys_interval` for the
  whole dictionary instead of once per worker, and not at all while no metric
  has an `exptime` (#23).
- Add the `auto_flush_expired` option to leave reclamation to the caller, and
  turn the cleanup off with a `remove_expired_keys_interval` of 0 or less
  (#23).

## 1.0.0

Starting with this release, this fork (`nginx-lua-prometheus-api7`) uses
semantic versioning. Earlier releases used the upstream date-based scheme
(`0.YYYYMMDD`); as upstream is dormant and this fork is now maintained
independently, versions no longer track upstream snapshots. Date-based tags
before `1.0.0` are kept as-is.

- Reclaim expired shared-dict entries in `remove_expired_keys()` so per-worker
  metric key dictionaries no longer step down until the dict fills up (#18).

## 0.20230607

Improved checking of label values.

## 0.20221218

- Added escaping of newline characters in label values (#145).
- Improved detection of LRU evictions (#147, #148).
- Per-worker metric name lookup tables now have a bounded size aimed at preventing
  memory leaking in environments with high metric churn (#151).

## 0.20220527

Performance optimization aimed at decreasing impact that metric collection has
on other requests (#139).

## 0.20220127

Performance optimization of metric collection (#131).

## 0.20210206

Bucket label values no longer have leading and trailing zeroes (#119).

## 0.20201218

Histogram metrics can now be reset (#112).

## 0.20201118

Allow utf8 label values (#110).

## 0.20200523

- Scalability improvements that allow tracking a larger number of metrics
  without impacting nginx performance (#82).
- Simplified library initialization, moving all of it to `init_worker_by_lua_block`.
- Error metric name is now configurable (#91).

## 0.20200420

This is a significant release that includes counter performance improvements.

**BREAKING CHANGE**: this release requires additional per-worker initialization
in the `init_worker_by_lua_block` section of nginx configuration.

- Added support for incrementing and decrementing gauges (#52).
- Added del and reset for gauge and counter metrics (#56).
- Added per-worker lua counters that allow incrementing counter metrics
  without locking the dictionary (#75).

## 0.20181120

Added stream module support (#42).

## 0.20171117

Improved performance of metric collection (#25).

## 0.1-20170610

Initial version of the library.
