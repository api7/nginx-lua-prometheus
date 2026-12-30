[![Coverage Status](https://coveralls.io/repos/github/api7/nginx-lua-prometheus/badge.svg?branch=main)](https://coveralls.io/github/api7/nginx-lua-prometheus?branch=main)

# Prometheus metric library for Nginx

This is a Lua library that can be used with Nginx to keep track of metrics and
expose them on a separate web page to be pulled by
[Prometheus](https://prometheus.io).

## Installation

Version 2.x requires [OpenResty 1.31.9.1](https://openresty.org/en/changelog-1031009.html)
or later, or an Nginx build whose Lua module and `lua-resty-core` provide
atomic `ngx.shared.DICT:compare_expire`. The series index uses this operation
to release only the acquiring worker's lock. Initialization fails if the
runtime lacks this capability. The library also uses `resty.random` from
`lua-resty-string` (bundled with OpenResty) to identify each shared directory
and its pending-write history.

The library file - `prometheus.lua` - needs to be available in `LUA_PATH`. If
this is the only Lua library you use, you can just point `lua_package_path` to
the directory with this git repo checked out (see example below).

OpenResty users will find this library in [opm](https://opm.openresty.org/package/api7/nginx-lua-prometheus-api7/). It
is also available via
[luarocks](https://luarocks.org/modules/membphis/nginx-lua-prometheus-api7).

## Quick start guide

To track request latency broken down by server name and request count
broken down by server name and status, add the following to the `http` section
of `nginx.conf`:

```nginx
lua_shared_dict prometheus_metrics 10M;
lua_package_path "/path/to/nginx-lua-prometheus/?.lua;;";

init_worker_by_lua_block {
  prometheus = require("prometheus").init("prometheus_metrics")

  metric_requests = prometheus:counter(
    "nginx_http_requests_total", "Number of HTTP requests", {"host", "status"})
  metric_latency = prometheus:histogram(
    "nginx_http_request_duration_seconds", "HTTP request latency", {"host"})
  metric_connections = prometheus:gauge(
    "nginx_http_connections", "Number of HTTP connections", {"state"})
}

log_by_lua_block {
  metric_requests:inc(1, {ngx.var.server_name, ngx.var.status})
  metric_latency:observe(tonumber(ngx.var.request_time), {ngx.var.server_name})
}
```

This:
* configures a shared dictionary for your metrics called `prometheus_metrics`
  with a 10MB size limit;
* registers a counter called `nginx_http_requests_total` with two labels:
  `host` and `status`;
* registers a histogram called `nginx_http_request_duration_seconds` with one
  label `host`;
* registers a gauge called `nginx_http_connections` with one label `state`;
* on each HTTP request measures its latency, recording it in the histogram and
  increments the counter, setting current server name as the `host` label and
  HTTP status code as the `status` label.

Last step is to configure a separate server that will expose the metrics.
Please make sure to only make it reachable from your Prometheus server:

```nginx
server {
  listen 9145;
  allow 192.168.0.0/16;
  deny all;
  location /metrics {
    content_by_lua_block {
      metric_connections:set(ngx.var.connections_reading, {"reading"})
      metric_connections:set(ngx.var.connections_waiting, {"waiting"})
      metric_connections:set(ngx.var.connections_writing, {"writing"})
      prometheus:collect()
    }
  }
}
```

Metrics will be available at `http://your.nginx:9145/metrics`. Note that the
gauge metric in this example contains values obtained from nginx global state,
so they get set immediately before metrics are returned to the client.

## API reference

### init()

**syntax:** require("prometheus").init(*dict_name*, [*options*]])

Initializes the module. This should be called once from the
[init_worker_by_lua_block](https://github.com/openresty/lua-nginx-module#init_worker_by_lua_block)
section of nginx configuration.

* `dict_name` is the name of the nginx shared dictionary which will be used to
  store all metrics. Defaults to `prometheus_metrics` if not specified.
* `options` is a table of configuration options that can be provided. Accepted
  options are:
  * `prefix` (string): metric name prefix. This string will be prepended to
    metric names on output.
  * `error_metric_name` (string): Can be used to change the default name of
    error metric (see [Built-in metrics](#built-in-metrics) for details).
  * `sync_interval` (number): sets per-worker counter sync interval in seconds.
    This sets the boundary on eventual consistency of counter metrics. Defaults
    to 1.
  * `lookup_max_size` (number): maximum size of each generation in the
    two-generation per-metric worker lookup cache (`hot` and `cold`). Defaults
    to 4096 (up to 8192 cached series across both generations per metric per
    worker). Each worker checks the shared deletion version at most once every
    100 ms (and on each counter sync) to invalidate stale entries while keeping
    warm cache hits free of shared-dictionary reads. A hit in the `cold`
    generation promotes the entry to `hot` in the worker's local cache. Set
    this to 0 to disable the lookup cache.
  * `lookup_max_size_per_metric` (table): override the generation size for
    selected unprefixed metric names. For example, `{http_latency = 15000}`
    can fit three latency types for 5000 routes in one generation. Larger
    caches consume more Lua memory on every worker.
  * `deferred_max_entries` and `deferred_max_bytes` (non-negative integers)
    bound pending counter and histogram registrations per client on each
    worker. Defaults are 32768 entries and 32 MiB. Zero disables queuing.
    The byte budget charges both encoded keys, 128 bytes of overhead and
    16 bytes for each possible slot. Actual Lua heap usage varies. These
    limits are independent of the lookup cache and active series cap.
  * `watermark_free_ratio` (number): fraction of `lua_shared_dict` capacity
    reserved as an admission threshold before rejecting brand-new series
    registrations (`0` disables the watermark check). Defaults to `0.05` (5%,
    with a default floor of `min(64 KiB, 10% of capacity)` and ceiling of
    8 MiB; explicit positive ratios use `capacity * ratio` directly). While
    reusable scan positions exist in the shared free-stack (`F<top>`), new
    series are allowed to reuse those recycled positions via non-evicting
    `safe_set` (falling back to `on_full` if the target slab class has no free
    slots) so slab pages already partitioned before deletion or TTL reclamation
    remain usable. This admission threshold avoids evicting
    existing active series or cold histogram tail buckets during normal
    cardinality spikes; it is not an absolute guarantee against eviction — if
    the dictionary is completely exhausted (for example, `watermark_free_ratio = 0`
    or reserved headroom is consumed by lazy bucket / `__overflow__` writes),
    eviction-capable operations such as lock `dict:add` or `dict:incr` can still
    trigger LRU evictions, which are logged as `ERR` and reported after they occur.
    If a family loses its shared descriptor, a worker with a byte-identical
    registration and surviving recovery copy can restore it under the index
    lock during timer sync (checked at most once every five seconds). This
    preserves existing samples. Uncached writes can fail until recovery.
    If the recovery copy is missing too, free space or enlarge the dictionary
    and register again from the current configuration after old workers stop.
    An explicit registration without a live descriptor can discard old samples.
    If registration is deferred, its retry preserves any different descriptor
    another worker has published in the meantime.
    If a worker runs out of space allocating a histogram bucket during sync,
    it drops that series' buffered observations for the current batch and logs
    the error. Its sum and bucket counts keep their previous values. Other
    series in the same batch can still flush.
  * `on_full` (string): policy when a new series cannot be registered due to
    dictionary watermark or `max_series_per_metric`. `"drop_new"` (default)
    drops only the new series and increments the error metric; `"overflow"`
    aggregates excess series into a pre-allocated `__overflow__` label tuple.
  * `max_series_per_metric` (number): optional per-metric active series cap
    (when `on_full = "overflow"`, this total includes the reserved
    `__overflow__` series, so set `>= 2` to retain normal series alongside
    `__overflow__`). If you switch a full family from `drop_new` to `overflow`,
    it keeps its existing series and reserves the next available slot for overflow.
  * `on_full_callback` (function): optional callback invoked with the error
    message when a shared-dictionary capacity limit is reached.
  * `remove_expired_keys_interval` (number): cleanup interval in seconds.
    Defaults to 3600, which is also the maximum: larger values are capped to
    it. Cleanup scans dense scan positions (`P<pos>`), yields between batches
    of checks, and reclaims series metadata (`D`, `S`, `P`) and value slots
    (`V<sid><slot>`) whose per-series lease (`L<sid>`) has expired, pushing
    freed scan positions onto the shared free-stack (`F<top>`). A value of 0
    or less turns the cleanup timer off. Worker cleanup timers are staggered
    across workers. Without any metric using `exptime`, cleanup returns
    immediately without scanning. When `auto_flush_expired` is enabled, a
    shared marker throttles `flush_expired()` calls to at most once per
    interval across all workers sharing the dictionary (surviving reloads).
    When configuring per-metric `exptime`, omit it or pass `0` to disable
    expiration; when enabling expiration in production, set `exptime >= 3600`
    seconds (hourly scale, and well above `sync_interval`) so leases cannot
    expire before buffered worker increments are flushed.
  * `auto_flush_expired` (boolean): whether the cleanup also invokes
    `flush_expired()` on the shared dictionary to free expired lease entries
    from the slab allocator. Defaults to `true`. When `false`, expired series
    metadata and value slots are still reclaimed by `remove_expired_keys()`,
    while expired `shdict` TTL entries remain until the caller calls
    `ngx.shared[dict_name]:flush_expired()`.

Returns a `prometheus` object that should be used to register metrics.

Example:
```nginx
init_worker_by_lua_block {
  prometheus = require("prometheus").init("prometheus_metrics", {sync_interval=3})
}
```

### Pending writes and stats()

In non-yielding request phases, counters and histograms coalesce updates
when a new series cannot acquire the index lock. A sync reuses published
permanent series and registers the remainder in batches of up to 32. A lock
timeout stops that pass and leaves unapplied entries for the next sync.
Pending writes are local to the worker and disappear if it exits.

A shared ring tracks the last 256 invalidations after queuing begins. A
matching delete, reset, incompatible declaration or elapsed TTL cancels old
updates. A missing link or overrun discards unverified updates, including
potentially unrelated ones. Queue overflow also drops updates. Both failures
increment the error metric. Delay-sensitive deployments should monitor
`prometheus:stats()` and ensure their sync interval is short enough.

* `pending` reports worker-local `entries`, estimated `bytes`, failed batch
  `retries`, `dropped` entries or rejected submissions, `dropped_observations`
  and `history_lost`. Intentional cancellations do not count as drops.
* `lookup[name]` reports local cache `hits`, `misses` and generation
  `rotations`. Hits count keys found before checking any lease.
* Directory counters such as `active_series` and `free_bytes` are shared.

### prometheus:counter()

**syntax:** prometheus:counter(*name*, [*description*], [*label_names*], [*exptime*])

Registers a counter. Should be called once for each counter from the
[init_worker_by_lua_block](
https://github.com/openresty/lua-nginx-module#init_worker_by_lua_block)
section.

* `name` is the name of the metric.
* `description` is the text description that will be presented to Prometheus
  along with the metric. Optional (pass `nil` if you still need to define
  label names).
* `label_names` is an array of label names for the metric. Optional.
* `exptime` is the optional series TTL in seconds. Omit or set to `0` to
  disable expiration. **Production guidance:** when enabling expiration in
  production, set `exptime` to at least **`3600` seconds** (hourly scale, and
  well above `sync_interval`) to avoid misconfigurations such as `1`s/`5`s where
  a series lease can expire before the worker counter flushes.

[Naming section](https://prometheus.io/docs/practices/naming/) of Prometheus
documentation provides good guidelines on choosing metric and label names.

Returns a `counter` object that can later be incremented.

Example:
```nginx
init_worker_by_lua_block {
  prometheus = require("prometheus").init("prometheus_metrics")

  metric_bytes = prometheus:counter(
    "nginx_http_request_size_bytes", "Total size of incoming requests")
  metric_requests = prometheus:counter(
    "nginx_http_requests_total", "Number of HTTP requests", {"host", "status"})
}
```

### prometheus:gauge()

**syntax:** prometheus:gauge(*name*, [*description*], [*label_names*], [*exptime*])

Registers a gauge. Should be called once for each gauge from the
[init_worker_by_lua_block](
https://github.com/openresty/lua-nginx-module#init_worker_by_lua_block)
section.

* `name` is the name of the metric.
* `description` is the text description that will be presented to Prometheus
  along with the metric. Optional (pass `nil` if you still need to define
  label names).
* `label_names` is an array of label names for the metric. Optional.
* `exptime` is the optional series TTL in seconds. Omit or set to `0` to
  disable expiration. **Production guidance:** when enabling expiration in
  production, set `exptime` to at least **`3600` seconds** (hourly scale).

Returns a `gauge` object that can later be set.

Example:
```nginx
init_worker_by_lua_block {
  prometheus = require("prometheus").init("prometheus_metrics")

  metric_connections = prometheus:gauge(
    "nginx_http_connections", "Number of HTTP connections", {"state"})
}
```

### prometheus:histogram()

**syntax:** prometheus:histogram(*name*, [*description*], [*label_names*],
  [*buckets*], [*exptime*])

Registers a histogram. Should be called once for each histogram from the
[init_worker_by_lua_block](
https://github.com/openresty/lua-nginx-module#init_worker_by_lua_block)
section.

* `name` is the name of the metric.
* `description` is the text description. Optional.
* `label_names` is an array of label names for the metric. Optional.
* `buckets` is an array of numbers defining strictly increasing finite bucket
  boundaries, up to a maximum of **`254` finite bucket boundaries** per
  histogram (`{}` is also accepted for a `+Inf`-only histogram emitting
  `_bucket{le="+Inf"}`, `_count`, and `_sum`). Optional, defaults to 19 finite
  latency boundaries (20 buckets including `+Inf`) covering 5ms to 10s (in
  seconds).
* `exptime` is the optional series TTL in seconds. Omit or set to `0` to
  disable expiration. **Production guidance:** when enabling expiration in
  production, set `exptime` to at least **`3600` seconds** (hourly scale, and
  well above `sync_interval`) to avoid misconfigurations such as `1`s/`5`s where
  a series lease can expire before buffered observations are flushed.

Returns a `histogram` object that can later be used to record samples. During
exposition (`collect()` / `metric_data()`), observed histogram series emit all
configured `le` buckets (including leading `0`-count buckets) in cumulative
prefix-sum form per the Prometheus text exposition format; for high-latency or
sparse histograms with many buckets, this may increase scrape payload size and
downstream TSDB series count compared to 1.x.

Example:
```nginx
init_worker_by_lua_block {
  prometheus = require("prometheus").init("prometheus_metrics")

  metric_latency = prometheus:histogram(
    "nginx_http_request_duration_seconds", "HTTP request latency", {"host"})
  metric_response_sizes = prometheus:histogram(
    "nginx_http_response_size_bytes", "Size of HTTP responses", nil,
    {10,100,1000,10000,100000,1000000})
}
```

### prometheus:collect()

**syntax:** prometheus:collect(*options*)

Presents all metrics in a text format compatible with Prometheus. This should be
called in
[content_by_lua_block](https://github.com/openresty/lua-nginx-module#content_by_lua_block)
to expose the metrics on a separate HTTP page. Accepts the same optional
argument as [metric_data()](#prometheusmetric_data).

Example:
```nginx
location /metrics {
  content_by_lua_block { prometheus:collect() }
  allow 192.168.0.0/16;
  deny all;
}
```

### prometheus:metric_data()

**syntax:** prometheus:metric_data(*options*)

Returns metric data as an array of strings. The optional `options.error_metric_labels`
table maps label names to string, number, or boolean values for the built-in error
metric on this call. An omitted or empty map emits the bare error metric. An
invalid label map is logged and counted as an error, and the bare error metric is
emitted.

The optional `options.label_filter = {name = "instance_id", value = "local-id"}`
keeps samples that have the given label value or do not have that label. The
value can be a string, number, or boolean. This filters the output for this
call, including labels supplied by `error_metric_labels`, without changing
stored samples. An invalid filter is logged and counted as an error, and the
output is left unfiltered.

Locally registered metric families are emitted in registration order; metric
families registered only by peer instances sharing the same `lua_shared_dict`
are emitted afterward in first-seen scan-position order.

### counter:inc()

**syntax:** counter:inc(*value*, *label_values*)

Increments a previously registered counter. This is usually called from
[log_by_lua_block](https://github.com/openresty/lua-nginx-module#log_by_lua_block)
globally or per server/location.

* `value` is a value that should be added to the counter. Defaults to 1.
* `label_values` is an array of label values.

The number of label values should match the number of label names defined when
the counter was registered using `prometheus:counter()`. No label values should
be provided for counters with no labels. Non-printable characters will be
stripped from label values.

Example:
```nginx
log_by_lua_block {
  metric_bytes:inc(tonumber(ngx.var.request_length))
  metric_requests:inc(1, {ngx.var.server_name, ngx.var.status})
}
```

### counter:del()

**syntax:** counter:del(*label_values*)

Delete a previously registered counter. This is usually called when you don't
need to observe such counter (or a metric with specific label values in this
counter) any more. If this counter has labels, you have to pass `label_values`
to delete the specific metric of this counter. If you want to delete all the
metrics of a counter with labels, you should call `Counter:reset()`.

* `label_values` is an array of label values.

The number of label values should match the number of label names defined when
the counter was registered using `prometheus:counter()`. No label values should
be provided for counters with no labels. Non-printable characters will be
stripped from label values.

This function will wait for `sync_interval` before deleting the metric to
allow all workers to sync their counters.

### counter:reset()

**syntax:** counter:reset()

Delete all metrics for a previously registered counter. If this counter have no
labels, it is just the same as `Counter:del()` function. If this counter have labels,
it will delete all the metrics with different label values.

This function will wait for `sync_interval` before deleting the metrics to
allow all workers to sync their counters.

### gauge:set()

**syntax:** gauge:set(*value*, *label_values*)

Sets the current value of a previously registered gauge. This could be called
from [log_by_lua_block](https://github.com/openresty/lua-nginx-module#log_by_lua_block)
globally or per server/location to modify a gauge on each request, or from
[content_by_lua_block](https://github.com/openresty/lua-nginx-module#content_by_lua_block)
just before `prometheus::collect()` to return a real-time value.

* `value` is a value that the gauge should be set to. Required.
* `label_values` is an array of label values.

### gauge:inc()

**syntax:** gauge:inc(*value*, *label_values*)

Increments or decrements a previously registered gauge. This is usually called
when you want to observe the real-time value of a metric that can both be
increased and decreased.

Both `gauge:inc()` and `gauge:set()` return `true` on success or `nil, err`
on failure. Gauge writes remain synchronous. For paired updates, record
success and retain the same labels before scheduling a matching decrement.
Negative values are valid.

* `value` is a value that should be added to the gauge. It could be a negative
value when you need to decrease the value of the gauge. Defaults to 1.
* `label_values` is an array of label values.

The number of label values should match the number of label names defined when
the gauge was registered using `prometheus:gauge()`. No label values should
be provided for gauges with no labels. Non-printable characters will be
stripped from label values.

### gauge:del()

**syntax:** gauge:del(*label_values*)

Delete a previously registered gauge. This is usually called when you don't
need to observe such gauge (or a metric with specific label values in this
gauge) any more. If this gauge has labels, you have to pass `label_values`
to delete the specific metric of this gauge. If you want to delete all the
metrics of a gauge with labels, you should call `Gauge:reset()`.

* `label_values` is an array of label values.

The number of label values should match the number of label names defined when
the gauge was registered using `prometheus:gauge()`. No label values should
be provided for gauges with no labels. Non-printable characters will be
stripped from label values.

### gauge:reset()

**syntax:** gauge:reset()

Delete all metrics for a previously registered gauge. If this gauge have no
labels, it is just the same as `Gauge:del()` function. If this gauge have labels,
it will delete all the metrics with different label values.

### histogram:observe()

**syntax:** histogram:observe(*value*, *label_values*)

Records a value in a previously registered histogram. Usually called from
[log_by_lua_block](https://github.com/openresty/lua-nginx-module#log_by_lua_block)
globally or per server/location.

* `value` is a value that should be recorded. Required.
* `label_values` is an array of label values.

Example:
```nginx
log_by_lua_block {
  metric_latency:observe(tonumber(ngx.var.request_time), {ngx.var.server_name})
  metric_response_sizes:observe(tonumber(ngx.var.bytes_sent))
}
```

### histogram:reset()

**syntax:** histogram:reset()

Delete all metrics for a previously registered histogram.

This function will wait for `sync_interval` before deleting the metrics to
allow all workers to sync their counters.

### Built-in metrics

The module increments an error metric called `nginx_metric_errors_total`
(unless another name was configured in [init()](#init)) if it encounters
an error (for example, when `lua_shared_dict` becomes full). You might want
to configure an alert on that metric.

The error metric can carry labels, for example to tell instances apart when
their metrics are merged:

```lua
prometheus:collect({
  error_metric_labels = {group = group_id, instance_id = instance_id},
})
```

The labels are only added on output: errors are still counted under the bare
metric name, so counting an error never needs a new key in the shared
dictionary.

### Storage and exposition notes (v2)

- **Histogram bucket count limit (`<= 254`)**: each histogram supports `0` to
  `254` finite `le` boundaries (plus the implicit `+Inf` bucket). Passing more
  than `254` finite boundaries logs an error and returns `nil`.
- **Complete zero-count leading histogram buckets**: `metric_data()` and
  `collect()` compute cumulative buckets from sparse per-bucket slots and emit
  every configured `le` boundary (including `0`-count leading buckets), ensuring
  strict bucket monotonicity in accordance with the Prometheus text format.
- **Logical series listing and binary `shdict` layout**: internal shared-dict
  nodes use a compact binary key layout instead of plaintext metric keys, and
  `key_index:list()` returns logical series names (such as `http_latency{...}`)
  rather than individual `_bucket`/`_count`/`_sum` sub-keys.

## Caveats

### Usage in stream module

For now, there is no way to share a dictionary between HTTP and Stream modules
in Nginx. If you are using this library to collect metrics from stream module,
you will need to configure a separate endpoint to return them. Here's an
example.

```nginx
server {
  listen 9145;
  content_by_lua_block {
    local sock = assert(ngx.req.socket(true))
    local data = sock:receive()
    local location = "GET /metrics"
    if string.sub(data, 1, string.len(location)) == location then
      ngx.say("HTTP/1.1 200 OK")
      ngx.say("Content-Type: text/plain")
      ngx.say("")
      ngx.say(table.concat(prometheus:metric_data(), ""))
    else
      ngx.say("HTTP/1.1 404 Not Found")
    end
  }
}
```

## Upgrading from 1.x

In-place hot reload (`nginx -s reload` or binary hot-swap reusing an active
1.x `lua_shared_dict`) from 1.x to 2.x is **not supported** — upgrade via fresh
process or container restarts without reusing a populated 1.x shared
dictionary.

Initialization rejects detected 1.x indexes and earlier unnamespaced
2.x development dictionaries. It leaves existing keys intact. Use a dedicated
empty zone and restart all workers. A random directory identifier separates
series and samples across rebuilds. A worker that loses its directory stops
flushing its buffered values. Do not call `flush_all()` on a live zone.

## Known issues

### libnginx-mod-http-lua broken in some Debian and Ubuntu versions

Note that recent stable versions of Debian and Ubuntu are known to package
`ngx_lua` version incompatible with the version of `nginx` shipped in the same
distro. This results in nginx process segfaulting when the lua module is used,
making it completely unusable. In such case nginx error logs will clearly
indicate that the process crashed, e.g.:

```
[alert] 123#123: worker process 45678 exited on signal 11
```

The following versions of Debian and Ubuntu have been known to have this
issue:

* Debian 11 (bug [#994178](https://bugs.debian.org/cgi-bin/bugreport.cgi?bug=994178))
* Ubuntu 20.04 and 21.04 (bug [#1893753](https://bugs.launchpad.net/ubuntu/+source/nginx/+bug/1893753))

## Troubleshooting

### Make sure that nginx lua module is enabled

If you experience problems indicating that nginx doesn't know how to interpret
lua scripts, please make sure that [the lua
module](https://github.com/openresty/lua-nginx-module) is enabled. You might
need something like this in your `nginx.conf`:

```nginx
load_module modules/ndk_http_module.so;
load_module modules/ngx_http_lua_module.so;
```

### Keep lua code cache enabled

This module expects the
[lua_code_cache](https://github.com/openresty/lua-nginx-module#lua_code_cache)
option to be `on` (which is the default).

### Try using an older version of the library

If you are seeing library initialization errors, followed by errors for each
metric change request (e.g. *attempt to index global '...' (a nil value)*),
you are probably using an old version of lua-nginx-module. For example, this
will happen if you try using the latest version of this library with the
`nginx-extras` package shipped with Ubuntu 16.04.

If you cannot upgrade nginx and lua-nginx-module, you can try using an older
version of this library; it will not have the latest performance optimizations,
but will still be functional. The recommended older release to use is
[0.20181120](https://github.com/knyar/nginx-lua-prometheus/tree/0.20181120).

## Development

### Install dependencies for testing

- `luarocks install luacheck`
- `luarocks install luaunit`

### Run tests

- `luacheck --globals ngx -- prometheus.lua prometheus_keys.lua prometheus_resty_counter.lua`
- `lua prometheus_test.lua`
- `cd integration && ./test.sh` (requires Docker and Go)

### Releasing new version

- update CHANGELOG.md
- update version in the `dist.ini`
- rename `.rockspec` file and update version inside it
- commit changes
- merge the release PR into `main` (`.github/workflows/release.yml` creates the
  `X.Y.Z` GitHub Release tag and uploads `rockspec/nginx-lua-prometheus-api7-X.Y.Z-1.rockspec`
  to LuaRocks)
- upload to OPM: `opm build && opm upload`

## Credits

- Created and maintained by Anton Tolchanov ([@knyar](https://github.com/knyar))
- Metrix prefix support contributed by david birdsong ([@davidbirdsong](
  https://github.com/davidbirdsong))
- Gauge support contributed by Cosmo Petrich ([@cosmopetrich](
  https://github.com/cosmopetrich))
- Performance improvements and per-worker counters are contributed by Wangchong
  Zhou ([@fffonion](https://github.com/fffonion)) / [@Kong](
  https://github.com/Kong).
- Metric name tracking improvements contributed by Jan Dolinár ([@dolik-rce](
  https://github.com/dolik-rce))

## License

Licensed under MIT license.

### Third Party License

Following third party modules are used in this library:

- [Kong/lua-resty-counter](https://github.com/Kong/lua-resty-counter)

This module is licensed under the Apache 2.0 license.

Copyright (C) 2019, Kong Inc.

All rights reserved.

