-- Integration assertions executed via `GET /test_index` (`integration/nginx.conf`).
-- Relies on worker-global instances (`index_writer`, `index_reader`,
-- `index_overflow`, `tiny_64k_prom`, `wm_zero_64k_prom`, `ns_lifecycle_prom`,
-- `xw_revive_prom`, `xw_del_prom`) initialized in `init_worker_by_lua_block`
-- in `integration/nginx.conf`.
local KeyIndex = require("prometheus_keys")
local d = ngx.shared.index_metrics

local function new(prefix)
  return KeyIndex.new(d, prefix, 3600)
end

-- Schedule operations at a shared-dict boundary without replacing its storage.
local function with_dict_hook(hook)
  return setmetatable(hook, {__index = function(_, method)
    return function(_, ...) return d[method](d, ...) end
  end})
end

-- A fresh reader sees a revived series without allocating a second scan position.
local writer = new("reader_")
assert(not writer:add("target", "eviction", 0.01))
assert(not writer:add("tail", "eviction"))
ngx.sleep(0.02)
local reader = new("reader_")
reader:sync()
assert(#reader:list() == 1, "expired target should be hidden before revival")
assert(not writer:add("target", "eviction", 60))
assert(#reader:list() == 2, "revived series was not discovered by peer")
assert(writer:stats().max_pos == 2, "revival allocated an unnecessary position")

-- Losing either allocator counter must preserve retired IDs and sparse positions.
local ids = new("allocator_")
local old_sid = assert(ids:get_or_create("retired", "", 0))
assert(ids:get_or_create("survivor", "", 0))
assert(not ids:remove_series("retired", ""))
d:delete(ids.max_pos_key)
d:delete(ids.next_sid_key)
local newcomer = new("allocator_")
assert(newcomer:list()[1] == "survivor", "fresh instance lost the surviving position")
local replacement = assert(newcomer:get_or_create("new", "", 0))
assert(replacement > old_sid, "fresh instance reused the retired SID")

-- Expiration racing between lookup and renewal still leaves the series live.
writer = new("boundary_")
assert(not writer:add("target", "eviction", 60))
assert(not writer:add("tail", "eviction"))
reader = new("boundary_")
local injected = false
local target_sid = d:get(writer.kp .. "Dtarget\0")
assert(target_sid ~= nil, "missing boundary target sid")
local target_lkey = writer.kp .. "L" .. require("prometheus_resty_counter").encode_u48(target_sid)
writer.dict = with_dict_hook({get = function(_, key)
  local value = d:get(key)
  if not injected and key == target_lkey then
    injected = true
    assert(d:expire(key, 0.001))
    ngx.sleep(0.01)
    reader:sync()
    assert(d:get(key) == nil, "lease did not expire")
  end
  return value
end})
assert(not writer:add("target", "eviction", 60))
writer.dict = d
assert(injected and #reader:list() == 2, "renewal race hid the metric")

-- Reclamation recycles freed positions via the free-stack without growing max_pos.
local churn = new("recycle_")
assert(not churn:add("ephemeral_1", "eviction", 0.01))
assert(not churn:add("ephemeral_2", "eviction", 0.01))
assert(not churn:add("permanent", "eviction"))
assert(churn:stats().max_pos == 3)
ngx.sleep(0.02)
churn:remove_expired_keys()
assert(#churn:list() == 1)
assert(churn:stats().free_positions == 2, "expired positions were not recycled")
assert(not churn:add("reused_1", "eviction", 60))
assert(not churn:add("reused_2", "eviction", 60))
assert(churn:stats().max_pos == 3, "recycled positions were not reused")
churn:remove("reused_1", "eviction")
assert(#churn:list() == 2, "deleted series remained listed")

-- Exercise the public metric API and the explicit-deletion broadcast.
local p = index_writer
local peer = index_reader
local target = p:gauge("target", "Returning metric", nil, 0.1)
local removable = p:gauge("removable", "Deleted metric")
local tail = p:gauge("tail", "Permanent metric")
target:set(1)
removable:set(1)
tail:set(1)
ngx.sleep(0.15)
peer:gauge("target", "Returning metric", nil, 0.1)
local peer_removable = peer:gauge("removable", "Deleted metric")
peer:gauge("tail", "Permanent metric")
assert(not table.concat(peer:metric_data()):find("\ntarget 1\n", 1, true))
peer_removable:del()
-- Immediate recreation by peer writer after cross-worker del() must become visible.
removable:set(99)
target:set(42)
local after_del = table.concat(peer:metric_data())
assert(after_del:find("\ntarget 42\n", 1, true),
       "public API omitted the returning metric")
assert(after_del:find("\nremovable 99\n", 1, true),
       "immediate recreate after cross-worker del() was lost")

-- Near-expiry histogram observation must renew lease synchronously and keep cold buckets.
local near_exp_hist = p:histogram("near_exp_hist", "Near expiry hist", {"r"}, {0.1, 1, 5}, 0.25)
near_exp_hist:observe(4.5, {"api"})
p._counter:sync()
ngx.sleep(0.15)
near_exp_hist:observe(0.05, {"api"})
ngx.sleep(0.15)
p._counter:sync()
local near_out = table.concat(p:metric_data())
assert(near_out:find('near_exp_hist_bucket{r="api",le="0.1"} 1\n', 1, true),
       "near-expiry histogram fast bucket missing")
assert(near_out:find('near_exp_hist_bucket{r="api",le="5"} 2\n', 1, true),
       "near-expiry histogram cold bucket lost")

-- Overflow policy must not emit phantom 0 before any overflow, and must work when triggered.
local ov = index_overflow
local oc = ov:counter("ov_real", "Overflow real", {"k"})
local ov_unused = ov:counter("ov_unused", "Unused overflow real", {"k"})
assert(ov_unused ~= nil)
ov._counter:sync()
assert(not table.concat(ov:metric_data()):find('ov_unused{k="__overflow__"}', 1, true),
       "unused overflow metric emitted phantom 0")
for i = 1, 4 do
  oc:inc(1, {"item" .. i})
end
ov._counter:sync()
local ov_out = table.concat(ov:metric_data())
assert(ov_out:find('ov_real{k="__overflow__"} 2\n', 1, true),
       "overflow aggregation failed in real OpenResty")

-- Expiring overflow metric must keep __overflow__ monotonic even if client sends "__overflow__".
local ov_exp = ov:counter("ov_exp_real", "Expiring overflow", {"k"}, 0.05)
for i = 1, 4 do
  ov_exp:inc(1, {"e" .. i})
end
ov_exp:inc(10, {"__overflow__"})
ov._counter:sync()
ngx.sleep(0.08)
ov_exp:inc(5, {"__overflow__"})
ov_exp:inc(1, {"__overflow__\255"})
ov._counter:sync()
assert(table.concat(ov:metric_data()):find('ov_exp_real{k="__overflow__"} 18\n', 1, true),
       "expiring overflow metric lost monotonicity on direct __overflow__ label")

-- Cross-worker sibling counter del() must not mask invalidation on peer writer.
local wc_a = p:counter("xdel_ca", "Cross counter A", {"k"})
local wc_b = p:counter("xdel_cb", "Cross counter B", {"k"})
local rc_b = peer:counter("xdel_cb", "Cross counter B", {"k"})
wc_a:inc(1, {"y"})
wc_b:inc(7, {"x"})
p._counter:sync()
rc_b:del({"x"})
wc_a:del({"y"})
wc_b:inc(3, {"x"})
p._counter:sync()
assert(table.concat(peer:metric_data()):find('xdel_cb{k="x"} 3\n', 1, true),
       "sibling del() masked cross-worker counter invalidation")

-- Small 64k lua_shared_dict must accept initial series and protect core metrics via watermark.
if tiny_64k_prom then
  local tc = tiny_64k_prom:counter("tiny_c", "Tiny 64k counter", {"k"})
  local th = tiny_64k_prom:histogram("tiny_h", "Tiny 64k hist", {"k"}, {0.01, 1, 10})
  tc:inc(1, {"core"})
  th:observe(8.0, {"core"})
  tiny_64k_prom._counter:sync()
  for i = 1, 500 do
    tc:inc(1, {"flood_" .. i})
    th:observe(0.005, {"hflood_" .. i})
  end
  tiny_64k_prom._counter:sync()
  local tout = table.concat(tiny_64k_prom:metric_data())
  assert(tout:find('tiny_c{k="core"} 1\n', 1, true),
         "64k shared_dict rejected or evicted initial core series")
  assert(tout:find('tiny_h_bucket{k="core",le="10"} 1\n', 1, true),
         "histogram flood evicted core cold bucket on 64k dict")
end

-- Migration must not destroy other data in a shared zone.
assert(ngx.shared.mig_v1_metrics:get("legacy_v1") == 77)
assert(not ngx.shared.mig_v1_metrics:get("__ngx_prom__schema_ver"))

-- Reader and writer can register different metric families in the same dict.
local owned = p:gauge("writer_only", "Writer-only metric", {"instance_id"})
owned:set(11, {"old"})
owned:set(22, {"new"})
local owned_hist = p:histogram("writer_only_hist", "Writer-only histogram",
                               {"instance_id"}, {0.1, 1})
owned_hist:observe(0.05, {"new"})
owned_hist:observe(0.5, {"old"})
p._counter:sync()
local data = table.concat(peer:metric_data({label_filter = {name = "instance_id", value = "new"}}))
assert(data:find('writer_only{instance_id="new"} 22\n', 1, true))
assert(not data:find('writer_only{instance_id="old"}', 1, true))
assert(data:find('writer_only_hist_bucket{instance_id="new",le="0.1"} 1\n', 1, true))
assert(not data:find('writer_only_hist_bucket{instance_id="old"', 1, true))
assert(data:find("\ntail 1\n", 1, true))

-- Real multi-process OS worker revival isolation and cross-worker del() invalidation.
do
  assert(xw_revive_prom and ngx.worker.count() == 4, "index handoff tests require four workers")
  local xw_ctl = ngx.shared.xworker_metrics
  local function run_on_worker(wid, cmd)
    xw_ctl:delete("xw_ack_w" .. wid)
    assert(xw_ctl:set("xw_cmd_w" .. wid, cmd))
    for _ = 1, 200 do
      local pid = xw_ctl:get("xw_ack_w" .. wid)
      if pid then return pid end
      ngx.sleep(0.01)
    end
    error("timed out waiting for worker " .. wid .. " cmd " .. cmd)
  end

  local index = new("handoff_")
  local successor
  index.dict = with_dict_hook({compare_expire = function(_, key, owner, ...)
    assert(key == index.lock_key and d:get(key) == owner)
    assert(d:compare_expire(key, owner, 0.001))
    ngx.sleep(0.01)
    local pid = run_on_worker((ngx.worker.id() + 1) % ngx.worker.count(), "take_index_lock")
    assert(pid ~= ngx.worker.pid())
    successor = tostring(pid)
    return d:compare_expire(key, owner, ...)
  end})
  assert(not index:add("first", "eviction"))
  assert(successor and d:get(index.lock_key) == successor, "stale owner released its successor's lock")
  assert(d:compare_expire(index.lock_key, successor))
  index.dict = d
  assert(not index:add("second", "eviction"))
  assert(d:get(index.lock_key) == nil, "current owner failed to release the lock")

  local pid0 = run_on_worker(0, "w0_seed_and_buffer")
  local pid1 = run_on_worker(1, "w1_upgrade_perm")
  assert(pid0 ~= pid1, "expected distinct OS worker PIDs")
  ngx.sleep(0.55)
  run_on_worker(1, "w1_revive")
  run_on_worker(0, "w0_flush_stale")
  local xw_out = table.concat(xw_revive_prom:metric_data())
  assert(xw_out:find("\nxw_peer_errors 1\n", 1, true))
  assert(not xw_out:find("# TYPE xw_peer_errors ", 1, true))
  assert(not xw_out:find("# HELP xw_peer_errors ", 1, true))
  run_on_worker(1, "w1_del")
  run_on_worker(0, "w0_recreate")
  local xw_del_out = table.concat(xw_del_prom:metric_data())
  assert(xw_out:find('xw_revive_total{k="api"} 1\n', 1, true),
         "real cross-worker revival failed to drop stale buffered increment: " .. xw_out)
  assert(xw_out:find('xw_upgrade_total{k="u"} 15\n', 1, true),
         "real cross-worker unsynced buffer was dropped after permanent upgrade: " .. xw_out)
  assert(xw_del_out:find('xw_del_total{k="x"} 3\n', 1, true),
         "real cross-worker del() failed to invalidate peer lookup cache: " .. xw_del_out)

  -- A draining worker still holds the old bucket boundaries after its peer switches.
  run_on_worker(0, "hist_old")
  run_on_worker(1, "hist_new")
  run_on_worker(0, "hist_old_write")
  run_on_worker(0, "hist_check")
  run_on_worker(1, "hist_check")
end

-- Ephemeral series hitting watermark + expiring must accept new series (auto and post-cleanup).
if ngx.shared.wm_reclaim_metrics then
  local wm_store = KeyIndex.new(ngx.shared.wm_reclaim_metrics, "_wm_reclaim_", 3600, true, 0.2)
  for i = 1, 5000 do
    wm_store:add("ephem_" .. i, "eviction", 0.05)
  end
  ngx.sleep(0.25)
  assert(wm_store:add("after_auto_reclaim", "eviction", 60) == nil,
         "watermark failed to reclaim expired series on demand")
  wm_store:remove_expired_keys()
  assert(wm_store:add("after_full_cleanup", "eviction", 60) == nil,
         "free-stack slab pinning locked out new series after remove_expired_keys")
end

-- max_series_per_metric + exptime must accept new series once prior series expire.
local ov_cap_exp = ov:counter("ov_cap_exp", "Capped expiring", {"k"}, 0.05)
ov_cap_exp:inc(1, {"a"})
ov_cap_exp:inc(1, {"b"})
ov._counter:sync()
ngx.sleep(0.25)
ov_cap_exp:inc(1, {"c_fresh"})
ov._counter:sync()
assert(table.concat(ov:metric_data()):find('ov_cap_exp{k="c_fresh"} 1\n', 1, true),
       "expired series blocked new series under max_series_per_metric")

-- Hot-reload exptime transitions (expiring <-> permanent) and revival OOM reclaim.
local ttl_trans_p1 = require("prometheus") -- exercise via index_writer / index_reader:
local tt1 = p:counter("ttl_trans_c", "TTL trans", {"k"}, 0.1)
tt1:inc(10, {"live"})
tt1:inc(10, {"gone"})
p._counter:sync()
local tt_perm = peer:counter("ttl_trans_c", "TTL trans", {"k"})
tt_perm:inc(5, {"live"})
peer._counter:sync()
ngx.sleep(0.15)
tt_perm:inc(7, {"live"})
tt_perm:inc(3, {"gone"})
peer._counter:sync()
local tt_out = table.concat(peer:metric_data())
assert(tt_out:find('ttl_trans_c{k="live"} 22\n', 1, true),
       "live expiring->permanent transition lost value: " .. tt_out)
assert(tt_out:find('ttl_trans_c{k="gone"} 3\n', 1, true),
       "expired->permanent transition stayed blackholed: " .. tt_out)
assert(ttl_trans_p1 ~= nil)

-- Unsynced expiring worker buffer must survive in-place permanent upgrade,
-- and permanent -> expiring transition must not blackhole cached writers after TTL.
local tt_unsynced = p:counter("ttl_unsynced_c", "TTL unsynced", {"k"}, 0.2)
tt_unsynced:inc(10, {"u"}) -- intentionally NOT synced before permanent upgrade
local tt_unsynced_perm = peer:counter("ttl_unsynced_c", "TTL unsynced", {"k"})
tt_unsynced_perm:inc(5, {"u"})
peer._counter:sync()
p._counter:sync()
assert(table.concat(peer:metric_data()):find('ttl_unsynced_c{k="u"} 15\n', 1, true),
       "unsynced expiring buffer was dropped after permanent upgrade")

local tt_p2e_perm = p:counter("ttl_p2e_c", "TTL perm to exp", {"k"})
local tt_p2e_exp = peer:counter("ttl_p2e_c", "TTL perm to exp", {"k"}, 0.1)
tt_p2e_perm:inc(10, {"s"})
p._counter:sync()
tt_p2e_exp:inc(1, {"s"})
peer._counter:sync()
ngx.sleep(0.15)
tt_p2e_perm:inc(9, {"s"})
p._counter:sync()
assert(table.concat(p:metric_data()):find('ttl_p2e_c{k="s"} 9\n', 1, true),
       "cached permanent writer was blackholed after attached lease expired")

-- watermark_free_ratio = 0 must still reclaim expired v2 series on shdict OOM
-- (both for brand-new series and for reviving a previously-seen series).
if ngx.shared.wm_reclaim_metrics then
  local wm0 = KeyIndex.new(ngx.shared.wm_reclaim_metrics, "_wm0_", 3600, true, 0)
  for i = 1, 5000 do
    wm0:add("wm0_ephem_" .. i, "eviction", 0.05)
  end
  ngx.sleep(0.25)
  assert(wm0:add("wm0_ephem_1", "eviction", 60) == nil,
         "watermark_free_ratio=0 failed to reclaim on reviving seen series")
  assert(wm0:add("wm0_after_exp", "eviction", 60) == nil,
         "watermark_free_ratio=0 failed to reclaim expired series on OOM")
end

-- Regression: sub-millisecond exptime (0.0005s) must clamp to 1ms instead of
-- truncating to 0ms (immortal) in OpenResty shdict, and zero-net-memory revival
-- + watermark_free_ratio=0 bucket expansion must preserve active series.
do
  local subms = new("subms_")
  assert(not subms:add("subms_key", "eviction", 0.0005))
  ngx.sleep(0.02)
  assert(#subms:list() == 0, "sub-millisecond exptime became immortal in shdict")
end

if wm_zero_64k_prom then
  local wdict = ngx.shared.wm_zero_64k_metrics
  local h = wm_zero_64k_prom:histogram("histogram_oom", nil, nil, {1, 10})
  local counter = wm_zero_64k_prom:counter("counter_during_histogram_oom")
  h:observe(0.5)
  counter:inc(1)
  assert(wm_zero_64k_prom._counter:sync())
  local filled = 0
  while true do
    local ok, err = wdict:safe_add(string.format("f%08d", filled + 1), 1)
    if not ok then
      assert(err == "no memory", err)
      break
    end
    filled = filled + 1
  end
  h:observe(5)
  counter:inc(2)
  assert(not wm_zero_64k_prom._counter:sync())
  local data = table.concat(wm_zero_64k_prom:metric_data())
  assert(data:find("histogram_oom_sum 0.5\n", 1, true))
  assert(data:find("histogram_oom_count 1\n", 1, true))
  assert(data:find("counter_during_histogram_oom 3\n", 1, true))
  for i = 1, filled do
    wdict:delete(string.format("f%08d", i))
  end
  h:observe(5)
  data = table.concat(wm_zero_64k_prom:metric_data())
  assert(data:find("histogram_oom_sum 5.5\n", 1, true))
  assert(data:find("histogram_oom_count 2\n", 1, true))
  assert(data:find('histogram_oom_bucket{le="10"} 2\n', 1, true))
end

if wm_zero_64k_prom then
  local wdict = ngx.shared.wm_zero_64k_metrics
  local c_keep = wm_zero_64k_prom:counter("wm0_keep_c", "Keep", {"k"})
  local h_wm0 = wm_zero_64k_prom:histogram("wm0_lat_h", "Lat", {"k"}, {0.01, 0.1, 1, 5, 10})
  local c_rev = wm_zero_64k_prom:counter("wm0_rev_c", "Rev", {"k"}, 0.05)
  local pad = string.rep("x", 140)
  c_keep:inc(42, {"keep"})
  h_wm0:observe(9.0, {"keep"})
  c_rev:inc(10, {"target_" .. pad})
  wm_zero_64k_prom._counter:sync()
  for i = 1, 300 do
    h_wm0:observe(0.005, {"s_" .. i .. "_" .. pad})
  end
  wm_zero_64k_prom._counter:sync()
  local idx = 1
  while wdict:safe_set("pad256_" .. idx, pad) do
    idx = idx + 1
  end
  for i = 1, 300 do
    for _, v in ipairs({0.05, 0.5, 2.0, 8.0, 20.0}) do
      h_wm0:observe(v, {"s_" .. i .. "_" .. pad})
    end
  end
  wm_zero_64k_prom._counter:sync()
  ngx.sleep(0.08)
  c_rev:inc(7, {"target_" .. pad})
  wm_zero_64k_prom._counter:sync()
  local wm0_out = table.concat(wm_zero_64k_prom:metric_data())
  assert(wm0_out:find('wm0_keep_c{k="keep"} 42\n', 1, true),
         "watermark_free_ratio=0 evicted core counter series")
  assert(wm0_out:find('wm0_lat_h_bucket{k="keep",le="10"} 1\n', 1, true),
         "watermark_free_ratio=0 evicted cold histogram bucket")
  assert(wm0_out:find('wm0_rev_c{k="target_' .. pad .. '"} 7\n', 1, true),
         "revival self-destructed when slab class was full")
end

do
  local inf_h = p:histogram("inf_only_int_h", "Inf only hist", {"r"}, {})
  assert(inf_h ~= nil, "empty bucket histogram registration failed")
  inf_h:observe(3.5, {"/inf"})
  p._counter:sync()
  for _, inst in ipairs({p, peer}) do
    local inf_out = table.concat(inst:metric_data())
    local _, bucket_lines = inf_out:gsub("\ninf_only_int_h_bucket{", "")
    assert(bucket_lines == 1, "unexpected finite bucket for empty-buckets histogram")
    assert(inf_out:find('inf_only_int_h_bucket{r="/inf",le="+Inf"} 1\n', 1, true),
           "missing +Inf bucket for empty-buckets histogram")
    assert(inf_out:find('inf_only_int_h_count{r="/inf"} 1\n', 1, true),
           "missing _count for empty-buckets histogram")
    assert(inf_out:find('inf_only_int_h_sum{r="/inf"} 3.5\n', 1, true),
           "missing _sum for empty-buckets histogram")
  end
end

-- Expiring multi-bucket histogram on tiny 64k dict must reclaim and admit on demand
if tiny_64k_prom then
  tiny_64k_prom.registry["tiny_c"]:reset()
  tiny_64k_prom.registry["tiny_h"]:reset()
  local th = tiny_64k_prom:histogram(
    "tiny_exp_h", "Tiny exp hist", {"k"}, {0.01, 0.1, 0.5, 1, 5, 10}, 0.05)
  local pad = string.rep("h", 80)
  local fresh = "new_100_" .. pad
  for i = 1, 200 do
    th:observe(0.25, {"old_" .. i .. "_" .. pad})
    th:observe(2.5, {"old_" .. i .. "_" .. pad})
  end
  tiny_64k_prom._counter:sync()
  local before = table.concat(tiny_64k_prom:metric_data())
  assert(before:find('tiny_exp_h_count{k="old_', 1, true), "no expiring histogram admitted")
  local live_before = tiny_64k_prom:stats().active_series
  th:observe(0.05, {fresh})
  assert(not table.concat(tiny_64k_prom:metric_data()):find('tiny_exp_h_count{k="' .. fresh, 1, true),
         "fresh histogram was admitted before expiry")
  -- Admission can remain throttled after the leases expire. Retry the same
  -- tuple until on-demand reclamation succeeds, without running the sweeper.
  local count = 'tiny_exp_h_count{k="' .. fresh .. '"} 1\n'
  local until_at = ngx.now() + 2
  local admitted
  repeat
    ngx.sleep(0.05)
    th:observe(0.05, {fresh})
    admitted = table.concat(tiny_64k_prom:metric_data()):find(count, 1, true)
  until admitted or ngx.now() >= until_at
  assert(admitted,
         "expiring histogram locked out new series under watermark slab pinning")
  assert(tiny_64k_prom:stats().active_series <= live_before,
         "fresh histogram was admitted without reclaiming any old series")
end

if ns_lifecycle_prom then
  local nd = ngx.shared.ns_lifecycle_metrics
  local kp1 = ns_lifecycle_prom.key_index.kp
  local c1 = ns_lifecycle_prom:counter("ns_c", "Namespace counter", {"k"})
  c1:inc(5, {"live"})
  assert(ns_lifecycle_prom._counter:sync())

  nd:delete(ns_lifecycle_prom.key_index.namespace_key)
  nd:delete(ns_lifecycle_prom.key_index.namespace_checkpoint_key)
  nd:delete(kp1 .. "N")
  c1:inc(3, {"live"})
  assert(ns_lifecycle_prom._counter:sync())
  assert(not ns_lifecycle_prom._counter.state.retired,
         "evicted v2_namespace falsely retired active worker")
  assert(nd:get(ns_lifecycle_prom.key_index.namespace_key) == kp1,
         "v2_namespace did not self-heal")
  assert(table.concat(ns_lifecycle_prom:metric_data()):find('ns_c{k="live"} 8\n', 1, true))

  assert(nd:add(ns_lifecycle_prom.key_index.lock_key, "busy", 5))
  local orig_phase = ngx.get_phase
  ngx.get_phase = function() return "log" end
  c1:inc(1, {"queued"})
  nd:delete(ns_lifecycle_prom.key_index.lock_key)
  nd:flush_all() -- intentionally omit flush_expired()
  c1:inc(1, {"queued"})
  ngx.get_phase = orig_phase
  c1:inc(99, {"live"})
  assert(not ns_lifecycle_prom._counter:sync(), "flush_all() failed to retire old worker")
  assert(ns_lifecycle_prom._counter.state.retired == true)
  assert(nd:get(ns_lifecycle_prom.key_index.namespace_key) == nil)
end

ngx.say("ok")
