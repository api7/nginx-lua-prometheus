local KeyIndex = require("prometheus_keys")
local d = ngx.shared.index_metrics

local function new(prefix)
  return KeyIndex.new(d, prefix, 3600)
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

-- Expiration racing between lookup and renewal still leaves the series live.
writer = new("boundary_")
assert(not writer:add("target", "eviction", 60))
assert(not writer:add("tail", "eviction"))
reader = new("boundary_")
local injected = false
local target_sid = d:get("boundary_\255Dtarget\0")
assert(target_sid ~= nil, "missing boundary target sid")
local target_lkey = "boundary_\255L" .. require("prometheus_resty_counter").encode_u48(target_sid)
writer.dict = setmetatable({get = function(_, key)
  local value = d:get(key)
  if not injected and key == target_lkey then
    injected = true
    assert(d:expire(key, 0.001))
    ngx.sleep(0.01)
    reader:sync()
    assert(d:get(key) == nil, "lease did not expire")
  end
  return value
end}, {__index = function(_, method)
  return function(_, ...) return d[method](d, ...) end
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
local target = p:gauge("target", "Returning metric", nil, 0.01)
local removable = p:gauge("removable", "Deleted metric")
local tail = p:gauge("tail", "Permanent metric")
target:set(1)
removable:set(1)
tail:set(1)
ngx.sleep(0.02)
peer:gauge("target", "Returning metric", nil, 0.01)
local peer_removable = peer:gauge("removable", "Deleted metric")
peer:gauge("tail", "Permanent metric")
assert(not table.concat(peer:metric_data()):find("\ntarget 1\n", 1, true))
peer_removable:del()
target:set(42)
assert(table.concat(peer:metric_data()):find("\ntarget 42\n", 1, true),
       "public API omitted the returning metric")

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
ngx.say("ok")
