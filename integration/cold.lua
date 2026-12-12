-- One APISIX-style observation per route, on every worker. The log hook is
-- intentionally backlogged so even the first route has to use deferred writes.
local M = {}
local routes = 5000
local bounds = {1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 30000, 60000}
local latency = {request = 10, upstream = 9, apisix = 1}
local traffic = {ingress = 512, egress = 2048}

function M.new()
  local p = require("prometheus").init("cold", {sync_interval = 3600})
  return {
    p = p,
    status = p:counter("status", nil, {"route", "code"}),
    latency = p:histogram("latency", nil, {"route", "type"}, bounds),
    traffic = p:counter("traffic", nil, {"route", "type"}),
  }
end

function M.observe(w)
  for i = 1, routes do
    local route = tostring(i)
    w.status:inc(1, {route, "200"})
    for kind, value in pairs(latency) do w.latency:observe(value, {route, kind}) end
    for kind, value in pairs(traffic) do w.traffic:inc(value, {route, kind}) end
  end
  assert(w.p:stats().pending.entries == 6 * routes)
end

function M.verify(w, workers)
  local samples = {}
  for _, line in ipairs(w.p:metric_data()) do
    if line:sub(1, 1) ~= "#" then
      local key, value = line:match("^(.-) ([^ ]+)\n$")
      assert(key and not samples[key], line)
      samples[key] = assert(tonumber(value))
    end
  end
  local function check(key, value)
    assert(samples[key] == value, key .. " expected " .. value .. " got " .. tostring(samples[key]))
    samples[key] = nil
  end
  for i = 1, routes do
    local route = '{route="' .. i .. '",'
    check("status" .. route .. 'code="200"}', workers)
    for kind, value in pairs(traffic) do
      check("traffic" .. route .. 'type="' .. kind .. '"}', workers * value)
    end
    for kind, value in pairs(latency) do
      local labels = route .. 'type="' .. kind .. '"'
      check("latency_sum" .. labels .. "}", workers * value)
      check("latency_count" .. labels .. "}", workers)
      check("latency_bucket" .. labels .. ',le="+Inf"}', workers)
      for _, bound in ipairs(bounds) do
        check("latency_bucket" .. labels .. ',le="' .. bound .. '"}', value <= bound and workers or 0)
      end
    end
  end
  -- Retriable lock waits may increment the diagnostic counter.
  samples.nginx_metric_errors_total = nil
  assert(not next(samples), next(samples))
end

return M
