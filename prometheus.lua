--- @module Prometheus
--
-- Structured Series-ID + Single-Bucket Prometheus client for OpenResty/Nginx.
-- Preserves public API compatibility with nginx-lua-prometheus 1.x while:
--   1. Storing 1 metadata entry per logical series instead of 18+18 per histogram.
--   2. Recording histograms in single discrete buckets (O(log B) binary search)
--      and computing cumulative prefix sums at exposition with strict monotonicity.
--   3. Eliminating cross-worker KeyIndex:sync() scans and full-key LuaJIT heap
--      mirroring via a bounded two-generation (hot/cold) worker lookup cache.
--   4. Replacing per-request TTL renewals across 19 keys with a single coalesced
--      per-series lease key ("<kp>L<sid>").
--   5. Eliminating O(N log N) table.sort() and per-line PCRE regexes at scrape.
--   6. Guarding shared-dict free space via a watermark admission threshold
--      (`on_full = "drop_new"` by default, or `"overflow"`) to avoid evicting
--      active series or cold histogram tail buckets during cardinality bursts.

local resty_counter_lib = require("prometheus_resty_counter")
local series_store_lib = require("prometheus_keys")
local SLOT_BYTES = resty_counter_lib.SLOT_BYTES

local ngx = ngx
local ngx_re_gsub = ngx.re.gsub
local error = error
local type = type
local pairs = pairs
local ipairs = ipairs
local pcall = pcall
local tonumber = tonumber
local tostring = tostring
local setmetatable = setmetatable
local string_byte = string.byte
local string_find = string.find
local string_format = string.format
local string_sub = string.sub
local table_concat = table.concat
local table_sort = table.sort
local math_abs = math.abs
local math_floor = math.floor
local math_huge = math.huge
local math_max = math.max
local math_min = math.min

local YIELD_ITERATIONS = 200

local Prometheus = {}
local mt = { __index = Prometheus }

local TYPE_COUNTER   = 0x1
local TYPE_GAUGE     = 0x2
local TYPE_HISTOGRAM = 0x4
local TYPE_LITERAL = {
  [TYPE_COUNTER]   = "counter",
  [TYPE_GAUGE]     = "gauge",
  [TYPE_HISTOGRAM] = "histogram",
}

local can_yield_phases = {
  rewrite = true,
  access = true,
  content = true,
  timer = true,
}

local DEFAULT_ERROR_METRIC_NAME = "nginx_metric_errors_total"
local DEFAULT_SYNC_INTERVAL = 1
local MAX_REMOVE_EXPIRED_KEYS_INTERVAL = 3600
local MAX_EXPTIME = 4294967296
local DEFAULT_LOOKUP_MAX_SIZE = 4096
local DEL_VER_CHECK_INTERVAL = 0.1
local CLOCK_SKEW_EPS = 1e-4
local DEFAULT_BUCKETS = {0.005, 0.01, 0.02, 0.03, 0.05, 0.075, 0.1, 0.2, 0.3,
                         0.4, 0.5, 0.75, 1, 1.5, 2, 3, 4, 5, 10}
local KEY_INDEX_PREFIX = "__ngx_prom__"

local ERR_MSG_COUNTER_NOT_INITIALIZED = "counter not initialized! " ..
  "Have you called Prometheus:init() from the " ..
  "init_worker_by_lua_block nginx phase?"

local ERR_MSG_LRU_EVICTION = "Shared dictionary used for prometheus metrics " ..
  "is full. REPORTED METRIC DATA MIGHT BE INCOMPLETE. Please increase the " ..
  "size of the dictionary or decrease metric cardinality."

local accept_range = {
  {lo = 0x80, hi = 0xBF},
  {lo = 0xA0, hi = 0xBF},
  {lo = 0x80, hi = 0x9F},
  {lo = 0x90, hi = 0xBF},
  {lo = 0x80, hi = 0x8F},
}

-- Validates UTF-8 and simultaneously checks if backslash (0x5C), quote (0x22),
-- or newline (0x0A) is present so normal ASCII labels skip :gsub() completely.
local function sanitize_and_escape_label(str)
  local i, n = 1, #str
  local needs_escape = false
  local first, byte, left_size, range_idx
  while i <= n do
    first = string_byte(str, i)
    if first == 0x5C or first == 0x22 or first == 0x0A then
      needs_escape = true
    elseif first >= 0x80 then
      range_idx = 1
      if first >= 0xC2 and first <= 0xDF then
        left_size = 1
      elseif first >= 0xE0 and first <= 0xEF then
        left_size = 2
        if first == 0xE0 then
          range_idx = 2
        elseif first == 0xED then
          range_idx = 3
        end
      elseif first >= 0xF0 and first <= 0xF4 then
        left_size = 3
        if first == 0xF0 then
          range_idx = 4
        elseif first == 0xF4 then
          range_idx = 5
        end
      else
        str = string_sub(str, 1, i - 1)
        break
      end

      if i + left_size > n then
        str = string_sub(str, 1, i - 1)
        break
      end

      local invalid = false
      for j = 1, left_size do
        byte = string_byte(str, i + j)
        if byte < accept_range[range_idx].lo or byte > accept_range[range_idx].hi then
          invalid = true
          break
        end
        range_idx = 1
      end
      if invalid then
        str = string_sub(str, 1, i - 1)
        break
      end
      i = i + left_size
    end
    i = i + 1
  end

  if needs_escape then
    return str:gsub("\\", "\\\\"):gsub('"', '\\"'):gsub("\n", "\\n")
  end
  return str
end

local function to_finite_number(value)
  local num = tonumber(value)
  if not num or num ~= num or math_abs(num) == math_huge then
    return nil
  end
  return num
end

local function table_to_string(t)
  if t == nil then
    return "nil"
  end
  local buf = "<"
  for i = 1, #t do
    buf = buf .. tostring(t[i])
    if i < #t then
      buf = buf .. ","
    end
  end
  return buf .. ">"
end

function Prometheus._table_to_string(t)
  return table_to_string(t)
end

local label_parts_scratch = {}
local function format_label_suffix(label_names, label_values)
  if label_names == nil then
    return ""
  end
  local count = #label_names
  if count == 0 then
    return "{}"
  end
  for i = 1, count do
    local raw = label_values[i]
    local raw_type = type(raw)
    local val_str
    if raw_type == "string" then
      val_str = sanitize_and_escape_label(raw)
    elseif raw_type == "number" or raw_type == "boolean" then
      val_str = tostring(raw)
    else
      val_str = sanitize_and_escape_label(tostring(raw))
    end
    label_parts_scratch[i] = label_names[i] .. '="' .. val_str .. '"'
  end
  return "{" .. table_concat(label_parts_scratch, ",", 1, count) .. "}"
end

local function full_metric_name(name, label_names, label_values)
  return name .. format_label_suffix(label_names, label_values)
end

local function sanitize_help(help)
  if help == nil or help == false then
    return nil, nil
  end
  if type(help) ~= "string" then
    return nil, "Metric help must be a string"
  end
  local valid_help = sanitize_and_escape_label(help)
  if string_find(valid_help, '\\"', 1, true) then
    valid_help = valid_help:gsub('\\"', '"')
  end
  return valid_help, nil
end

local function check_metric_and_label_names(metric_name, label_names)
  if type(metric_name) ~= "string" then
    return "Metric name must be a string"
  end
  if not metric_name:match("^[a-zA-Z_:][a-zA-Z0-9_:]*$") then
    return "Metric name '" .. metric_name .. "' is invalid"
  end
  if #KEY_INDEX_PREFIX + 5 + #metric_name > 65535 then
    return "Metric name '" .. string_sub(metric_name, 1, 64) ..
      "...' exceeds maximum length"
  end
  if metric_name:find(KEY_INDEX_PREFIX) == 1 then
    return "Prefix '" .. KEY_INDEX_PREFIX .. "' is reserved for internal purposes"
  end
  if label_names ~= nil then
    if type(label_names) ~= "table" then
      return "Metric '" .. metric_name .. "' label_names must be a table"
    end
    local n = #label_names
    for i = 1, n do
      local label_name = label_names[i]
      if label_name == "le" then
        return "Invalid label name 'le' in " .. metric_name
      end
      if type(label_name) ~= "string"
          or not label_name:match("^[a-zA-Z_][a-zA-Z0-9_]*$") then
        return "Metric '" .. metric_name .. "' label name '" .. tostring(label_name) ..
               "' is invalid"
      end
    end
    for k in pairs(label_names) do
      if type(k) ~= "number" or k < 1 or k > n or k ~= math_floor(k) then
        return "Metric '" .. metric_name .. "' label_names must be a dense array"
      end
    end
  end
end

-- Preserve compact labels when they round-trip; all IEEE doubles can be
-- distinguished using 17 significant decimal digits.
local function construct_le_suffixes(buckets)
  local suffixes = {}
  for i, bucket in ipairs(buckets) do
    if bucket == math_floor(bucket) and math_abs(bucket) < 9007199254740992 then
      bucket = math_floor(bucket)
    end
    local label = tostring(bucket)
    if tonumber(label) ~= bucket then
      label = string_format("%.17g", bucket)
    end
    suffixes[i] = 'le="' .. label .. '"}'
  end
  return suffixes
end

-- Scratch buffer for collision-free Netstring worker cache keys ("3:foo5:hello").
local cache_key_scratch = {}
local short_lengths = {}
for n = 0, 255 do
  short_lengths[n] = n .. ":"
end

local function build_worker_cache_key(self, label_values)
  if label_values ~= nil and type(label_values) ~= "table" then
    return nil, string_format(
      "invalid label_values for metric %s, expected table, got %s",
      self.name, type(label_values))
  end
  local n = self.label_count
  local cnt = label_values and #label_values or 0
  if cnt ~= n then
    return nil, string_format(
      "incorrect label count for metric %s, expected %d, got %d (%s)",
      self.name, n, cnt, table_to_string(label_values))
  end
  if n == 0 then
    return ""
  end
  if n == 1 then
    local v = label_values[1]
    if v == nil then
      return nil, string_format("unexpected nil value for label %s of %s",
        self.label_names[1], self.name)
    end
    if type(v) == "string" then
      return v
    end
    return tostring(v)
  end

  local k = 0
  for i = 1, n do
    local v = label_values[i]
    if v == nil then
      return nil, string_format("unexpected nil value for label %s of %s",
        self.label_names[i], self.name)
    end
    local s = type(v) == "string" and v or tostring(v)
    cache_key_scratch[k + 1] = short_lengths[#s] or (#s .. ":")
    cache_key_scratch[k + 2] = s
    k = k + 2
  end
  return table_concat(cache_key_scratch, "", 1, k)
end

local function clear_registered_lookups(parent)
  for _, m in pairs(parent.registry) do
    m.lookup = {}
    m.lookup_cold = {}
    m.lookup_size = 0
    if m._overflow_entry then
      m._overflow_entry.check_at = 0
    end
  end
end

local function invalidate_parent_lookups(parent)
  clear_registered_lookups(parent)
  local now = ngx.now and ngx.now() or 0
  parent._seen_del_ver = parent.dict:get(parent.key_index.del_ver_key) or 0
  parent._del_ver_check_at = now + (parent._del_ver_step or DEL_VER_CHECK_INTERVAL)
end

local function check_del_ver(parent, now, force)
  local step = parent._del_ver_step or DEL_VER_CHECK_INTERVAL
  if not force and now < parent._del_ver_check_at
      and parent._del_ver_check_at - now <= step + CLOCK_SKEW_EPS then
    return false
  end
  parent._del_ver_check_at = now + step
  local dver = parent.dict:get(parent.key_index.del_ver_key) or 0
  if dver ~= parent._seen_del_ver then
    parent._seen_del_ver = dver
    clear_registered_lookups(parent)
    return true
  end
  return false
end

local function ensure_overflow_entry(parent, metric)
  if parent.on_full ~= "overflow" or metric.label_count <= 0 then
    return
  end
  metric._overflow_entry = nil
  local ov_labels = {}
  for i = 1, metric.label_count do
    ov_labels[i] = "__overflow__"
  end
  local ov_ckey = build_worker_cache_key(metric, ov_labels)
  local ov_suffix = format_label_suffix(metric.label_names, ov_labels)
  metric._overflow_ckey = ov_ckey
  metric._overflow_suffix = ov_suffix
  -- Never preallocate slot 0 for __overflow__ so unused metrics never emit
  -- phantom `__overflow__ 0` samples; bypass soft watermark so the overflow
  -- sink remains creatable when the dictionary enters its reserved headroom.
  local spec = {
    metric_name = metric.name,
    label_suffix = ov_suffix,
    max_slot = metric.max_slot,
    max_series = metric.max_series,
    prealloc_slot0 = false,
    bypass_watermark = true,
    expected_metric = metric,
  }
  local err = parent.key_index:add(spec, ERR_MSG_LRU_EVICTION, nil)
  if spec.sid then
    local shape_err = parent.key_index:metric_layout_error(metric.name, metric)
    if shape_err then
      return shape_err
    end
    local kp = parent.key_index.kp
    metric._overflow_entry = {
      sid = spec.sid,
      sid_bytes = spec.sid_bytes,
      vkey0 = kp .. "V" .. spec.sid_bytes .. SLOT_BYTES[0],
      skey = kp .. "S" .. spec.sid_bytes,
      check_at = (ngx.now and ngx.now() or 0) + metric._alive_check_step,
      lease_until = 0,
      is_overflow = true,
    }
    return nil
  end
  return err or ERR_MSG_LRU_EVICTION
end

local function is_capacity_error(err)
  return err == "metric_max_series_exceeded"
    or err == ERR_MSG_LRU_EVICTION
    or err == "no memory"
    or err == "lru eviction"
    or (type(err) == "string"
        and string_find(err, ERR_MSG_LRU_EVICTION, 1, true) == 1)
end

local ERR_LOCK_TIMEOUT = "Failed to acquire series index lock: lock timeout"

local function is_store_active(self)
  local store = self.key_index
  return not store or store:ensure_namespace()
end

local function cache_put_hot(self, ckey, entry)
  if self.lookup_max_size == 0 then return end
  if self.lookup_size >= self.lookup_max_size then
    self.lookup_rotations = self.lookup_rotations + 1
    self.lookup_cold = self.lookup
    self.lookup = {}
    self.lookup_size = 0
  end
  self.lookup[ckey] = entry
  self.lookup_size = self.lookup_size + 1
end

local function is_non_yield_request_phase()
  local phase = ngx.get_phase and ngx.get_phase() or nil
  return phase ~= nil and not can_yield_phases[phase]
    and phase ~= "init_worker" and phase ~= "init"
end

local function can_defer_on_lock_timeout(err)
  return err == ERR_LOCK_TIMEOUT and is_non_yield_request_phase()
end

local function get_live_overflow_entry(parent, metric, now)
  local ov = metric._overflow_entry
  now = now or (ngx.now and ngx.now() or 0)
  if ov then
    if now < ov.check_at
        and ov.check_at - now <= metric._alive_check_step + CLOCK_SKEW_EPS then
      return ov, nil, false
    end
    if metric._dict:get(ov.skey) ~= nil then
      ov.check_at = now + metric._alive_check_step
      return ov, nil, true
    end
  end
  local err = ensure_overflow_entry(parent, metric)
  return metric._overflow_entry, err or ERR_MSG_LRU_EVICTION, true
end

local function retry_metric_registration(metric)
  local pending = metric._pending_meta
  if pending.retired then
    return false, pending.retired
  end
  local synced, _, err = metric._store:put_metric_meta(
    metric.name, metric.typ, metric.help, metric.le_suffixes, false, pending)
  if synced then
    metric._descriptor = pending.descriptor
    metric._meta_synced = true
    metric._pending_meta = nil
    ensure_overflow_entry(metric.parent, metric)
  end
  return synced, err
end

-- Resolve the label values to a worker-cached series handle.
--   entry = { sid, sid_bytes, vkey0, skey, check_at, lease_until, is_overflow }
local function resolve_series(self, label_values)
  local ckey, key_err = build_worker_cache_key(self, label_values)
  if key_err then return nil, key_err end
  local parent = self.parent
  local store = self._store
  local now = ngx.now()
  check_del_ver(parent, now, false)

  if parent.on_full == "overflow" and self.label_count > 0
      and self._meta_synced ~= false and ckey == self._overflow_ckey then
    local ov, ov_err, ov_verified = get_live_overflow_entry(parent, self, now)
    if ov then
      return ov, nil, nil, nil, ov_verified
    end
    return nil, ov_err, ckey, self._overflow_suffix
  end

  local entry = self.lookup[ckey]
  if not entry then
    entry = self.lookup_cold[ckey]
    if entry then
      cache_put_hot(self, ckey, entry)
    end
  end

  if entry then
    self.lookup_hits = self.lookup_hits + 1
  else
    self.lookup_misses = self.lookup_misses + 1
  end
  local cached_warn_err
  local verified = false
  if entry then
    if entry.is_overflow then
      local ov, ov_err, ov_verified = get_live_overflow_entry(parent, self, now)
      entry = ov
      if entry then
        self.lookup[ckey] = entry
        return entry, nil, nil, nil, ov_verified
      end
      self.lookup[ckey] = nil
      self.lookup_cold[ckey] = nil
      local lsuf = format_label_suffix(self.label_names, label_values)
      return nil, ov_err, ckey, lsuf
    elseif self.exptime and self.exptime > 0 then
      local is_gauge = (self.typ == TYPE_GAUGE)
      local eff_sync = parent.sync_interval
      local c = parent._counter
      if c and c.state and c.state.sync_interval
          and c.state.sync_interval > eff_sync then
        eff_sync = c.state.sync_interval
      end
      local guard = math_max(eff_sync * 2, 1)
      if is_gauge or now >= entry.check_at
          or entry.check_at - now > self._alive_check_step + CLOCK_SKEW_EPS
          or (now + guard >= entry.lease_until)
          or (entry.lease_until - now > self.exptime + CLOCK_SKEW_EPS) then
        if self._dict:get(entry.skey) == nil then
          self.lookup[ckey] = nil
          self.lookup_cold[ckey] = nil
          entry = nil
        else
          verified = true
          if is_gauge or (now + guard >= entry.lease_until)
              or (entry.lease_until - now > self.exptime + CLOCK_SKEW_EPS)
              or self._dict:get(store.kp .. "L" .. entry.sid_bytes) == nil then
            local lok, lerr, revived, nsid, nsb = store:renew_or_revive_lease(
              entry.sid, entry.sid_bytes, self.exptime, self.max_slot,
              self.typ ~= TYPE_GAUGE)
            now = ngx.now()
            if not lok then
              if lerr == "reclaimed" then
                self.lookup[ckey] = nil
                self.lookup_cold[ckey] = nil
                entry = nil
              else
                -- A failed renewal can leave the old SID live. sync() checks
                -- that SID before flushing deltas accepted before this write.
                self.lookup[ckey] = nil
                self.lookup_cold[ckey] = nil
                local cap_err = is_capacity_error(lerr)
                if store.on_full_callback and cap_err then
                  pcall(store.on_full_callback, ERR_MSG_LRU_EVICTION)
                end
                local ov_err
                if parent.on_full == "overflow" and self.label_count > 0
                    and cap_err then
                  local ov, ov_verified
                  ov, ov_err, ov_verified = get_live_overflow_entry(parent, self, now)
                  if ov then
                    parent:record_overflow(self.name, lerr)
                    return ov, nil, nil, nil, ov_verified
                  end
                end
                local err_out = can_defer_on_lock_timeout(ov_err) and ov_err
                  or (cap_err and ERR_MSG_LRU_EVICTION
                  or (lerr or ERR_MSG_LRU_EVICTION))
                if can_defer_on_lock_timeout(err_out) then
                  local lsuf = format_label_suffix(self.label_names, label_values)
                  return nil, err_out, ckey, lsuf
                end
                return nil, err_out
              end
            else
              if revived then
                if parent._counter then
                  parent._counter:discard_sid(entry.sid, self.max_slot)
                end
                invalidate_parent_lookups(parent)
                local kp = store.kp
                entry.sid = nsid
                entry.sid_bytes = nsb
                entry.vkey0 = kp .. "V" .. nsb .. SLOT_BYTES[0]
                entry.skey = kp .. "S" .. nsb
                self.lookup[ckey] = entry
                self.lookup_size = 1
              end
              entry.lease_until = now + self.exptime
              if lerr then
                if is_capacity_error(lerr) then
                  cached_warn_err = ERR_MSG_LRU_EVICTION
                  if store.on_full_callback then
                    pcall(store.on_full_callback, ERR_MSG_LRU_EVICTION)
                  end
                else
                  cached_warn_err = lerr
                end
              end
            end
          end
          if entry then
            entry.check_at = now + self._alive_check_step
          end
        end
      end
    else
      if now >= entry.check_at
          or entry.check_at - now > self._alive_check_step + CLOCK_SKEW_EPS then
        local sval = self._dict:get(entry.skey)
        if sval == nil or string_byte(sval, 8) == 1 then
          self.lookup[ckey] = nil
          self.lookup_cold[ckey] = nil
          entry = nil
        else
          verified = true
          entry.check_at = now + self._alive_check_step
        end
      end
    end
    if entry then
      return entry, cached_warn_err, nil, nil, verified
    end
  end

  local pending_meta = self._pending_meta
  if pending_meta and pending_meta.retired then
    return nil, pending_meta.retired
  end
  if parent._deferred_count > 0 and self.typ ~= TYPE_GAUGE and is_non_yield_request_phase() then
    local item = parent._deferred[self.name .. "\0" .. ckey]
    if item then return nil, ERR_LOCK_TIMEOUT, ckey, item.label_suffix end
  end
  local label_suffix = format_label_suffix(self.label_names, label_values)
  if not self.is_error_metric and self._meta_synced == false then
    if self.typ ~= TYPE_GAUGE and can_defer_on_lock_timeout(ERR_LOCK_TIMEOUT) then
      local cur_meta = self._dict:get(store.kp .. "M" .. self.name)
      if pending_meta.previous ~= nil
          and (cur_meta or false) ~= pending_meta.previous
          and cur_meta ~= pending_meta.descriptor then
        pending_meta.retired = "Metric registration was superseded for " .. self.name
        return nil, pending_meta.retired
      end
      return nil, ERR_LOCK_TIMEOUT, ckey, label_suffix
    end
    local synced, meta_err = retry_metric_registration(self)
    if not synced then
      return nil, meta_err or ("Failed to sync metric metadata for " .. self.name),
        ckey, label_suffix
    end
  end

  if parent.on_full == "overflow" and self.label_count > 0
      and label_suffix == self._overflow_suffix then
    local ov, ov_err, ov_verified = get_live_overflow_entry(parent, self, now)
    if ov then
      cache_put_hot(self, ckey, ov)
      return ov, nil, nil, nil, ov_verified
    end
    return nil, ov_err, ckey, label_suffix
  end

  -- A full family can predate the switch to overflow. Give the reserved
  -- tuple the next available slot before admitting a new ordinary tuple.
  local ov_err
  if self.max_series and self._overflow_suffix and not self._overflow_entry then
    ov_err = ensure_overflow_entry(parent, self)
  end
  local sid, sid_bytes, store_err, revived = store:get_or_create(
    self.name, label_suffix, self.max_slot, self.exptime,
    ERR_MSG_LRU_EVICTION, self.max_series, self.typ ~= TYPE_GAUGE, false, self)
  if revived then
    invalidate_parent_lookups(parent)
  end

  if not sid then
    if not ov_err and parent.on_full == "overflow" and self.label_count > 0
        and is_capacity_error(store_err) then
      local ov, ov_verified
      ov, ov_err, ov_verified = get_live_overflow_entry(parent, self, ngx.now())
      if ov then
        parent:record_overflow(self.name, store_err)
        return ov, nil, nil, nil, ov_verified
      end
    end
    local err_out = can_defer_on_lock_timeout(ov_err) and ov_err or store_err
    return nil, err_out, ckey, label_suffix
  end

  -- get_or_create can yield while the layout changes in a peer worker.
  local shape_err = store:metric_layout_error(self.name, self)
  if shape_err then
    return nil, shape_err
  end

  local kp = store.kp
  now = ngx.now()
  entry = {
    sid = sid,
    sid_bytes = sid_bytes,
    vkey0 = kp .. "V" .. sid_bytes .. SLOT_BYTES[0],
    skey = kp .. "S" .. sid_bytes,
    check_at = now + self._alive_check_step,
    lease_until = (self.exptime and self.exptime > 0)
                  and (now + self.exptime) or 0,
    is_overflow = false,
  }

  cache_put_hot(self, ckey, entry)

  if store_err then
    return entry, store_err, nil, nil, true
  end
  return entry, nil, nil, nil, true
end

local function remove_pending(parent, item)
  parent._deferred[item.key] = nil
  parent._deferred_count = parent._deferred_count - 1
  parent._deferred_bytes = parent._deferred_bytes - item.bytes
end

local function pending_error(parent, reason, item)
  parent._deferred_dropped = parent._deferred_dropped + 1
  parent._observations_dropped = parent._observations_dropped + (item and item.observations or 1)
  parent:log_limited(item and "replay" or "admission", reason)
end

local function pending_live(parent, item)
  if item.expire_at and ngx.now() >= item.expire_at then return false end
  local live, err = parent.key_index:can_replay(item)
  if err then
    parent._history_lost = parent._history_lost + 1
    pending_error(parent, err, item)
  end
  return live
end

local function defer_series_slots(self, ckey, label_suffix, delta, slot)
  local parent = self.parent
  local key = self.name .. "\0" .. ckey
  local item = parent._deferred[key]
  if item and not pending_live(parent, item) then
    remove_pending(parent, item)
    item = nil
  end
  if not item then
    -- Charge for both strings and reserve all possible histogram slots.
    local bytes = #key + #label_suffix + 128 + 16 * (self.max_slot + 1)
    if parent._deferred_count >= parent.deferred_max_entries
        or parent._deferred_bytes + bytes > parent.deferred_max_bytes then
      return pending_error(parent, "Deferred series budget exhausted")
    end
    local revision = self._store:pending_revision()
    if not revision then return pending_error(parent, "Missing pending series revision") end
    item = {
      metric = self, key = key, label_suffix = label_suffix, bytes = bytes,
      revision = revision, declaring = self._pending_meta and self._pending_meta.descriptor,
      slots = {}, observations = 0,
    }
    parent._deferred[key] = item
    parent._deferred_count = parent._deferred_count + 1
    parent._deferred_bytes = parent._deferred_bytes + bytes
  end
  if self.exptime and self.exptime > 0 then item.expire_at = ngx.now() + self.exptime end
  item.observations = item.observations + 1
  local slots = item.slots
  slots[0] = (slots[0] or 0) + delta
  if slot then slots[slot] = (slots[slot] or 0) + 1 end
end

local function sync_unsynced_meta(self)
  if not self._has_unsynced_meta or is_non_yield_request_phase() then
    return
  end
  local still_unsynced = false
  for _, mname in ipairs(self.metric_order) do
    local m = self.registry[mname]
    local pending = m and m._pending_meta
    if pending and not pending.retired then
      local synced, meta_err = retry_metric_registration(m)
      if not synced then
        if meta_err == "no memory" and is_store_active(self) then
          self.dict:incr(self.error_metric_name, 1, 0)
        end
        still_unsynced = still_unsynced or not pending.retired
      end
    end
  end
  self._has_unsynced_meta = still_unsynced
end

local function bind_slots(c, item, sid, packed)
  for slot, step in pairs(item.slots) do
    c:incr_slot(sid, slot, step, packed)
  end
end

-- Return true only if the same item should stay queued for another sync.
local function replay_item(parent, item, batch)
  local m, c = item.metric, parent._counter
  local store = parent.key_index
  if not pending_live(parent, item) then return end
  if not m._meta_synced then
    if m._pending_meta.retired then pending_error(parent, m._pending_meta.retired, item) end
    return
  end
  local overflow = item.label_suffix == m._overflow_suffix
  local sid, packed, err
  if not overflow then
    sid, packed, err = store:get_or_create(m.name, item.label_suffix, m.max_slot,
      m.exptime, ERR_MSG_LRU_EVICTION, m.max_series, true, false, m, batch)
    overflow = not sid and m._overflow_suffix and is_capacity_error(err)
  end
  if overflow then
    local reason = err
    sid, packed, err = store:get_or_create(m.name, m._overflow_suffix, m.max_slot,
      nil, ERR_MSG_LRU_EVICTION, m.max_series, false, true, m, batch)
    if sid and reason then parent:record_overflow(m.name, reason) end
  end
  if not sid then
    -- A validated recovery copy permits the next timer to repair M.
    if err and string_find(err, "Missing shared metric metadata", 1, true)
        and m._descriptor and parent.dict:get(store.kp .. "G" .. m.name) == m._descriptor then
      return true
    end
    return pending_error(parent, err, item)
  end
  if err then parent:log_limited("replay", err) end
  if not overflow and m.exptime and m.exptime > 0 then
    c:touch_lease(sid, m.exptime, packed)
  end
  bind_slots(c, item, sid, packed)
end

-- Check identity, deadline, deletion history and layout after the last yield.
-- Never delete by label on cancellation: a peer may already own a new SID.
local function replay_batch(parent, items, first, last, batch)
  local start = ngx.now()
  for i = first, last do
    if ngx.update_time and i > first and (i - first) % 8 == 0 then
      ngx.update_time()
      if ngx.now() - start >= 0.002 then return i end
    end
    local item = items[i]
    if parent._deferred[item.key] == item and not replay_item(parent, item, batch) then
      remove_pending(parent, item)
    end
  end
  return last + 1
end

local function flush_deferred_inner(parent)
  sync_unsynced_meta(parent)
  if parent._deferred_count == 0 or not parent._counter then return end
  -- Snapshot references only. While waiting, del/reset can cancel an item
  -- and new observations can still coalesce into the bounded live queue.
  local items = {}
  for _, item in pairs(parent._deferred) do
    local pending = item.metric._pending_meta
    if not pending or pending.retired then items[#items + 1] = item end
  end
  local store = parent.key_index
  local can_yield = ngx.get_phase and can_yield_phases[ngx.get_phase()]
  for first = 1, #items, 32 do
    if first > 1 and (first - 1) % 256 == 0 and can_yield then ngx.sleep(0) end
    local last = first - 1
    for i = first, math_min(first + 31, #items) do
      local item = items[i]
      if parent._deferred[item.key] == item then
        local sid, packed = store:published_sid(item)
        if sid then
          if pending_live(parent, item) then bind_slots(parent._counter, item, sid, packed) end
          remove_pending(parent, item)
        else
          last = last + 1
          items[last] = item
        end
      end
    end
    local pos = first
    while pos <= last do
      local err
      pos, err = store:with_registration_batch(replay_batch, parent, items, pos, last)
      if not pos then
        parent._deferred_retries = parent._deferred_retries + 1
        parent:log_limited("retry", "Deferred registration will retry: ", err)
        return
      end
      if pos <= last and can_yield then ngx.sleep(0) end
    end
  end
end

local function flush_deferred_series(parent)
  check_del_ver(parent, ngx.now(), true)
  if is_non_yield_request_phase() then
    return
  end
  if parent.key_index.error_name_pending then
    parent.key_index:error_names()
  end
  local phase = ngx.get_phase and ngx.get_phase() or nil
  local now = ngx.now()
  local repair_at = parent._repair_at or 0
  if phase == "timer" and not parent._flushing_deferred
      and (now >= repair_at or repair_at - now > 5 + CLOCK_SKEW_EPS) then
    parent._repair_at = now + 5
    for _, m in pairs(parent.registry) do
      parent.key_index:repair_descriptor(m)
    end
  end
  if parent._flushing_deferred then
    if parent._flush_owner == coroutine.running() or not (phase and can_yield_phases[phase]) then
      return
    end
    for _ = 1, 5000 do
      if not parent._flushing_deferred then
        break
      end
      ngx.sleep(0.001)
    end
    if parent._flushing_deferred then
      return
    end
  end
  if not parent._has_unsynced_meta
      and parent._deferred_count == 0 then
    return
  end
  parent._flushing_deferred = true
  parent._flush_owner = coroutine.running()
  local ok, err = pcall(flush_deferred_inner, parent)
  parent._flush_owner = nil
  parent._flushing_deferred = false
  if not ok then
    parent:log_error("failed to flush deferred series: ", tostring(err))
  end
end

local function invalidate_removed_gauge_entry(self, entry)
  entry.check_at = 0
  if not check_del_ver(self.parent, ngx.now(), true) then
    self.lookup = {}
    self.lookup_cold = {}
    self.lookup_size = 0
  end
  return nil, "Gauge series was removed"
end

local function finish_gauge_write(self, num, werr, forced)
  if forced or werr then
    if (forced or werr == "no memory") and self._store.on_full_callback then
      pcall(self._store.on_full_callback, ERR_MSG_LRU_EVICTION)
    end
    self._log_error_kv(self.name, num, werr or ERR_MSG_LRU_EVICTION)
    return nil, werr or ERR_MSG_LRU_EVICTION
  end
  return true
end

-- Conditional writes (replace/incr without init) cannot recreate V after a
-- concurrent delete, so warm non-expiring gauge hits need only 1 shdict call.
-- An unverified cache hit seeing a missing S invalidates and retries once so
-- post-delete or post-eviction gauge writes recreate cleanly; missing V slots
-- with a live S recreate V and clean up if a delete races mid-call.
local function write_gauge(self, num, label_values, increment, retried)
  local entry, err, _, _, verified = resolve_series(self, label_values)
  if err then
    self._log_error(err)
    if not entry then
      return nil, err
    end
  end
  local dict = self._dict
  local write = increment and dict.incr or dict.replace
  if write then
    local ok, werr, forced = write(dict, entry.vkey0, num)
    if ok and not werr and not forced then
      return true
    end
    if werr ~= "not found" then
      return finish_gauge_write(self, num, werr, forced)
    end
  end
  if dict:get(entry.skey) == nil then
    invalidate_removed_gauge_entry(self, entry)
    if verified or retried then
      return nil, "Gauge series was removed"
    end
    return write_gauge(self, num, label_values, increment, true)
  end
  local ok, werr, forced
  if increment then
    ok, werr, forced = resty_counter_lib.safe_incr_slot(
      dict, entry.vkey0, num, dict.safe_add ~= nil)
  else
    local set = dict.safe_set or dict.set
    ok, werr, forced = set(dict, entry.vkey0, num)
  end
  if dict:get(entry.skey) == nil then
    dict:delete(entry.vkey0)
    return invalidate_removed_gauge_entry(self, entry)
  end
  return finish_gauge_write(
    self, num, not ok and not werr and ERR_MSG_LRU_EVICTION or werr, forced)
end

local function inc_gauge(self, value, label_values)
  local num = value == nil and 1 or tonumber(value)
  if not num or num ~= num then
    self._log_error_kv(self.name, value, "Invalid numeric value")
    return nil, "Invalid numeric value"
  end
  return write_gauge(self, num, label_values, true)
end

local function set_gauge(self, value, label_values)
  if value == nil then
    self._log_error("No value passed for " .. self.name)
    return nil, "Invalid numeric value"
  end
  local num = tonumber(value)
  if not num or num ~= num then
    self._log_error_kv(self.name, value, "Invalid numeric value")
    return nil, "Invalid numeric value"
  end
  return write_gauge(self, num, label_values, false)
end

local function record_delta(self, num, label_values, slot)
  local c = self._counter
  if not c then
    c = self.parent._counter
    if not c then
      self._log_error(ERR_MSG_COUNTER_NOT_INITIALIZED)
      return
    end
    self._counter = c
  end

  if self.is_error_metric and self.label_count == 0 then
    local _, err = build_worker_cache_key(self, label_values)
    if err then
      self._log_error(err)
      return
    end
    c:incr(self.name, num, self.exptime)
    return
  end

  local entry, err, ckey, label_suffix = resolve_series(self, label_values)
  if err then
    if not entry and ckey and can_defer_on_lock_timeout(err) then
      return defer_series_slots(self, ckey, label_suffix, num, slot)
    end
    self._log_error(err)
    if not entry then
      return
    end
  end

  if not entry.is_overflow and self.exptime and self.exptime > 0 then
    c:touch_lease(entry.sid, self.exptime, entry.sid_bytes)
  end

  local sid = entry.sid
  local sid_bytes = entry.sid_bytes
  c:incr_slot(sid, 0, num, sid_bytes)
  if slot then
    c:incr_slot(sid, slot, 1, sid_bytes)
  end
end

local function inc_counter(self, value, label_values)
  local num
  if value == nil then
    num = 1
  else
    num = to_finite_number(value)
    if not num then
      self._log_error_kv(self.name, value, "Invalid numeric value")
      return
    end
    if num < 0 then
      self._log_error_kv(self.name, num, "Value should not be negative")
      return
    end
  end

  return record_delta(self, num, label_values)
end

-- Single-bucket histogram observation: O(log B) binary search + 2 integer-keyed
-- slot increments (_sum and 1 discrete bucket).
local function observe_histogram(self, value, label_values)
  if value == nil then
    self._log_error("No value passed for " .. self.name)
    return
  end
  local num = to_finite_number(value)
  if not num then
    self._log_error_kv(self.name, value, "Invalid numeric value")
    return
  end

  local buckets = self.buckets
  local lo, hi = 1, self.bucket_count
  while lo <= hi do
    local mid = math_floor((lo + hi) * 0.5)
    if num <= buckets[mid] then
      hi = mid - 1
    else
      lo = mid + 1
    end
  end

  return record_delta(self, num, label_values, lo)
end

local function sync_before_delete(self)
  if self.typ ~= TYPE_GAUGE then
    if self.parent._counter then
      self.parent._counter:sync()
    end
    ngx.log(ngx.INFO, "waiting ", self.parent.sync_interval, "s for counter to sync")
    ngx.sleep(self.parent.sync_interval)
    if self.parent._counter then
      self.parent._counter:sync()
    end
  end
end

local function wait_after_delete(self)
  if self.typ ~= TYPE_GAUGE then
    ngx.sleep(DEL_VER_CHECK_INTERVAL + 0.005)
  end
end

local function del_metric_series(self, label_values)
  local ckey, err = build_worker_cache_key(self, label_values)
  if err then
    self._log_error(err)
    return
  end

  sync_before_delete(self)
  local parent = self.parent
  local dkey = self.name .. "\0" .. ckey
  local item = parent._deferred[dkey]
  if item then remove_pending(parent, item) end

  if self.is_error_metric and self.label_count == 0 then
    if self._store:ensure_namespace() then
      self._dict:delete(self.name)
    end
    invalidate_parent_lookups(self.parent)
    return
  end

  local label_suffix = format_label_suffix(self.label_names, label_values)
  local rerr = self._store:remove_series(
    self.name, label_suffix, ERR_MSG_LRU_EVICTION, true, self)
  if self._overflow_suffix and label_suffix == self._overflow_suffix then
    ensure_overflow_entry(self.parent, self)
  end
  invalidate_parent_lookups(self.parent)
  wait_after_delete(self)
  if rerr then
    self._log_error(rerr)
  end
end

local function reset_metric(self)
  sync_before_delete(self)
  for _, item in pairs(self.parent._deferred) do
    if item.metric == self then remove_pending(self.parent, item) end
  end

  if self.is_error_metric and self.label_count == 0 then
    if self._store:ensure_namespace() then
      self._dict:delete(self.name)
    end
    invalidate_parent_lookups(self.parent)
    return
  end

  local rerr = self._store:remove_metric(self.name, nil, nil, ERR_MSG_LRU_EVICTION, nil, self)
  if rerr then
    self._log_error(rerr)
  end
  if self.parent.on_full == "overflow" and self.label_count > 0 then
    ensure_overflow_entry(self.parent, self)
  end
  invalidate_parent_lookups(self.parent)
  wait_after_delete(self)
end

local function register(self, name, help, label_names, buckets, typ, exptime)
  if not self.initialized then
    ngx.log(ngx.ERR, "Prometheus module has not been initialized")
    return
  end

  local err = check_metric_and_label_names(name, label_names)
  if err then
    self:log_error(err)
    return
  end
  local clean_help, help_err = sanitize_help(help)
  if help_err then
    self:log_error(help_err)
    return
  end
  help = clean_help
  if exptime ~= nil then
    local exp_num = to_finite_number(exptime)
    if not exp_num or exp_num < 0 or exp_num > MAX_EXPTIME then
      self:log_error("Invalid exptime in " .. name)
      return
    end
    if exp_num > 0 and exp_num < 0.001 then
      exp_num = 0.001
    end
    exptime = exp_num
  end

  local gsub_a = ngx_re_gsub(name, "_bucket$", "", "jo")
  local gsub_b = ngx_re_gsub(gsub_a, "_count$", "", "jo")
  local name_maybe_histogram = ngx_re_gsub(gsub_b, "_sum$", "", "jo")

  if (typ ~= TYPE_HISTOGRAM and (
      self.registry[name] or self.registry[name_maybe_histogram]
    )) or
    (typ == TYPE_HISTOGRAM and (
      self.registry[name] or
      self.registry[name .. "_count"] or
      self.registry[name .. "_sum"] or
      self.registry[name .. "_bucket"]
    )) then
    self:log_error("Duplicate metric " .. name)
    return
  end

  local b_list, b_count, max_slot, le_suffixes
  if typ == TYPE_HISTOGRAM then
    local raw_buckets = buckets or DEFAULT_BUCKETS
    if type(raw_buckets) ~= "table" then
      self:log_error("Invalid bucket boundaries in " .. name)
      return
    end
    b_count = #raw_buckets
    if b_count > 254 then
      self:log_error("Invalid bucket count in " .. name)
      return
    end
    for k in pairs(raw_buckets) do
      if type(k) ~= "number" or k < 1 or k > b_count or k ~= math_floor(k) then
        self:log_error("Invalid bucket boundaries in " .. name)
        return
      end
    end
    b_list = {}
    local prev
    for i = 1, b_count do
      local b = raw_buckets[i]
      if type(b) ~= "number" or b ~= b or math_abs(b) == math_huge
          or (prev and b <= prev) then
        self:log_error("Invalid bucket boundaries in " .. name)
        return
      end
      b_list[i] = b
      prev = b
    end
    max_slot = b_count + 1
    le_suffixes = construct_le_suffixes(b_list)
  else
    max_slot = 0
  end

  local clean_labels
  if label_names ~= nil then
    clean_labels = {}
    for i = 1, #label_names do
      clean_labels[i] = label_names[i]
    end
  end

  local metric = {
    name = name,
    help = help,
    typ = typ,
    label_names = clean_labels,
    label_count = clean_labels and #clean_labels or 0,
    lookup = {},
    lookup_cold = {},
    lookup_size = 0,
    lookup_max_size = self.lookup_max_size_per_metric[name] or self.lookup_max_size,
    lookup_hits = 0, lookup_misses = 0, lookup_rotations = 0,
    parent = self,
    _log_error = function(...) self:log_error(...) end,
    _log_error_kv = function(...) self:log_error_kv(...) end,
    _store = self.key_index,
    _key_index = self.key_index,
    _dict = self.dict,
    reset = reset_metric,
    exptime = exptime,
    _alive_check_step = (exptime and exptime > 0) and math_min(exptime * 0.5, 2) or 2,
    max_slot = max_slot,
    max_series = self.max_series_per_metric,
    is_error_metric = (name == self.error_metric_name),
  }

  if typ < TYPE_HISTOGRAM then
    if typ == TYPE_GAUGE then
      metric.set = set_gauge
      metric.inc = inc_gauge
    else
      metric.inc = inc_counter
    end
    metric.del = del_metric_series
  else
    metric.observe = observe_histogram
    metric.buckets = b_list
    metric.bucket_count = b_count
    metric.le_suffixes = le_suffixes
    metric._bucket_layout = series_store_lib.pack_bucket_layout(le_suffixes)
  end

  if name ~= self.error_metric_name then
    local pending = {}
    local synced, _, meta_err =
      self.key_index:put_metric_meta(name, typ, help, le_suffixes, false, pending)
    metric._descriptor = synced and pending.descriptor or nil
    metric._meta_synced = (synced == true)
    if not synced then
      metric._pending_meta = pending
      if meta_err == "no memory" and is_store_active(self) then
        self.dict:incr(self.error_metric_name, 1, 0)
      end
      self._has_unsynced_meta = true
    end
  end

  if metric._meta_synced ~= false then
    ensure_overflow_entry(self, metric)
  end

  self.registry[name] = metric
  self.metric_order[#self.metric_order + 1] = name
  return metric
end

-- Initialize the Prometheus module (call once from init_worker_by_lua_block, or
-- init_by_lua_block + init_worker). When enabling metric TTLs (`exptime`) in
-- production, prefer >= 3600s (hourly scale, well above `sync_interval`).
local function size_option(name, value)
  local n = to_finite_number(value)
  if not n or n < 0 or n ~= math_floor(n) then
    error("expect " .. name .. " to be a non-negative integer", 3)
  end
  return n
end

function Prometheus.init(dict_name, options_or_prefix)
  if ngx.get_phase() ~= "init" and ngx.get_phase() ~= "init_worker" then
    error("Prometheus.init can only be called from " ..
      "init_by_lua_block or init_worker_by_lua_block", 2)
  end

  local self = setmetatable({}, mt)
  dict_name = dict_name or "prometheus_metrics"
  self.dict_name = dict_name
  self.dict = ngx.shared[dict_name]
  if self.dict == nil then
    error("Dictionary '" .. dict_name .. "' does not seem to exist. " ..
      "Please define the dictionary using `lua_shared_dict`.", 2)
  end

  self.lookup_max_size = DEFAULT_LOOKUP_MAX_SIZE
  self.lookup_max_size_per_metric = {}
  self.deferred_max_entries = 32768
  self.deferred_max_bytes = 32 * 1024 * 1024
  local watermark_free_ratio = nil
  local on_full_callback = nil
  if type(options_or_prefix) == "table" then
    self.prefix = options_or_prefix.prefix or ""
    self.error_metric_name = options_or_prefix.error_metric_name or
      DEFAULT_ERROR_METRIC_NAME
    if options_or_prefix.sync_interval ~= nil then
      local si = to_finite_number(options_or_prefix.sync_interval)
      if not si or si <= 0 then
        error("expect sync_interval to be a positive number", 2)
      end
      self.sync_interval = si
    else
      self.sync_interval = DEFAULT_SYNC_INTERVAL
    end
    if options_or_prefix.lookup_max_size ~= nil then
      self.lookup_max_size = size_option("lookup_max_size", options_or_prefix.lookup_max_size)
    end
    local sizes = options_or_prefix.lookup_max_size_per_metric
    if sizes ~= nil then
      if type(sizes) ~= "table" then error("expect lookup_max_size_per_metric to be a table", 2) end
      for name, size in pairs(sizes) do
        self.lookup_max_size_per_metric[name] = size_option("lookup_max_size_per_metric", size)
      end
    end
    for _, name in ipairs({"deferred_max_entries", "deferred_max_bytes"}) do
      if options_or_prefix[name] ~= nil then self[name] = size_option(name, options_or_prefix[name]) end
    end
    if options_or_prefix.remove_expired_keys_interval ~= nil then
      local interval = tonumber(options_or_prefix.remove_expired_keys_interval)
      if not interval or interval ~= interval or math_abs(interval) == math_huge then
        error("expect remove_expired_keys_interval to be a finite number", 2)
      end
      self.remove_expired_keys_interval =
        math_min(interval, MAX_REMOVE_EXPIRED_KEYS_INTERVAL)
    else
      self.remove_expired_keys_interval = MAX_REMOVE_EXPIRED_KEYS_INTERVAL
    end
    self.auto_flush_expired = options_or_prefix.auto_flush_expired ~= false
    self.on_full = options_or_prefix.on_full or "drop_new"
    if self.on_full ~= "drop_new" and self.on_full ~= "overflow" then
      error("Invalid on_full option '" .. tostring(self.on_full) ..
        "': expected 'drop_new' or 'overflow'", 2)
    end
    if options_or_prefix.max_series_per_metric ~= nil then
      local mspm = tonumber(options_or_prefix.max_series_per_metric)
      if not mspm or mspm ~= mspm or mspm < 1 or mspm == math_huge then
        error("expect max_series_per_metric to be a positive number >= 1", 2)
      end
      self.max_series_per_metric = math_floor(mspm)
    end
    watermark_free_ratio = options_or_prefix.watermark_free_ratio
    on_full_callback = options_or_prefix.on_full_callback
  else
    self.prefix = options_or_prefix or ""
    self.error_metric_name = DEFAULT_ERROR_METRIC_NAME
    self.sync_interval = DEFAULT_SYNC_INTERVAL
    self.remove_expired_keys_interval = MAX_REMOVE_EXPIRED_KEYS_INTERVAL
    self.auto_flush_expired = true
    self.on_full = "drop_new"
  end

  if type(self.prefix) ~= "string"
      or (self.prefix ~= "" and not self.prefix:match("^[a-zA-Z_:][a-zA-Z0-9_:]*$")) then
    error("Invalid prefix option: must be a valid Prometheus metric name prefix string", 2)
  end
  local em_err = check_metric_and_label_names(self.error_metric_name)
  if em_err then
    error("Invalid error_metric_name: " .. em_err, 2)
  end
  if on_full_callback ~= nil and type(on_full_callback) ~= "function" then
    error("expect on_full_callback to be a function", 2)
  end

  self.registry = {}
  self.metric_order = {}
  self._deferred = {}
  self._deferred_count, self._deferred_bytes = 0, 0
  self._deferred_retries, self._deferred_dropped, self._history_lost = 0, 0, 0
  self._observations_dropped = 0
  self._next_log = {}
  self.key_index = series_store_lib.new(
    self.dict, KEY_INDEX_PREFIX,
    self.remove_expired_keys_interval, self.auto_flush_expired,
    watermark_free_ratio, on_full_callback,
    self.error_metric_name, ERR_MSG_LRU_EVICTION)
  self._seen_del_ver = self.dict:get(self.key_index.del_ver_key) or 0
  self._del_ver_step = math_min(DEL_VER_CHECK_INTERVAL, self.sync_interval * 0.5)
  self._del_ver_check_at = (ngx.now and ngx.now() or 0) + self._del_ver_step

  self.initialized = true

  self:counter(self.error_metric_name, "Number of nginx-lua-prometheus errors")
  self.dict:incr(self.error_metric_name, 0, 0)
  self.key_index:error_names()

  if ngx.get_phase() == "init_worker" then
    self:init_worker(self.sync_interval)
  end
  return self
end

function Prometheus:init_worker(sync_interval)
  if ngx.get_phase() ~= "init_worker" then
    error("Prometheus:init_worker can only be called in " ..
      "init_worker_by_lua_block", 2)
  end
  if self._counter then
    ngx.log(ngx.WARN, "init_worker() has been called twice. " ..
      "Please do not explicitly call init_worker. " ..
      "Instead, call Prometheus:init() in the init_worker_by_lua_block")
    return
  end
  if sync_interval ~= nil then
    local si = to_finite_number(sync_interval)
    if not si or si <= 0 then
      error("expect sync_interval to be a positive number", 2)
    end
    self.sync_interval = si
  else
    self.sync_interval = self.sync_interval or DEFAULT_SYNC_INTERVAL
  end
  self._del_ver_step = math_min(DEL_VER_CHECK_INTERVAL, self.sync_interval * 0.5)
  self._del_ver_check_at = (ngx.now and ngx.now() or 0) + self._del_ver_step
  local counter_instance, err = resty_counter_lib.new(
    self.dict_name, self.sync_interval, self.error_metric_name,
    self.key_index.kp, self.dict.safe_add ~= nil, self.key_index)
  if err then
    error(err, 2)
  end
  self._counter = counter_instance
  counter_instance:set_presync_hook(self, flush_deferred_series)
  counter_instance:set_on_full_callback(
    self, self.key_index.on_full_callback, ERR_MSG_LRU_EVICTION)
  self.key_index:start_timer()
end

-- Register a counter. Omit `exptime` or pass `0` to disable TTL expiration; in
-- production, set `exptime >= 3600` (seconds, well above `sync_interval`).
function Prometheus:counter(name, help, label_names, exptime)
  return register(self, name, help, label_names, nil, TYPE_COUNTER, exptime)
end

-- Register a gauge. Omit `exptime` or pass `0` to disable TTL expiration; in
-- production, set `exptime >= 3600` (seconds).
function Prometheus:gauge(name, help, label_names, exptime)
  return register(self, name, help, label_names, nil, TYPE_GAUGE, exptime)
end

-- Register a histogram (`buckets` supports `0..254` finite boundaries; `{}`
-- emits `+Inf`, `_count`, and `_sum`). Omit `exptime` or pass `0` to disable
-- TTL expiration; in production, set `exptime >= 3600` (seconds, well above
-- `sync_interval`).
function Prometheus:histogram(name, help, label_names, buckets, exptime)
  return register(self, name, help, label_names, buckets, TYPE_HISTOGRAM, exptime)
end

local yield
do
  local counter = 0
  yield = function()
    if not can_yield_phases[ngx.get_phase()] then
      return
    end
    counter = counter + 1
    if counter >= YIELD_ITERATIONS then
      counter = 0
      ngx.sleep(0)
    end
  end
end

local function error_metric_full_name(name, labels)
  if type(labels) ~= "table" then
    return nil, "error_metric_labels must be a table"
  end
  local names = {}
  for key, value in pairs(labels) do
    if type(key) ~= "string" then
      return nil, "error_metric_labels keys must be strings"
    end
    local typ = type(value)
    if typ ~= "string" and typ ~= "number" and typ ~= "boolean" then
      return nil, "invalid error metric label value for " .. key
    end
    names[#names + 1] = key
  end
  if #names == 0 then
    return name
  end
  local err = check_metric_and_label_names(name, names)
  if err then
    return nil, err
  end
  table_sort(names)
  local values = {}
  for i, key in ipairs(names) do
    values[i] = labels[key]
  end
  return full_metric_name(name, names, values)
end

local function compile_label_filter(filter)
  if type(filter) ~= "table" or type(filter.name) ~= "string" then
    return nil, "label_filter must specify a label name"
  end
  local value_type = type(filter.value)
  if value_type ~= "string" and value_type ~= "number" and value_type ~= "boolean" then
    return nil, "label_filter value must be a string, number, or boolean"
  end
  local err = check_metric_and_label_names("label_filter", {filter.name})
  if err then
    return nil, err
  end
  local label = filter.name .. '="'
  return {
    name = filter.name,
    first = "{" .. label,
    next = "," .. label,
    expected = full_metric_name("", {filter.name}, {filter.value}):sub(2, -2),
  }
end

-- Exact field-boundary filter matching v1.3.0: keeps samples that carry the
-- requested label value OR do not carry the filtered label name at all.
local function matches_label_filter(key, filter)
  if not key:find(filter.first, 1, true) and not key:find(filter.next, 1, true) then
    return true
  end

  local brace = key:find("{", 1, true)
  if not brace then
    return true
  end
  local start = brace + 1
  while true do
    local value_open = key:find('="', start, true)
    if not value_open then
      return true
    end
    if key:sub(start, value_open - 1) == filter.name then
      return key:sub(start, start + #filter.expected - 1) == filter.expected
    end

    local close = key:find('["\\]', value_open + 2)
    while close and key:sub(close, close) == "\\" do
      close = key:find('["\\]', close + 2)
    end
    if not close or key:sub(close + 1, close + 1) ~= "," then
      return true
    end
    start = close + 2
  end
end

local function format_sample_value(val)
  return val ~= val and "NaN"
    or val == math_huge and "+Inf"
    or val == -math_huge and "-Inf"
    or tostring(val)
end

local cum_scratch = {}

local function emit_metric_family(self, m, series_list, output, out_n)
  local dict = self.dict
  local kp = self.key_index.kp
  local full_mname = self.prefix .. m.name
  local header_emitted = false

  if m.typ == TYPE_HISTOGRAM then
    local b_count = m.bucket_count
    local le_suffixes = m.le_suffixes
    if b_count == nil or b_count < 0 or (b_count > 0 and not le_suffixes) then
      return out_n
    end
    for i = 1, #series_list do
      yield()
      local item = series_list[i]
      local vprefix = kp .. "V" .. item.sid_bytes
      local cum = 0
      for b = 1, b_count + 1 do
        local cnt, berr = dict:get(vprefix .. SLOT_BYTES[b])
        if cnt then
          cum = cum + cnt
        elseif type(berr) == "string" then
          self:log_error("Error getting '", m.name .. item.lsuf, "': ", berr)
        end
        cum_scratch[b] = cum
      end

      if cum > 0 then
        local lsuf = item.lsuf
        local sum_val, serr = dict:get(vprefix .. SLOT_BYTES[0])
        if dict:get(kp .. "S" .. item.sid_bytes) ~= nil then
          if sum_val == nil and type(serr) == "string" then
            self:log_error("Error getting '", m.name .. "_sum" .. lsuf, "': ", serr)
          end
          if not header_emitted then
            if m.help then
              out_n = out_n + 1
              output[out_n] = "# HELP " .. full_mname .. " " .. m.help .. "\n"
            end
            out_n = out_n + 1
            output[out_n] = "# TYPE " .. full_mname .. " histogram\n"
            header_emitted = true
          end

          local bpref
          if lsuf == "" or lsuf == "{}" then
            bpref = full_mname .. "_bucket{"
          else
            bpref = full_mname .. "_bucket" .. string_sub(lsuf, 1, -2) .. ","
          end

          for b = 1, b_count do
            out_n = out_n + 1
            output[out_n] = bpref .. le_suffixes[b] .. " "
                            .. tostring(cum_scratch[b]) .. "\n"
          end
          out_n = out_n + 1
          output[out_n] = bpref .. 'le="+Inf"} ' .. tostring(cum) .. "\n"
          out_n = out_n + 1
          output[out_n] = full_mname .. "_count" .. lsuf .. " "
                          .. tostring(cum) .. "\n"
          out_n = out_n + 1
          output[out_n] = full_mname .. "_sum" .. lsuf .. " "
                          .. format_sample_value(sum_val or 0) .. "\n"
        end
      end
    end
  else
    local typ_str = TYPE_LITERAL[m.typ]
    for i = 1, #series_list do
      yield()
      local item = series_list[i]
      local val, gerr = dict:get(kp .. "V" .. item.sid_bytes .. SLOT_BYTES[0])
      if val ~= nil then
        if dict:get(kp .. "S" .. item.sid_bytes) ~= nil then
          if not header_emitted then
            if m.help then
              out_n = out_n + 1
              output[out_n] = "# HELP " .. full_mname .. " " .. m.help .. "\n"
            end
            if typ_str then
              out_n = out_n + 1
              output[out_n] = "# TYPE " .. full_mname .. " " .. typ_str .. "\n"
            end
            header_emitted = true
          end

          out_n = out_n + 1
          output[out_n] = full_mname .. item.lsuf .. " " .. format_sample_value(val) .. "\n"
        end
      elseif type(gerr) == "string" then
        self:log_error("Error getting '", m.name .. item.lsuf, "': ", gerr)
      end
    end
  end

  return out_n
end

-- Renders Prometheus exposition text without global table.sort() or PCRE regex.
-- Supports optional `options` ({ label_filter, error_metric_labels }).
function Prometheus:metric_data(options)
  if not self.initialized then
    ngx.log(ngx.ERR, "Prometheus module has not been initialized")
    return
  end

  local error_name = self.error_metric_name
  if type(options) == "table" and options.error_metric_labels ~= nil then
    local name, err = error_metric_full_name(error_name, options.error_metric_labels)
    if err then
      self:log_error(err)
    else
      error_name = name
    end
  end

  local label_filter
  if type(options) == "table" and options.label_filter ~= nil then
    local err
    label_filter, err = compile_label_filter(options.label_filter)
    if err then
      self:log_error(err)
    end
  end

  if self._counter then
    self._counter:sync()
  end

  local dict = self.dict
  local store = self.key_index
  local kp = store.kp
  local encode_u48 = resty_counter_lib.encode_u48
  local unpack_srecord = series_store_lib.unpack_srecord

  if not self._flushing_deferred then
    sync_unsynced_meta(self)
  end

  local max_pos = store:get_max_pos()
  local grouped = {}
  local grouped_idx_by_lsuf = {}
  local grouped_max_slot = {}
  local peer_names = nil
  local seen_sid = {}

  for pos = 1, max_pos do
    yield()
    local sid = dict:get(kp .. "P" .. encode_u48(pos))
    if sid and not seen_sid[sid] then
      seen_sid[sid] = true
      local sid_bytes = encode_u48(sid)
      local sval = dict:get(kp .. "S" .. sid_bytes)
      if sval then
        local rpos, max_slot, has_exp, mname, lsuf = unpack_srecord(sval)
        if rpos and mname ~= self.error_metric_name then
          if not has_exp or dict:get(kp .. "L" .. sid_bytes) ~= nil then
            if not label_filter or matches_label_filter(lsuf, label_filter) then
              local list = grouped[mname]
              local idx_map = grouped_idx_by_lsuf[mname]
              if not list then
                list = {}
                idx_map = {}
                grouped[mname] = list
                grouped_idx_by_lsuf[mname] = idx_map
                grouped_max_slot[mname] = max_slot
                if not self.registry[mname] then
                  if not peer_names then
                    peer_names = {}
                  end
                  peer_names[#peer_names + 1] = mname
                end
              elseif max_slot > (grouped_max_slot[mname] or 0) then
                grouped_max_slot[mname] = max_slot
              end
              local existing_idx = idx_map[lsuf]
              if not existing_idx then
                local new_idx = #list + 1
                idx_map[lsuf] = new_idx
                list[new_idx] = { sid = sid, sid_bytes = sid_bytes, lsuf = lsuf }
              else
                local prev = list[existing_idx]
                local dkey = kp .. "D" .. mname .. "\0" .. lsuf
                local canonical = (#dkey <= 65535) and dict:get(dkey) or nil
                if canonical == sid or (canonical ~= prev.sid and sid > prev.sid) then
                  list[existing_idx] = { sid = sid, sid_bytes = sid_bytes, lsuf = lsuf }
                end
              end
            end
          end
        end
      end
    end
  end

  local output = {}
  local out_n = 0
  local prefix = self.prefix

  for _, mname in ipairs(self.metric_order) do
    if mname ~= self.error_metric_name then
      local series_list = grouped[mname]
      local m = self.registry[mname]
      if series_list and m then
        local meta = store:get_metric_meta(mname)
        if meta then
          out_n = emit_metric_family(self, meta, series_list, output, out_n)
        else
          self:log_limited("metadata", "Missing shared metric metadata for ", mname)
        end
      end
    end
  end

  -- Emit metric families registered only by peer Prometheus instances sharing dict
  if peer_names then
    for i = 1, #peer_names do
      local mname = peer_names[i]
      local meta = store:get_metric_meta(mname)
      if meta then
        out_n = emit_metric_family(self, meta, grouped[mname], output, out_n)
      elseif (grouped_max_slot[mname] or 0) > 0 then
        self:log_error("Missing histogram metadata for peer metric '", mname, "'")
      else
        out_n = emit_metric_family(
          self, { name = mname, typ = nil, help = nil }, grouped[mname], output, out_n)
      end
    end
  end

  -- A peer's built-in error is a bare sample in the reader's namespace.
  -- An ordinary metric with the same series name already occupies that sample.
  for name in store:error_names():gmatch("[^\n]+") do
    if name ~= self.error_metric_name then
      local indices = grouped_idx_by_lsuf[name]
      local stem = name:match("^(.*)_count$") or name:match("^(.*)_sum$")
      local hist = stem and grouped_idx_by_lsuf[stem]
      local collision = indices and (indices[""] or indices["{}"])
      if hist and (hist[""] or hist["{}"]) then
        local meta = store:get_metric_meta(stem)
        collision = collision or (meta and meta.typ == TYPE_HISTOGRAM)
      end
      if not collision then
        local value = dict:get(name)
        if value ~= nil then
          out_n = out_n + 1
          output[out_n] = prefix .. name .. " " .. tostring(value) .. "\n"
        end
      end
    end
  end

  -- Emit the built-in error metric last so any read errors encountered during
  -- this scrape are reflected in the same exposition snapshot.
  if not label_filter or matches_label_filter(error_name, label_filter) then
    local err_val, gerr = dict:get(self.error_metric_name)
    if err_val ~= nil then
      local em = self.registry[self.error_metric_name]
      if em then
        if em.help then
          out_n = out_n + 1
          output[out_n] = "# HELP " .. prefix .. self.error_metric_name
                          .. " " .. em.help .. "\n"
        end
        out_n = out_n + 1
        output[out_n] = "# TYPE " .. prefix .. self.error_metric_name .. " counter\n"
      end
      out_n = out_n + 1
      output[out_n] = prefix .. error_name .. " " .. tostring(err_val) .. "\n"
    elseif type(gerr) == "string" then
      self:log_error("Error getting '", self.error_metric_name, "': ", gerr)
    end
  end

  return output
end

function Prometheus:collect(options)
  ngx.header.content_type = "text/plain"
  ngx.print(self:metric_data(options))
end

function Prometheus:record_overflow(metric_name, reason)
  -- The configured watermark and cardinality cap are expected admission limits.
  if reason ~= "metric_max_series_exceeded" and reason ~= ERR_MSG_LRU_EVICTION then
    ngx.log(ngx.ERR, "Sending metric ", metric_name, " to __overflow__: ", reason)
  end
  if not is_store_active(self) then
    return
  end
  if self._counter then
    self._counter:incr(self.error_metric_name, 1)
  else
    self.dict:incr(self.error_metric_name, 1, 0)
  end
end

function Prometheus:stats()
  local stats = self.key_index:stats()
  stats.pending = {
    entries = self._deferred_count, bytes = self._deferred_bytes,
    retries = self._deferred_retries, dropped = self._deferred_dropped,
    history_lost = self._history_lost, dropped_observations = self._observations_dropped,
  }
  stats.lookup = {}
  for name, m in pairs(self.registry) do
    stats.lookup[name] = {hits = m.lookup_hits, misses = m.lookup_misses, rotations = m.lookup_rotations}
  end
  return stats
end

function Prometheus:log_limited(kind, ...)
  local now = ngx.now()
  local next_at = self._next_log[kind] or 0
  if now >= next_at or next_at - now > 5 + CLOCK_SKEW_EPS then
    self._next_log[kind] = now + 5
    ngx.log(ngx.ERR, ...)
  end
  if is_store_active(self) then
    self.dict:incr(self.error_metric_name, 1, 0)
  end
end

function Prometheus:log_error(...)
  ngx.log(ngx.ERR, ...)
  if is_store_active(self) then
    self.dict:incr(self.error_metric_name, 1, 0)
  end
end

function Prometheus:log_error_kv(key, value, err)
  self:log_error(
    "Error while setting '", key, "' to '", value, "': '", err, "'")
end

return Prometheus
