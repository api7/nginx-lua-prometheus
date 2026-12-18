local ngx_shared = ngx.shared
local pairs = pairs
local ngx = ngx
local error = error
local pcall = pcall
local setmetatable = setmetatable
local tonumber = tonumber
local math_floor = math.floor
local math_huge = math.huge
local string_byte = string.byte
local string_char = string.char
local string_sub = string.sub

local clear_tab
do
  local ok
  ok, clear_tab = pcall(require, "table.clear")
  if not ok then
    clear_tab = function(tab)
      for k in pairs(tab) do
        tab[k] = nil
      end
    end
  end
end

-- Pre-computed 1-byte strings for slot indices 0..255 to avoid allocations.
local SLOT_BYTES = {}
for i = 0, 255 do
  SLOT_BYTES[i] = string_char(i)
end

local function encode_u48(n)
  local b6 = n % 256
  n = math_floor((n - b6) / 256)
  local b5 = n % 256
  n = math_floor((n - b5) / 256)
  local b4 = n % 256
  n = math_floor((n - b4) / 256)
  local b3 = n % 256
  n = math_floor((n - b3) / 256)
  local b2 = n % 256
  local b1 = math_floor((n - b2) / 256) % 256
  return string_char(b1, b2, b3, b4, b5, b6)
end

local _M = {
  _VERSION = "2.0.0",
  encode_u48 = encode_u48,
  SLOT_BYTES = SLOT_BYTES,
}
local mt = { __index = _M }

-- Worker-local state keyed by shdict_name
local state_by_dict = {}
local timer_started = {}

local alive_sids = {}

local function cache_sid_bytes(st, sid, sb)
  local cache = st.sid_bytes_cache
  local existing = cache[sid]
  if existing then
    return existing
  end
  sb = sb or encode_u48(sid)
  cache[sid] = sb
  st.sid_cache_count = st.sid_cache_count + 1
  return sb
end

local function safe_incr_slot(dict, key, step, safe_write)
  if not safe_write or not dict.safe_add then
    return dict:incr(key, step, 0)
  end
  local newval, err, forcible = dict:incr(key, step)
  if newval then
    return newval, nil, forcible
  end
  if err ~= "not found" then
    return nil, err, false
  end
  local aok, aerr, aforcible = dict:safe_add(key, step)
  if aok then
    return step, nil, aforcible
  end
  if aerr == "exists" then
    local v2, err2, f2 = dict:incr(key, step)
    return v2, err2, f2
  end
  return nil, aerr, false
end

_M.safe_incr_slot = safe_incr_slot

local function lease_is_live(dict, kp, sb, exptime)
  local skey = kp .. "S" .. sb
  local sval = dict:get(skey)
  if sval == nil or string_byte(sval, 8) ~= 1 then
    return sval ~= nil
  end
  local lkey = kp .. "L" .. sb
  local lease_err
  if dict:get(lkey) ~= nil then
    if not exptime then
      return true
    end
    local renewed, err = dict:expire(lkey, exptime)
    if renewed then
      return true
    elseif err ~= "not found" then
      if dict:get(lkey) ~= nil then
        return true, err
      end
      lease_err = err
    end
  end
  -- A peer can upgrade this SID to permanent between reading S and L.
  sval = dict:get(skey)
  return sval ~= nil and string_byte(sval, 8) ~= 1, lease_err
end

local function sid_is_live(dict, kp, sid, sb)
  if alive_sids[sid] == nil then
    alive_sids[sid] = lease_is_live(dict, kp, sb)
  end
  return alive_sids[sid]
end

local function reserve_slot(dict, key, skey)
  if dict:get(key) ~= nil then
    return true
  end
  local ok, err = dict:safe_add(key, 0)
  if not ok then
    return err == "exists", err
  end
  -- A deletion may have finished before safe_add. SIDs are never reused.
  if dict:get(skey) == nil then
    dict:delete(key)
    return false
  end
  return true
end

local function flush_increments(self)
  local dict = self.dict
  local st = self.state
  local kp = st.kp or "\255"
  local safe_write = st.safe_write
  local ok = true
  local saw_full = false
  local _, err, forcible

  clear_tab(alive_sids)

  -- 1. Extend live series leases in place. Note: expired series revival and
  --    slot clearing happen synchronously in resolve_series BEFORE buffering
  --    new increments, so sync() never wipes slots of an active batch.
  local leases = self.leases
  for sid, exptime in pairs(leases) do
    local sb = cache_sid_bytes(st, sid, nil)
    local alive, lease_err = lease_is_live(dict, kp, sb, exptime)
    if lease_err then
      ngx.log(ngx.ERR, "error renewing lease in shdict: ", lease_err)
      ok = false
    end
    alive_sids[sid] = alive
  end
  clear_tab(leases)

  -- 2. Flush packed integer-keyed slot increments (zero table alloc per window).
  local slot_incs = self.slot_increments
  -- Histogram sums cover every observed bucket in this batch. Reserve only
  -- its touched slots before changing any value, including an overflow sum
  -- that has never been written. A failed reservation drops this SID's batch.
  if st.has_histogram_deltas and dict.safe_add then
    for packed in pairs(slot_incs) do
      local slot = packed % 256
      if slot > 0 then
        local sid = math_floor((packed - slot) / 256)
        local sb = cache_sid_bytes(st, sid, nil)
        if sid_is_live(dict, kp, sid, sb) then
          local vprefix = kp .. "V" .. sb
          local skey = kp .. "S" .. sb
          local ready, reserve_err = reserve_slot(dict, vprefix .. SLOT_BYTES[0], skey)
          if ready then
            ready, reserve_err = reserve_slot(dict, vprefix .. SLOT_BYTES[slot], skey)
          end
          if not ready then
            alive_sids[sid] = false
            if reserve_err then
              ngx.log(ngx.ERR, "error reserving histogram slot in shdict: sid=", sid,
                ", err: ", reserve_err)
              ok = false
              saw_full = saw_full or reserve_err == "no memory"
            end
          end
        end
      end
    end
  end
  st.has_histogram_deltas = nil

  for packed, step in pairs(slot_incs) do
    local slot = packed % 256
    local sid = math_floor((packed - slot) / 256)
    local sb = cache_sid_bytes(st, sid, nil)
    if sid_is_live(dict, kp, sid, sb) then
      local vkey = kp .. "V" .. sb .. SLOT_BYTES[slot]
      _, err, forcible = safe_incr_slot(dict, vkey, step, safe_write)
      if dict:get(kp .. "S" .. sb) == nil then
        dict:delete(vkey)
        alive_sids[sid] = false
      else
        if forcible then
          ngx.log(ngx.ERR, "increasing slot counter in shdict: lru eviction: sid=", sid)
          ok = false
          saw_full = true
        end
        if err then
          ngx.log(ngx.ERR, "error increasing slot counter in shdict: sid=", sid,
            ", err: ", err)
          ok = false
          if err == "no memory" then
            saw_full = true
          end
        end
      end
    end
  end
  clear_tab(slot_incs)
  clear_tab(alive_sids)

  if st.sid_cache_count > 32768 then
    clear_tab(st.sid_bytes_cache)
    st.sid_cache_count = 0
  end

  -- 3. Backward-compatible raw string-keyed increments.
  local str_incs = self.increments
  for k, value in pairs(str_incs) do
    if k == self.error_metric_name or (st.error_metrics and st.error_metrics[k]) then
      _, err, forcible = dict:incr(k, value.v, 0)
    else
      _, err, forcible = safe_incr_slot(dict, k, value.v, safe_write)
    end
    if forcible then
      ngx.log(ngx.ERR, "increasing counter in shdict: lru eviction: key=", k)
      ok = false
      saw_full = true
    end
    if err then
      ngx.log(ngx.ERR, "error increasing counter in shdict key: ", k, ", err: ", err)
      ok = false
      if err == "no memory" then
        saw_full = true
      end
    end
    if value.t then
      local eok, eerr = dict:expire(k, value.t)
      if not eok and eerr ~= "not found" then
        ngx.log(ngx.ERR, "error setting expiration in shdict key: ", k, ", err: ", eerr)
        ok = false
      end
    end
  end
  clear_tab(str_incs)

  if ok == false and self.error_metric_name then
    dict:incr(self.error_metric_name, 1, 0)
  end
  if saw_full and st.on_full_callbacks then
    for _, cb_entry in pairs(st.on_full_callbacks) do
      pcall(cb_entry.fn, cb_entry.msg)
    end
  end

  return ok
end

local function ensure_active_namespace(self)
  local st = self.state
  if st.retired then
    clear_tab(self.slot_increments)
    clear_tab(self.increments)
    clear_tab(self.leases)
    return false
  end
  local ns_ok = true
  if st.store then
    ns_ok = st.store:ensure_namespace()
  elseif st.namespace_key then
    ns_ok = (self.dict:get(st.namespace_key) == st.kp)
  end
  if not ns_ok then
    clear_tab(self.slot_increments)
    clear_tab(self.increments)
    clear_tab(self.leases)
    st.retired = true
    ngx.log(ngx.ERR, "metrics namespace lost; restart workers with a fresh shared dictionary")
    return false
  end
  return true
end

local function sync(_, self)
  if not ensure_active_namespace(self) then
    return false
  end
  local st = self.state
  local dict = self.dict
  -- Keep shared control counters warm in the shdict LRU queue.
  local cp = st.ctl_prefix
  dict:get(cp .. "v2_namespace_checkpoint")
  dict:get(st.kp .. "N")
  dict:get(cp .. "schema_ver")
  dict:get(cp .. "v2_next_sid")
  dict:get(cp .. "v2_max_pos")
  dict:get(cp .. "v2_free_top")
  dict:get(cp .. "v2_active_series")
  dict:get(cp .. "v2_has_expiring")
  dict:get(cp .. "v2_del_ver")
  dict:get(cp .. "v2_reclaim_cur")

  -- Deferred registrations can yield waiting for the index lock. Publish
  -- pending live SIDs first, then flush the deltas produced by replay.
  local ok = flush_increments(self)
  if st.presync_hooks then
    for owner, fn in pairs(st.presync_hooks) do
      fn(owner)
    end
    if not ensure_active_namespace(self) then
      return false
    end
    if next(self.slot_increments) or next(self.increments) or next(self.leases) then
      return flush_increments(self) and ok
    end
  end
  return ok
end

function _M.new(shdict_name, sync_interval, error_metric_name, kp, safe_write, store)
  local id = ngx.worker.id()
  local cur_dict = ngx_shared[shdict_name]
  if not cur_dict then
    error("shared dict \"" .. (shdict_name or "nil") .. "\" not defined", 2)
  end

  local st = state_by_dict[shdict_name]
  if not st or st.dict ~= cur_dict or (kp and st.kp ~= kp) then
    local eff_kp = kp or "\255"
    st = {
      dict = cur_dict,
      kp = eff_kp,
      safe_write = (safe_write ~= false),
      store = store,
      namespace_key = store and store.namespace_key,
      ctl_prefix = store and store.prefix or (eff_kp == "\255") and "__ngx_prom__"
        or (eff_kp == "\0\255" and "" or string_sub(eff_kp, 1, -2)),
      increments = {},
      slot_increments = {},
      leases = {},
      sid_bytes_cache = {},
      sid_cache_count = 0,
      error_metrics = {},
      presync_hooks = setmetatable({}, { __mode = "k" }),
    }
    state_by_dict[shdict_name] = st
    timer_started[shdict_name] = nil
  elseif safe_write then
    st.safe_write = true
  end
  if store and not st.store then
    st.store = store
    st.namespace_key = st.namespace_key or store.namespace_key
  end
  if error_metric_name then
    st.error_metrics[error_metric_name] = true
  end

  local self = setmetatable({
    dict = cur_dict,
    state = st,
    increments = st.increments,
    slot_increments = st.slot_increments,
    leases = st.leases,
    sid_bytes_cache = st.sid_bytes_cache,
    error_metric_name = error_metric_name,
  }, mt)

  if sync_interval then
    sync_interval = tonumber(sync_interval)
    if not sync_interval or sync_interval ~= sync_interval
        or sync_interval <= 0 or sync_interval == math_huge then
      error("expect sync_interval to be a positive number", 2)
    end
    if not timer_started[shdict_name] then
      ngx.log(ngx.DEBUG, "start timer for shdict ", shdict_name, " on worker ", id)
      local ok, err = ngx.timer.every(sync_interval, sync, self)
      if ok then
        timer_started[shdict_name] = true
        st.sync_interval = sync_interval
      else
        ngx.log(ngx.ERR, "failed to start counter sync timer: ", err)
      end
    end
  end

  return self
end

function _M:sync()
  return sync(false, self)
end

function _M:set_presync_hook(owner, fn)
  if not self.state.presync_hooks then
    self.state.presync_hooks = setmetatable({}, { __mode = "k" })
  end
  self.state.presync_hooks[owner] = fn
end

function _M:set_on_full_callback(owner, fn, msg)
  if not fn then
    return
  end
  if not self.state.on_full_callbacks then
    self.state.on_full_callbacks = setmetatable({}, { __mode = "k" })
  end
  self.state.on_full_callbacks[owner] = { fn = fn, msg = msg }
end

function _M:incr_slot(sid, slot, step, sid_bytes)
  step = step or 1
  if sid_bytes then
    cache_sid_bytes(self.state, sid, sid_bytes)
  end
  local packed = sid * 256 + slot
  local cur = self.slot_increments[packed]
  if cur then
    self.slot_increments[packed] = cur + step
  else
    self.slot_increments[packed] = step
    if slot > 0 then
      self.state.has_histogram_deltas = true
    end
  end
  return true
end

function _M:touch_lease(sid, exptime, sid_bytes)
  if exptime and exptime > 0 and exptime < 0.001 then
    exptime = 0.001
  end
  if sid_bytes then
    cache_sid_bytes(self.state, sid, sid_bytes)
  end
  self.leases[sid] = exptime
end

function _M:discard_sid(sid, max_slot)
  local base = sid * 256
  for s = 0, (max_slot or 0) do
    self.slot_increments[base + s] = nil
  end
  self.leases[sid] = nil
end

function _M:incr(key, step, exptime)
  step = step or 1
  if exptime and exptime > 0 and exptime < 0.001 then
    exptime = 0.001
  end
  local value = self.increments[key]
  if value then
    value.v = step + value.v
    value.t = exptime
  else
    self.increments[key] = {v = step, t = exptime}
  end
  return true
end

function _M:reset(key, number, exptime)
  if not number then
    return nil, "expect a number at #2"
  end
  local newval, err, forcible = self.dict:incr(key, -number, number)
  if exptime then
    self.dict:expire(key, exptime)
  end
  return newval, err, forcible
end

function _M:get(key)
  return self.dict:get(key)
end

function _M:get_keys(max_count)
  return self.dict:get_keys(max_count)
end

return _M
