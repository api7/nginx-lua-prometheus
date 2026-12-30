-- SeriesStore: ID-addressed structured series directory in ngx.shared.DICT.
--
-- Key properties over v1 KeyIndex:
-- 1. Stores 1 metadata entry per logical series (not 18 per histogram).
-- 2. Eliminates cross-worker KeyIndex:sync_range(0..N) scans and per-worker
--    full-key LuaJIT heap mirroring: workers resolve existing series in O(1)
--    via "<kp>D<metric>\0<labels>" -> monotonic 48-bit sid.
-- 3. Recycles dense scan positions (P<pos> -> sid) via a shared free-stack
--    (F<top> -> pos) while keeping sid strictly monotonic (zero ABA hazard).
-- 4. Uses a single per-series lease key ("<kp>L<sid>") for TTL expiry so cold
--    histogram tail buckets never expire independently while a series is live.

local counter_lib = require("prometheus_resty_counter")
local encode_u48 = counter_lib.encode_u48
local SLOT_BYTES = counter_lib.SLOT_BYTES

local ngx = ngx
local error = error
local type = type
local ipairs = ipairs
local pcall = pcall
local tonumber = tonumber
local tostring = tostring
local setmetatable = setmetatable
local string_byte = string.byte
local string_char = string.char
local string_find = string.find
local string_sub = string.sub
local math_floor = math.floor
local math_max = math.max
local math_min = math.min

local SeriesStore = {}
SeriesStore.__index = SeriesStore

local DEFAULT_REMOVE_EXPIRED_KEYS_INTERVAL = 600
local REMOVE_EXPIRED_KEYS_YIELD_EVERY = 500
local MAX_COUNTER_REPAIRS = 1000
local MAX_SHDICT_KEY_LEN = 65535
local MAX_EXPTIME = 4294967296
local NON_YIELD_LOCK_ATTEMPTS = 8
local REQUEST_LOCK_TIMEOUT = 0.05
local INIT_LOCK_TIMEOUT = 0.5
local TIMER_LOCK_TIMEOUT = 2
local RECLAIM_LOCK_BATCH_SIZE = 32
local MAX_SHAPE_CATCHUP_BATCHES = 8
local FINGERPRINT_BLOCK_SIZE = 64
local UNKNOWN_FINGERPRINTS = string.rep("\0", FINGERPRINT_BLOCK_SIZE)
SeriesStore.REMOVE_EXPIRED_KEYS_YIELD_EVERY = REMOVE_EXPIRED_KEYS_YIELD_EVERY

local lock_seq = 0

local function next_lock_token()
  lock_seq = lock_seq + 1
  return ngx.worker.pid() .. ":" .. lock_seq
end

local function normalize_exptime(exptime)
  if exptime == nil then
    return nil, nil
  end
  local n = tonumber(exptime)
  if not n or n ~= n or n < 0 or n > MAX_EXPTIME then
    return nil, "Invalid exptime"
  end
  if n > 0 and n < 0.001 then
    n = 0.001
  end
  return n, nil
end

local function decode_u48(str, offset)
  offset = offset or 1
  local b1, b2, b3, b4, b5, b6 = string_byte(str, offset, offset + 5)
  if not b6 then
    return nil
  end
  return (((((b1 * 256 + b2) * 256 + b3) * 256 + b4) * 256 + b5) * 256) + b6
end

SeriesStore.decode_u48 = decode_u48

local function encode_u16(n)
  local lo = n % 256
  local hi = math_floor((n - lo) / 256) % 256
  return string_char(hi, lo)
end

local function decode_u16(str, offset)
  local hi, lo = string_byte(str, offset, offset + 1)
  if not lo then
    return nil
  end
  return hi * 256 + lo
end

local can_yield_phases = {
  rewrite = true,
  access = true,
  content = true,
  timer = true,
}

local function remove_expired_keys_cb(premature, self)
  if not premature then
    self:remove_expired_keys()
  end
end

local function run_remove_expired_keys_every(self, interval)
  local ok, err = ngx.timer.every(interval, remove_expired_keys_cb, self)
  if not ok then
    ngx.log(ngx.ERR, "failed to start the remove expired keys timer: ", err)
  end
end

local function start_remove_expired_keys_timer(self, interval)
  local id = ngx.worker.id() or 0
  local count = ngx.worker.count() or 1

  local offset = count > 0 and (interval * id / count) or 0
  if offset <= 0 then
    run_remove_expired_keys_every(self, interval)
    return
  end

  local ok, err = ngx.timer.at(offset, function(premature, s)
    if premature then
      return
    end
    run_remove_expired_keys_every(s, interval)
    s:remove_expired_keys()
  end, self)
  if not ok then
    ngx.log(ngx.ERR, "failed to start the remove expired keys timer: ", err)
  end
end

local DEFAULT_FULL_ERR = "lru eviction"

local function report_eviction(self, err_msg, suffix)
  local msg = (err_msg or DEFAULT_FULL_ERR) .. (suffix or "")
  if self.on_full_callback then
    pcall(self.on_full_callback, msg)
  end
  return msg
end

local function log_ctl_write(op_desc, ok, err, forcible)
  if not ok then
    ngx.log(ngx.ERR, "error updating " .. op_desc .. " in shdict: " .. tostring(err))
  elseif forcible then
    ngx.log(ngx.ERR, "updating " .. op_desc .. " in shdict caused lru eviction")
  end
end

local function acquire_lock(self, timeout_sec, non_evicting)
  if self.retired then
    return nil, "retired metrics namespace", false
  end
  local dict = self.dict
  local lock_key = self.lock_key
  local token = next_lock_token()
  local add = non_evicting and dict.safe_add or dict.add

  local function try_lock()
    local ok, err, forcible = add(dict, lock_key, token, 5)
    if ok then
      if forcible then
        ngx.log(ngx.ERR, "acquiring index lock in shdict caused lru eviction")
      end
      -- A writer may have slept across a zone reset. Never mutate the new
      -- directory using the old handle, even if the SID allocator restarted.
      if not self:ensure_namespace() then
        dict:compare_expire(lock_key, token)
        return nil, "retired metrics namespace", false
      end
      return token, nil, forcible == true
    end
    return nil, err, false
  end

  local phase = ngx.get_phase and ngx.get_phase() or nil
  local can_yield = phase and can_yield_phases[phase]
  local is_init = (phase == "init_worker" or phase == "init")
  -- Processes contend while they start. Init phases cannot sleep, so they
  -- give up sooner than timers.
  local wait_s = timeout_sec
    or (is_init and INIT_LOCK_TIMEOUT)
    or (phase == "timer" and TIMER_LOCK_TIMEOUT)
    or REQUEST_LOCK_TIMEOUT
  if not can_yield then
    if is_init and ngx.update_time and ngx.now then
      ngx.update_time()
      local start_now = ngx.now()
      local deadline = start_now + wait_s
      local i = 0
      while true do
        i = i + 1
        local tok, err, f = try_lock()
        if tok then
          return tok, nil, f
        end
        if err ~= "exists" then
          return nil, err, false
        end
        if i % 64 == 0 then
          ngx.update_time()
          local now = ngx.now()
          if now >= deadline or (i >= 200000 and now <= start_now) then
            break
          end
        end
      end
      return nil, "lock timeout", false
    end

    for _ = 1, NON_YIELD_LOCK_ATTEMPTS do
      local tok, err, f = try_lock()
      if tok then
        return tok, nil, f
      end
      if err ~= "exists" then
        return nil, err, false
      end
    end
    return nil, "lock timeout", false
  end

  local deadline = ngx.now and (ngx.now() + wait_s) or nil
  local attempts = math_max(1, math_floor(wait_s * 1000) + 1)
  for attempt = 1, attempts do
    local tok, err, f = try_lock()
    if tok then
      return tok, nil, f
    end
    if err ~= "exists" then
      return nil, err, false
    end
    -- A busy worker can resume late even if the lock was released promptly.
    -- Retry on wakeup, but never sleep again past the deadline.
    if attempt == attempts or (deadline and ngx.now() >= deadline) then break end
    ngx.sleep(0.001)
  end
  return nil, "lock timeout", false
end

local function release_lock(self, token)
  local ok, err = self.dict:compare_expire(self.lock_key, token)
  if not ok and err ~= "lock ownership lost" then
    ngx.log(ngx.ERR, "failed to release series index lock: ", err)
  end
end

-- Only needed once a worker has pending writes without a SID. One byte
-- selects a ring slot, 12 random bytes distinguish wraparound and eviction.
-- A missing link must never let an old delta attach to a replacement SID.
function SeriesStore:pending_revision()
  if self.retired then return nil end
  local key = self.kp .. "J"
  local head = self.dict:get(key)
  if head then
    if not self:ensure_namespace() then return nil end
    return head
  end
  if not self:ensure_namespace() then return nil end
  local nonce = require("resty.random").bytes(12)
  if not nonce then return nil end
  local ok = self.dict:safe_add(key, "\0" .. nonce)
  if ok and not self:ensure_namespace(key) then
    self.dict:delete(key)
    return nil
  end
  return self.dict:get(key)
end

-- Called under the index lock. Publish the link before advancing the head.
local function invalidate_pending(self, target)
  local dict, key = self.dict, self.kp .. "J"
  local old = dict:get(key)
  if not old then return end
  local slot = string_char((string_byte(old) + 1) % 256)
  local nonce = require("resty.random").bytes(12)
  local head = nonce and slot .. nonce
  if not head or not dict:safe_set(key .. slot, head .. old .. target)
      or not dict:safe_set(key, head) then
    dict:delete(key)
  end
end

function SeriesStore:can_replay(item)
  local key = self.kp .. "J"
  local head = self.dict:get(key)
  if not head then
    self:ensure_namespace()
    return false, "pending deletion history lost"
  end
  local cursor = head
  local name = item.metric.name
  for i = 0, 256 do
    if cursor == item.revision then
      item.revision = head
      return true
    end
    if not cursor or i == 256 then break end
    local link = self.dict:get(key .. string_sub(cursor, 1, 1))
    if not link or string_sub(link, 1, 13) ~= cursor then break end
    local target = string_sub(link, 27)
    if target == name or target == name .. "\0" .. item.label_suffix then
      return false
    end
    -- A pending declaration can cross its own publication, never a
    -- different layout, even if the original layout later reappears.
    if string_sub(target, 1, #name + 2) == "\0" .. name .. "\0"
        and string_sub(target, #name + 3) ~= item.declaring then
      return false
    end
    cursor = string_sub(link, 14, 26)
  end
  return false, "pending deletion history lost"
end

local function bump_del_ver(self)
  local init = math_max(self.known_del_ver or 0,
    math_floor((ngx.now and ngx.now() or 1) * 1000))
  local v, verr, forcible = self.dict:incr(self.del_ver_key, 1, init)
  if not v or verr then
    log_ctl_write("del_ver", false, verr, forcible)
    return nil, verr, forcible
  end
  if v <= (self.known_del_ver or 0) then
    local next_v = self.known_del_ver + 1
    local ok_s, serr, sf = self.dict:set(self.del_ver_key, next_v)
    forcible = forcible or sf
    if not ok_s then
      log_ctl_write("del_ver", false, serr, forcible)
      return nil, serr, forcible
    end
    v = next_v
  end
  if forcible then
    log_ctl_write("del_ver", true, nil, true)
  end
  self.known_del_ver = v
  return v, nil, forcible
end

-- Packs/unpacks "<kp>S<sid>" binary record:
-- bytes 1..6: pos (u48), byte 7: max_slot (u8), byte 8: permanent (0),
-- expiring (1), or an unclaimed permanent raw KeyIndex reservation (2),
-- bytes 9..10: mlen (u16), bytes 11..(10+mlen): metric_name, rest: label_suffix
local RAW_RESERVATION = 2
local function pack_srecord(pos_bytes, max_slot, has_exp, metric_name, label_suffix, raw_reservation)
  local mlen = #metric_name
  return pos_bytes
    .. string_char(max_slot or 0, has_exp and 1 or raw_reservation and RAW_RESERVATION or 0)
    .. encode_u16(mlen)
    .. metric_name
    .. label_suffix
end

local function unpack_srecord(sval)
  if not sval or #sval < 10 then
    return nil
  end
  local pos = decode_u48(sval, 1)
  local max_slot = string_byte(sval, 7)
  local has_exp = (string_byte(sval, 8) == 1)
  local mlen = decode_u16(sval, 9)
  if not mlen or #sval < 10 + mlen then
    return nil
  end
  local metric_name = string_sub(sval, 11, 10 + mlen)
  local label_suffix = string_sub(sval, 11 + mlen)
  return pos, max_slot, has_exp, metric_name, label_suffix
end

SeriesStore.pack_srecord = pack_srecord
SeriesStore.unpack_srecord = unpack_srecord

function SeriesStore.pack_bucket_layout(suffixes)
  local count = suffixes and #suffixes or 0
  local parts = {string_char(count)}
  for i = 1, count do
    parts[i + 1] = encode_u16(#suffixes[i]) .. suffixes[i]
  end
  return table.concat(parts)
end

function SeriesStore:metric_layout_error(name, expected)
  if not expected then
    return nil -- Raw KeyIndex entries have no registered metric type.
  end
  if expected._pending_meta then
    -- This handle has never published its descriptor or acquired a series.
    return expected._pending_meta.retired or ("Metric registration is pending for " .. name)
  end
  local raw = self.dict:get(self.kp .. "M" .. name)
  if not raw then
    return "Missing shared metric metadata for " .. name .. "; register it again from the current configuration"
  end
  if #raw < 5 or string_byte(raw) ~= expected.typ then
    return "Metric type is no longer active for " .. name
  end
  if expected._bucket_layout
      and string_sub(raw, 5 + decode_u16(raw, 3)) ~= expected._bucket_layout then
    return "Histogram bucket layout is no longer active for " .. name
  end
end

local function last_issued_sid(self)
  return self.dict:get(self.next_sid_key) or self.dict:get(self.sid_checkpoint_key)
end

local delete_series_locked
local initialize_schema_locked

local function matches_removal(self, sb, record, name, preserve_empty)
  local _, max_slot, _, family = unpack_srecord(record)
  -- Legacy KeyIndex:add can reserve a SID before the histogram is declared.
  -- It has neither bucket slots nor a value to invalidate on layout recovery.
  return family == name and (not preserve_empty or string_byte(record, 8) ~= RAW_RESERVATION or max_slot > 0
    or self.dict:get(self.kp .. "V" .. sb .. SLOT_BYTES[0]) ~= nil)
end

-- Called only on a layout change. A draining worker can create more old-layout
-- SIDs while the position scan yields. Close that gap under the publication lock.
local ERR_META_CHANGED = "metric metadata changed during cleanup"

local function cleanup_shape_batch(self, name, previous, cutoff, timeout)
  local mkey = self.kp .. "M" .. name
  local token, err, forced = acquire_lock(self, timeout)
  if not token then
    return nil, err, forced
  end
  local latest = last_issued_sid(self)
  if self.dict:get(mkey) ~= previous then
    err = ERR_META_CHANGED
  elseif not latest or latest < cutoff then
    err = "missing series ID high-water mark"
  end
  if err then
    release_lock(self, token)
    return nil, err, forced
  end
  local removed = false
  local stop = math_min(latest, cutoff + RECLAIM_LOCK_BATCH_SIZE)
  for sid = cutoff + 1, stop do
    local sb = encode_u48(sid)
    local record = self.dict:get(self.kp .. "S" .. sb)
    if record and matches_removal(self, sb, record, name, previous == nil) then
      local _, evicted = delete_series_locked(self, sid, sb, record)
      forced = forced or evicted
      removed = true
    end
  end
  if removed then
    local _, verr, evicted = bump_del_ver(self)
    forced = forced or evicted
    if verr then
      release_lock(self, token)
      return nil, verr, forced
    end
  end
  return token, nil, forced, stop, latest
end

local function finish_shape_cleanup(self, name, previous, cutoff, pending)
  local deadline = ngx.now() + 2
  local forced = false
  local can_yield = ngx.get_phase and can_yield_phases[ngx.get_phase()]
  for batch = 1, MAX_SHAPE_CATCHUP_BATCHES do
    local timeout = deadline - ngx.now()
    if timeout <= 0 then
      return nil, "lock timeout", forced
    end
    local token, err, evicted, stop, latest = cleanup_shape_batch(self, name, previous, cutoff, timeout)
    forced = forced or evicted
    if not token or stop == latest then
      return token, err, forced
    end
    cutoff = stop
    if pending then
      pending.cleanup_cursor = math_max(cutoff, pending.cleanup_cursor or 0)
    end
    release_lock(self, token)
    if can_yield and batch < MAX_SHAPE_CATCHUP_BATCHES then
      ngx.sleep(0)
    end
  end
  return nil, "too many new series during metric layout change", forced
end

-- Packs/unpacks shared metric family metadata ("<kp>M<metric_name>") so peer
-- Prometheus instances sharing a dict can render metrics they did not register.
function SeriesStore:is_pending_superseded(metric_name, pending, cur_m)
  if not pending or pending.previous == nil then
    return false
  end
  if pending.retired then
    return true
  end
  if cur_m == nil then
    cur_m = self.dict:get(self.kp .. "M" .. metric_name)
  end
  if cur_m ~= nil then
    if cur_m ~= pending.previous and cur_m ~= pending.descriptor then
      pending.retired = "Metric registration was superseded for " .. metric_name
      return true
    end
    return false
  end
  local cur_g = self.dict:get(self.kp .. "G" .. metric_name)
  if pending.previous ~= false then
    if cur_g ~= pending.previous and cur_g ~= pending.descriptor then
      pending.retired = "Metric registration was superseded for " .. metric_name
      return true
    end
    return false
  end
  if cur_g ~= nil and cur_g ~= pending.previous_proof and cur_g ~= pending.descriptor then
    pending.retired = "Metric registration was superseded for " .. metric_name
    return true
  end
  return false
end

function SeriesStore:put_metric_meta(metric_name, typ, help, le_suffixes, warm_only, pending)
  local dict = self.dict
  local mkey = self.kp .. "M" .. metric_name
  local proof = self.kp .. "G" .. metric_name
  if #mkey > MAX_SHDICT_KEY_LEN
      or #self.prefix + 5 + #metric_name > MAX_SHDICT_KEY_LEN then
    return true
  end
  local existing = dict:get(mkey)
  local retry = pending and pending.previous ~= nil
  if pending and not retry then
    pending.previous = existing or false
    pending.previous_proof = dict:get(proof) or false
  end
  if warm_only and existing ~= nil then
    return true
  end
  local has_help = (help ~= nil and help ~= false) and 1 or 0
  local hstr = has_help == 1 and tostring(help) or ""
  if #hstr > MAX_SHDICT_KEY_LEN then
    local cut = MAX_SHDICT_KEY_LEN
    while cut > 0 and string_byte(hstr, cut) >= 0x80
        and string_byte(hstr, cut) <= 0xBF do
      cut = cut - 1
    end
    if cut > 0 and string_byte(hstr, cut) >= 0xC0 then
      cut = cut - 1
    end
    local bs = 0
    while cut - bs >= 1 and string_byte(hstr, cut - bs) == 0x5C do
      bs = bs + 1
    end
    if bs % 2 == 1 then
      cut = cut - 1
    end
    hstr = string_sub(hstr, 1, cut)
  end
  local bcnt = le_suffixes and #le_suffixes or 0
  local buf = string_char(typ, has_help) .. encode_u16(#hstr) .. hstr
    .. SeriesStore.pack_bucket_layout(le_suffixes)
  if pending then
    pending.descriptor = buf
  end
  if existing == buf then
    return true
  end
  local function metadata_changed(current)
    if current == buf then
      return true
    end
    if pending then
      pending.retired = "Metric registration was superseded for " .. metric_name
      return false, nil, pending.retired
    end
    return false, nil, ERR_META_CHANGED
  end
  local function report_meta_capacity(f, err_str, count_err)
    if not warm_only and (f or err_str == "no memory") then
      report_eviction(self, self.full_err_msg)
      if count_err and self.error_metric_name and self:ensure_namespace() then
        dict:incr(self.error_metric_name, 1, 0)
      end
    end
  end
  -- Invalidate the old recovery proof before replacing M. An interrupted
  -- publish may lose recovery capability, but cannot restore an old layout.
  local function publish_meta()
    dict:delete(proof)
    local ok, err, forced = dict:safe_set(mkey, buf)
    if ok then
      local saved, save_err = dict:safe_set(proof, buf)
      if not saved then
        ngx.log(ngx.ERR, "cannot save metric descriptor proof for ", metric_name, ": ", save_err)
      end
    end
    return ok, err, forced
  end
  local locked, lerr, f_lock = acquire_lock(self, 2)
  if not locked then
    if not warm_only and lerr == "no memory" then
      log_ctl_write("metric metadata lock", false, lerr, false)
      report_meta_capacity(false, lerr, false)
      return false, nil, "no memory"
    end
    return false, nil,
      "Failed to acquire series index lock: " .. tostring(lerr)
  end
  if self.schema_pending then
    local ok, err = initialize_schema_locked(self)
    if not ok then
      release_lock(self, locked)
      return false, nil, err
    end
    self.schema_pending = false
  end
  existing = dict:get(mkey)
  if existing == buf then
    release_lock(self, locked)
    report_meta_capacity(f_lock, nil, f_lock)
    return true
  end
  if retry and self:is_pending_superseded(metric_name, pending, existing) then
    release_lock(self, locked)
    return false, nil, pending.retired
  end
  local restored_from_proof = retry and existing == nil and dict:get(proof) == buf
  -- An evicted descriptor leaves no proof of a scalar's type or histogram's bounds.
  local wipe_old = not restored_from_proof and existing == nil and self:get_max_pos(true) > 0
  local cutoff_sid
  if existing ~= nil then
    local old = self:get_metric_meta(metric_name)
    local shape_changed = (not old) or (old.typ ~= typ) or (old.bucket_count ~= bcnt)
    if not shape_changed and bcnt > 0 then
      for i = 1, bcnt do
        if not old.le_suffixes or old.le_suffixes[i] ~= le_suffixes[i] then
          shape_changed = true
          break
        end
      end
    end
    wipe_old = shape_changed
  end
  if wipe_old then
    cutoff_sid = last_issued_sid(self)
    if not cutoff_sid then
      release_lock(self, locked)
      return false, nil, "missing series ID high-water mark"
    end
  end
  if not wipe_old then
    local wrote_meta, meta_err, meta_f = publish_meta()
    if wrote_meta and existing == nil and not restored_from_proof then
      invalidate_pending(self, "\0" .. metric_name .. "\0" .. buf)
    end
    release_lock(self, locked)
    if not warm_only then
      log_ctl_write("metric metadata", wrote_meta, meta_err, meta_f)
    end
    local forced = f_lock or meta_f
    report_meta_capacity(forced, meta_err, wrote_meta == true and forced)
    return wrote_meta == true, cutoff_sid, meta_err
  end

  local phase = ngx.get_phase and ngx.get_phase() or nil
  if phase ~= nil and not can_yield_phases[phase]
      and phase ~= "init_worker" and phase ~= "init" then
    release_lock(self, locked)
    report_meta_capacity(f_lock, nil, f_lock)
    return false, cutoff_sid, "Failed to acquire series index lock: lock timeout"
  end

  -- Resume this descriptor's verified range. When many unused IDs remain
  -- but few positions exist, one fresh position scan can skip those gaps.
  local progress = pending and pending.previous == (existing or false) and pending
  local cursor = progress and progress.cleanup_cursor
  if cursor and not progress.rescanned and cutoff_sid - cursor > self:get_max_pos(true) then
    progress.rescanned = true
    cursor = nil
  end
  release_lock(self, locked)
  report_meta_capacity(f_lock, nil, f_lock)
  local rerr
  if cursor then
    cutoff_sid = cursor
  else
    rerr = self:remove_metric(metric_name, cutoff_sid, 2, nil, existing == nil, nil, existing or false)
  end
  if rerr then
    if rerr == ERR_META_CHANGED then
      return metadata_changed(dict:get(mkey))
    end
    ngx.log(ngx.ERR, "failed to clean old series on metric shape change for " ..
      metric_name .. ": " .. tostring(rerr))
    return false, cutoff_sid, tostring(rerr)
  end
  if progress then
    progress.cleanup_cursor = math_max(cutoff_sid, progress.cleanup_cursor or 0)
  end
  local locked2, lerr2, f_lock2 = finish_shape_cleanup(self, metric_name, existing, cutoff_sid, progress)
  if not locked2 then
    if lerr2 == ERR_META_CHANGED then
      return metadata_changed(dict:get(mkey))
    end
    ngx.log(ngx.ERR, "failed to finish metric shape change for ", metric_name, ": ", tostring(lerr2))
    report_meta_capacity(f_lock2, lerr2, false)
    local err = lerr2 == "lock timeout" and "Failed to acquire series index lock: lock timeout"
      or lerr2
    return false, cutoff_sid, err
  end
  local wrote_meta, meta_err, meta_f = publish_meta()
  if wrote_meta then
    invalidate_pending(self, "\0" .. metric_name .. "\0" .. buf)
  end
  release_lock(self, locked2)
  log_ctl_write("metric metadata", wrote_meta, meta_err, meta_f)
  local forced2 = f_lock2 or meta_f
  report_meta_capacity(forced2, meta_err, wrote_meta == true and forced2)
  return wrote_meta == true, cutoff_sid, meta_err
end

-- Repair only a byte-for-byte match, including help, type and all bucket
-- boundaries. This does not run the destructive declaration/cleanup path.
function SeriesStore:repair_descriptor(metric)
  if self.retired then
    return
  end
  local dict, name = self.dict, metric.name
  local key, proof = self.kp .. "M" .. name, self.kp .. "G" .. name
  if not metric._descriptor or dict:get(key) or dict:get(proof) ~= metric._descriptor then
    return
  end
  local token = acquire_lock(self, 0)
  if not token then return end
  if not dict:get(key) and dict:get(proof) == metric._descriptor then
    local ok, err = dict:safe_add(key, metric._descriptor)
    if not ok and err ~= "exists" then
      ngx.log(ngx.ERR, "cannot restore shared metric metadata for ", name, ": ", err)
    end
  end
  release_lock(self, token)
end

function SeriesStore:get_metric_meta(metric_name)
  local mkey = self.kp .. "M" .. metric_name
  if #mkey > MAX_SHDICT_KEY_LEN then
    return nil
  end
  local raw = self.dict:get(mkey)
  if not raw or #raw < 5 then
    return nil
  end
  local typ = string_byte(raw, 1)
  local has_help = (string_byte(raw, 2) == 1)
  local hlen = decode_u16(raw, 3)
  if not hlen or #raw < 5 + hlen then
    return nil
  end
  local help = has_help and string_sub(raw, 5, 4 + hlen) or nil
  local bcnt = string_byte(raw, 5 + hlen)
  local le_suffixes
  if bcnt and bcnt > 0 then
    le_suffixes = {}
    local idx = 6 + hlen
    for i = 1, bcnt do
      local slen = decode_u16(raw, idx)
      if not slen or #raw < idx + 1 + slen then
        return nil
      end
      le_suffixes[i] = string_sub(raw, idx + 2, idx + 1 + slen)
      idx = idx + 2 + slen
    end
  elseif typ == 0x4 then
    le_suffixes = {}
  end
  return {
    name = metric_name,
    typ = typ,
    help = help,
    bucket_count = bcnt or 0,
    le_suffixes = le_suffixes,
  }
end

function SeriesStore:start_timer()
  if self.remove_expired_keys_interval > 0 and not self.timer_started then
    self.timer_started = true
    start_remove_expired_keys_timer(self, self.remove_expired_keys_interval)
  end
end

local function check_kp_tag_key(dict, key, kp_len, cand, tag)
  local len = #key
  local expected_type
  if tag == "N" then
    if len ~= kp_len + 1 then return false end
    local val = dict:get(key)
    return val == nil or val == cand, val ~= nil
  elseif tag == "E" then
    if len ~= kp_len + 1 and string_sub(key, kp_len + 1) ~= "E2" then
      return false
    end
    expected_type = "string"
  elseif tag == "J" then
    if len ~= kp_len + 1 and len ~= kp_len + 2 then return false end
    expected_type = "string"
  elseif tag == "P" or tag == "L" or tag == "F" then
    if len ~= kp_len + 7 then return false end
    expected_type = "number"
  elseif tag == "S" or tag == "B" then
    if len ~= kp_len + 7 then return false end
    expected_type = "string"
  elseif tag == "V" then
    if len ~= kp_len + 8 then return false end
    expected_type = "number"
  elseif tag == "D" then
    if not string_find(key, "\0", kp_len + 3, true) then return false end
    expected_type = "number"
  elseif tag == "M" or tag == "G" then
    if len < kp_len + 2 or string_find(key, "\0", kp_len + 2, true) then
      return false
    end
    expected_type = "string"
  else
    return false
  end
  local val = dict:get(key)
  if val == nil then
    return true, false
  end
  if type(val) ~= expected_type then
    return false
  end
  if (tag == "M" or tag == "G") and #val < 5 then
    return false
  end
  return true, true
end

local function recover_namespace_kp(dict, base)
  local base_len = #base
  local kp_len = base_len + 12
  local found
  for _, key in ipairs(dict:get_keys(0)) do
    if string_sub(key, 1, base_len) == base then
      if #key <= kp_len then
        return nil, true
      end
      local cand = string_sub(key, 1, kp_len)
      local tag = string_sub(key, kp_len + 1, kp_len + 1)
      local valid, present = check_kp_tag_key(dict, key, kp_len, cand, tag)
      if not valid then
        return nil, true
      end
      if present then
        if not found then
          found = cand
        elseif found ~= cand then
          return nil, true
        end
      end
    end
  end
  return found, false
end

function SeriesStore:ensure_namespace(ignore_key)
  if self.retired then
    return false
  end
  local dict = self.dict
  local kp = self.kp
  local cur = dict:get(self.namespace_key)
  if cur == kp then
    return true
  end
  if cur ~= nil then
    self.retired = true
    return false
  end
  local cp = dict:get(self.namespace_checkpoint_key)
  if cp ~= nil and cp ~= kp then
    self.retired = true
    return false
  end
  local anchor_key = kp .. "N"
  local j_key = kp .. "J"
  local alive = (cp == kp)
    or (dict:get(anchor_key) == kp)
    or (dict:get(kp .. "E") ~= nil)
    or (ignore_key ~= j_key and dict:get(j_key) ~= nil)
  if not alive then
    local p1 = dict:get(kp .. "P" .. encode_u48(1))
    if p1 and dict:get(kp .. "S" .. encode_u48(p1)) ~= nil then
      alive = true
    end
  end
  if not alive then
    local kp_len = #kp
    for _, key in ipairs(dict:get_keys(128)) do
      if key ~= ignore_key and string_sub(key, 1, kp_len) == kp then
        alive = true
        break
      end
    end
    if not alive then
      for _, key in ipairs(dict:get_keys(0)) do
        if key ~= ignore_key and string_sub(key, 1, kp_len) == kp then
          alive = true
          break
        end
      end
    end
  end
  if not alive then
    self.retired = true
    return false
  end
  local add_fn = dict.safe_add or dict.add
  add_fn(dict, self.namespace_key, kp)
  if cp == nil then
    add_fn(dict, self.namespace_checkpoint_key, kp)
  end
  if dict:get(anchor_key) == nil then
    add_fn(dict, anchor_key, kp)
  end
  local after = dict:get(self.namespace_key)
  if after ~= nil and after ~= kp then
    self.retired = true
    return false
  end
  return true
end

-- A contended startup retries this on its first locked allocation. Seed zero only
-- when creating a namespace; an established namespace may have live worker buffers.
function initialize_schema_locked(self)
  local dict = self.dict
  if dict:get(self.schema_key) == 2 then
    return true
  end
  local is_v2 = dict:get(self.next_sid_key) or dict:get(self.sid_checkpoint_key)
    or dict:get(self.max_pos_key) or dict:get(self.pos_checkpoint_key) or dict:get(self.del_ver_key)
  if not is_v2 then
    -- Control keys can disappear before the directory or its value slots.
    local anchor_key = self.kp .. "N"
    for _, key in ipairs(dict:get_keys(0)) do
      if key ~= anchor_key and string_sub(key, 1, #self.kp) == self.kp then
        is_v2 = true
        break
      end
    end
  end
  if not is_v2 then
    local ok, err = dict:safe_set(self.next_sid_key, 0)
    if not ok then
      log_ctl_write("next_sid", ok, err)
      return nil, err
    end
    -- A newly initialized directory has no positions to discover.
    local pok, perr, pf = dict:safe_add(self.max_pos_key, 0)
    if not pok and perr ~= "exists" then
      log_ctl_write("max_pos", pok, perr, pf)
      return nil, perr
    end
  end
  local add_fn = dict.safe_add or dict.add
  add_fn(dict, self.namespace_checkpoint_key, self.kp)
  add_fn(dict, self.kp .. "N", self.kp)
  local ok, err, forced = dict:set(self.schema_key, 2)
  log_ctl_write("v2 schema_ver", ok, err, forced)
  return ok, err
end

function SeriesStore.new(shared_dict, prefix, remove_expired_keys_interval,
                         auto_flush_expired, watermark_free_ratio, on_full_callback,
                         error_metric_name, full_err_msg)
  if type(shared_dict.compare_expire) ~= "function"
     or not require("resty.core.shdict").has_atomic_ownership then
    error("SeriesStore requires atomic ngx.shared.DICT:compare_expire (OpenResty 1.31.9.1 or later)", 2)
  end
  local self = setmetatable({}, SeriesStore)
  prefix = prefix or "__ngx_prom__"
  if type(prefix) ~= "string" or #prefix > 65000 then
    error("Invalid key index prefix", 2)
  end
  self.dict = shared_dict
  self.prefix = prefix
  self.schema_key = prefix .. "schema_ver"
  self.namespace_key = prefix .. "v2_namespace"
  self.namespace_checkpoint_key = prefix .. "v2_namespace_checkpoint"
  self.kp = shared_dict:get(self.namespace_key) or shared_dict:get(self.namespace_checkpoint_key)
  if not self.kp then
    if shared_dict:get(prefix .. "key_count") or shared_dict:get(prefix .. "generation")
        or shared_dict:get(prefix .. "delete_count") or shared_dict:get(prefix .. "key_1") then
      error("v1 metrics detected; use a fresh shared dictionary for v2", 2)
    end
    local base = prefix == "__ngx_prom__" and "\255" or prefix .. "\0\255"
    local recovered_kp, ambiguous = recover_namespace_kp(shared_dict, base)
    if recovered_kp then
      self.kp = recovered_kp
    elseif not ambiguous
        and not shared_dict:get(self.schema_key)
        and not shared_dict:get(prefix .. "v2_next_sid") then
      -- Never infer a new namespace from a partially evicted directory.
      local nonce = assert(require("resty.random").bytes(12))
      local ok, err = shared_dict:safe_add(self.namespace_key, base .. nonce)
      if not ok and err ~= "exists" then
        error("cannot initialize metrics namespace: " .. tostring(err), 2)
      end
      self.kp = shared_dict:get(self.namespace_key)
    end
    if not self.kp and not ambiguous then
      self.kp = shared_dict:get(self.namespace_key)
        or shared_dict:get(self.namespace_checkpoint_key)
        or (recover_namespace_kp(shared_dict, base))
    end
    if not self.kp then
      error("missing metrics namespace; use a fresh shared dictionary", 2)
    end
  end
  do
    local add_fn = shared_dict.safe_add or shared_dict.add
    if shared_dict:get(self.namespace_key) == nil then
      add_fn(shared_dict, self.namespace_key, self.kp)
    end
    if shared_dict:get(self.namespace_checkpoint_key) == nil then
      add_fn(shared_dict, self.namespace_checkpoint_key, self.kp)
    end
  end
  self.lock_key = prefix .. "v2_idx_lock"
  self.next_sid_key = prefix .. "v2_next_sid"
  self.sid_checkpoint_key = prefix .. "v2_sid_checkpoint"
  self.max_pos_key = prefix .. "v2_max_pos"
  self.pos_checkpoint_key = prefix .. "v2_pos_checkpoint"
  self.free_top_key = prefix .. "v2_free_top"
  self.active_cnt_key = prefix .. "v2_active_series"
  self.has_exp_key = prefix .. "v2_has_expiring"
  self.del_ver_key = prefix .. "v2_del_ver"
  self.flush_marker = prefix .. "flush_expired"
  self.wm_flush_key = prefix .. "v2_wm_flush"
  self.reclaim_cursor_key = prefix .. "v2_reclaim_cur"
  self.local_reclaim_cursor = 0
  self.wm_flush_cooldown_until = 0
  self.on_full_callback = on_full_callback
  self.error_metric_name = error_metric_name
  self.full_err_msg = full_err_msg or DEFAULT_FULL_ERR
  self.timer_started = false

  local is_default_ratio = (watermark_free_ratio == nil)
  local ratio = is_default_ratio and 0.05 or tonumber(watermark_free_ratio)
  if not ratio or ratio ~= ratio or ratio < 0 or ratio >= 1 then
    error("expect watermark_free_ratio to be a number in [0, 1)", 2)
  end
  self.watermark_free_ratio = ratio
  if shared_dict.capacity and ratio > 0 then
    local cap = shared_dict:capacity()
    local raw_wm = cap * ratio
    if is_default_ratio then
      local min_wm = math_min(65536, cap * 0.1)
      self.watermark_bytes = math_min(math_max(raw_wm, min_wm), 8 * 1048576)
    else
      self.watermark_bytes = math_min(raw_wm, cap)
    end
  else
    self.watermark_bytes = 0
  end

  if shared_dict:get(self.schema_key) ~= 2 then
    local locked, lerr = acquire_lock(self, 2)
    if locked then
      initialize_schema_locked(self)
      release_lock(self, locked)
    elseif shared_dict:get(self.schema_key) ~= 2 then
      ngx.log(ngx.ERR, "failed to acquire lock for v2 schema init: ", tostring(lerr))
    end
  end
  self.schema_pending = shared_dict:get(self.schema_key) ~= 2
  if not self.schema_pending and shared_dict.safe_add then
    if shared_dict:get(self.kp .. "N") == nil then
      shared_dict:safe_add(self.kp .. "N", self.kp)
    end
    if shared_dict:get(self.del_ver_key) == nil then
      local init_dv = math_floor((ngx.now and ngx.now() or 1) * 1000)
      shared_dict:safe_add(self.del_ver_key, init_dv)
    end
    local ctl_zero_keys = {
      self.reclaim_cursor_key,
      self.free_top_key,
      self.active_cnt_key,
    }
    for i = 1, #ctl_zero_keys do
      local ck = ctl_zero_keys[i]
      if shared_dict:get(ck) == nil then
        shared_dict:safe_add(ck, 0)
      end
    end
  end
  self.known_next_sid = shared_dict:get(self.next_sid_key)
    or shared_dict:get(self.sid_checkpoint_key) or 0
  self.known_max_pos = shared_dict:get(self.max_pos_key) or 0
  self.known_del_ver = shared_dict:get(self.del_ver_key) or 0
  self.has_expiring_entries = (shared_dict:get(self.has_exp_key) == true)

  local interval = remove_expired_keys_interval or DEFAULT_REMOVE_EXPIRED_KEYS_INTERVAL
  self.remove_expired_keys_interval = interval
  self.flush_marker_ttl = math_max(interval, 0.001)
  self.auto_flush_expired = auto_flush_expired ~= false and interval > 0
  if interval > 0 and (not ngx.get_phase or ngx.get_phase() ~= "init") then
    self:start_timer()
  end

  return self
end

function SeriesStore:get_max_pos(locked)
  if self.retired then
    return 0
  end
  local dict = self.dict
  local mp = dict:get(self.max_pos_key) or dict:get(self.pos_checkpoint_key)
  if not mp then
    local token
    if not locked then
      token = acquire_lock(self)
      if self.retired then
        return 0
      end
    end
    mp = dict:get(self.max_pos_key) or dict:get(self.pos_checkpoint_key)
    if not mp then
      mp = self.known_max_pos
      if dict:get(self.next_sid_key) ~= 0 then
        local prefix = self.kp .. "P"
        for _, key in ipairs(dict:get_keys(0)) do
          if #key == #prefix + 6 and string_sub(key, 1, #prefix) == prefix then
            mp = math_max(mp, decode_u48(key, #prefix + 1))
          end
        end
      end
      if (locked or token) and not self.schema_pending then
        local ok, err = dict:safe_set(self.pos_checkpoint_key, mp)
        log_ctl_write("position checkpoint", ok, err)
      end
    end
    if token then
      release_lock(self, token)
    end
  end
  if mp < self.known_max_pos then
    return self.known_max_pos
  end
  self.known_max_pos = mp
  return mp
end

local function release_series_pos_and_counts_locked(self, sid, pos, metric_name, dkey)
  local dict = self.dict
  local kp = self.kp
  local any_forcible = false
  if #dkey <= MAX_SHDICT_KEY_LEN and dict:get(dkey) == sid then
    dict:delete(dkey)
  end

  local pkey = kp .. "P" .. encode_u48(pos)
  if dict:get(pkey) == sid then
    dict:delete(pkey)
    local top, err, f_ft = dict:incr(self.free_top_key, 1, 0)
    any_forcible = any_forcible or (f_ft == true)
    log_ctl_write("free_top", top ~= nil and err == nil, err, f_ft)
    if top and not err then
      local set_fn = dict.safe_set or dict.set
      local ok_f, err_f, f_f = set_fn(dict, kp .. "F" .. encode_u48(top), pos)
      any_forcible = any_forcible or (f_f == true)
      if not ok_f then
        if err_f ~= "no memory" then
          log_ctl_write("free_stack slot", false, err_f, f_f)
        end
        local rb_top, rb_err, f_rb = dict:incr(self.free_top_key, -1, 0)
        any_forcible = any_forcible or (f_rb == true)
        log_ctl_write("free_top", rb_top ~= nil and rb_err == nil, rb_err, f_rb)
        if pos == dict:get(self.max_pos_key) then
          local np, np_err, f_np = dict:incr(self.max_pos_key, -1)
          any_forcible = any_forcible or (f_np == true)
          log_ctl_write("max_pos", np ~= nil and np_err == nil, np_err, f_np)
          if np and np < self.known_max_pos then
            self.known_max_pos = np
          end
        end
      elseif f_f then
        log_ctl_write("free_stack slot", true, nil, true)
      end
    end
  end

  local ac, ac_err, f_ac = dict:incr(self.active_cnt_key, -1, 0)
  any_forcible = any_forcible or (f_ac == true)
  log_ctl_write("active_series counter", ac ~= nil and ac_err == nil, ac_err, f_ac)
  if ac and ac < 0 then
    local ok_ac, sac_err, sf_ac = dict:set(self.active_cnt_key, 0)
    any_forcible = any_forcible or (sf_ac == true)
    log_ctl_write("active_series counter", ok_ac, sac_err, sf_ac)
  end
  local mcnt_key = self.prefix .. "mcnt:" .. metric_name
  if #mcnt_key <= MAX_SHDICT_KEY_LEN then
    local mc, mc_err, f_mc = dict:incr(mcnt_key, -1)
    if not mc and mc_err == "not found" then
      -- The next capped registration will recount the surviving records.
      return any_forcible
    end
    any_forcible = any_forcible or (f_mc == true)
    log_ctl_write("metric series counter", mc ~= nil and mc_err == nil, mc_err, f_mc)
    if mc and mc < 0 then
      local ok_mc, smc_err, sf_mc = dict:set(mcnt_key, 0)
      any_forcible = any_forcible or (sf_mc == true)
      log_ctl_write("metric series counter", ok_mc, smc_err, sf_mc)
    end
  end
  return any_forcible
end

-- Internal helper: must be called while holding idx_lock.
function delete_series_locked(self, sid, sid_bytes, sval)
  local dict = self.dict
  local kp = self.kp
  local pos, max_slot, _, metric_name, label_suffix = unpack_srecord(sval)
  if not pos then
    dict:delete(kp .. "S" .. sid_bytes)
    return false, false
  end

  local dkey = kp .. "D" .. metric_name .. "\0" .. label_suffix
  dict:delete(kp .. "S" .. sid_bytes)
  dict:delete(kp .. "L" .. sid_bytes)

  local vprefix = kp .. "V" .. sid_bytes
  for s = 0, max_slot do
    dict:delete(vprefix .. SLOT_BYTES[s])
  end

  local any_forcible = release_series_pos_and_counts_locked(
    self, sid, pos, metric_name, dkey)
  return true, any_forcible
end

local function alloc_monotonic_sid_locked(self)
  local dict = self.dict
  if self.schema_pending then
    local ok, err = initialize_schema_locked(self)
    if not ok then
      return nil, err
    end
    self.schema_pending = false
  end
  local checkpoint = dict:get(self.sid_checkpoint_key)
  local new_sid, sid_err, forcible = dict:incr(self.next_sid_key, 1, checkpoint)
  if not new_sid or sid_err then
    if forcible then
      log_ctl_write("next_sid", true, nil, true)
    end
    if sid_err == "no memory" then
      return nil, "no memory", forcible
    end
    return nil, "Unexpected error allocating sid: " .. tostring(sid_err), forcible
  end
  local floor = math_max(self.known_next_sid, checkpoint or 0)
  if new_sid <= floor then
    local repaired_sid = floor + 1
    local ok_s, serr, sf = dict:set(self.next_sid_key, repaired_sid)
    forcible = forcible or sf
    if not ok_s then
      if forcible then
        log_ctl_write("next_sid", true, nil, true)
      end
      if serr == "no memory" then
        return nil, "no memory", forcible
      end
      return nil, "Unexpected error repairing sid: " .. tostring(serr), forcible
    end
    new_sid = repaired_sid
  end
  -- The worker's packed sid * 256 + slot must remain an exact Lua number.
  if new_sid >= 2 ^ 45 then
    return nil, "Series ID space exhausted", forcible
  end
  local saved, save_err = dict:safe_set(self.sid_checkpoint_key, new_sid)
  if not saved then
    return nil, save_err, forcible
  end
  if forcible then
    log_ctl_write("next_sid", true, nil, true)
  end
  if new_sid > self.known_next_sid then
    self.known_next_sid = new_sid
  end
  return new_sid, nil, forcible
end

local function is_below_watermark(self, dict)
  if self.watermark_bytes <= 0 or not dict.free_space then
    return false
  end
  local free = dict:free_space()
  if free >= self.watermark_bytes then
    return false
  end
  if dict.safe_set and (dict:get(self.free_top_key) or 0) > 0 then
    return false
  end
  return true
end

local function can_try_reclaim_expired(self, dict, now)
  if not (self.has_expiring_entries or dict:get(self.has_exp_key) == true) then
    return false
  end
  return (now >= self.wm_flush_cooldown_until
      or self.wm_flush_cooldown_until - now > 0.2001)
    and dict:get(self.wm_flush_key) == nil
end

local function arm_reclaim_cooldown(self, dict, now)
  self.wm_flush_cooldown_until = now + 0.2
  if dict.safe_add then
    dict:safe_add(self.wm_flush_key, true, 0.2)
  end
end

-- Must be called while holding idx_lock.
local function reclaim_expired_batch_locked(self, max_scan)
  local dict = self.dict
  local max_pos = self:get_max_pos(true)
  if max_pos <= 0 then
    return 0
  end
  local kp = self.kp
  local limit = math_min(max_pos, max_scan or 1024)
  local cur = dict:get(self.reclaim_cursor_key) or self.local_reclaim_cursor or 0
  local reclaimed = 0
  local any_forcible = false
  for _ = 1, limit do
    cur = (cur % max_pos) + 1
    local sid = dict:get(kp .. "P" .. encode_u48(cur))
    if sid then
      local sb = encode_u48(sid)
      local sval = dict:get(kp .. "S" .. sb)
      if sval then
        local _, _, has_exp = unpack_srecord(sval)
        if has_exp and dict:get(kp .. "L" .. sb) == nil then
          local deleted, del_f = delete_series_locked(self, sid, sb, sval)
          if del_f then
            any_forcible = true
          end
          if deleted then
            reclaimed = reclaimed + 1
            if reclaimed >= 32 then
              break
            end
          end
        end
      end
    end
  end
  self.local_reclaim_cursor = cur
  local set_fn = dict.safe_set or dict.set
  local ok_cur, cur_err, f_cur = set_fn(dict, self.reclaim_cursor_key, cur)
  any_forcible = any_forcible or (f_cur == true)
  if ok_cur or cur_err ~= "no memory" then
    log_ctl_write("reclaim_cursor", ok_cur, cur_err, f_cur)
  end
  if reclaimed > 0 then
    local _, _, f_dv = bump_del_ver(self)
    any_forcible = any_forcible or (f_dv == true)
  end
  return reclaimed, any_forcible
end

local function ensure_no_expiry_locked(self, sid, sid_bytes, max_slot, claim_raw)
  local dict = self.dict
  local kp = self.kp
  local sval = dict:get(kp .. "S" .. sid_bytes)
  if sval == nil then
    return false, "reclaimed", false, nil, nil
  end
  local pos, rec_max_slot, has_exp, metric_name, label_suffix = unpack_srecord(sval)
  if not pos then
    return false, "reclaimed", false, nil, nil
  end
  local set_fn = dict.safe_set or dict.set
  local new_max_slot = math_max(max_slot or 0, rec_max_slot or 0)
  if not has_exp then
    if new_max_slot > (rec_max_slot or 0) or (claim_raw and string_byte(sval, 8) == RAW_RESERVATION) then
      local widened = pack_srecord(
        encode_u48(pos), new_max_slot, false, metric_name, label_suffix)
      local ok_w, err_w, f_w = set_fn(dict, kp .. "S" .. sid_bytes, widened)
      if not ok_w then
        return false, err_w or "lru eviction", false, nil, nil
      end
      if f_w then
        log_ctl_write("series record", true, nil, true)
        return true, "lru eviction", false, sid, sid_bytes
      end
    end
    return true, nil, false, sid, sid_bytes
  end
  local lkey = kp .. "L" .. sid_bytes
  if dict:get(lkey) ~= nil then
    local new_sval = pack_srecord(
      encode_u48(pos), new_max_slot, false, metric_name, label_suffix)
    local ok_s, err_s, f_s = set_fn(dict, kp .. "S" .. sid_bytes, new_sval)
    if not ok_s then
      return false, err_s or "lru eviction", false, nil, nil
    end
    dict:delete(lkey)
    local _, verr, f_dv = bump_del_ver(self)
    if f_s then
      log_ctl_write("series record", true, nil, true)
    end
    if f_s or f_dv or verr then
      return true, verr or "lru eviction", false, sid, sid_bytes
    end
    return true, nil, false, sid, sid_bytes
  end
  if delete_series_locked(self, sid, sid_bytes, sval) then
    bump_del_ver(self)
  end
  return false, "reclaimed", false, nil, nil
end

function SeriesStore:ensure_no_expiry(sid, sid_bytes, max_slot, claim_raw)
  local sval = self.dict:get(self.kp .. "S" .. sid_bytes)
  if sval == nil then
    return false, "reclaimed", false, nil, nil
  end
  if string_byte(sval, 8) ~= 1
      and not (claim_raw and string_byte(sval, 8) == RAW_RESERVATION)
      and (string_byte(sval, 7) or 0) >= (max_slot or 0) then
    return true, nil, false, sid, sid_bytes
  end
  local locked, lock_err, f_lock = acquire_lock(self)
  if not locked then
    local out_err = (lock_err == "no memory") and "no memory"
      or ("Failed to acquire series index lock: " .. tostring(lock_err))
    return false, out_err, false, nil, nil
  end
  local ok, err, rev, nsid, nsb = ensure_no_expiry_locked(self, sid, sid_bytes, max_slot, claim_raw)
  release_lock(self, locked)
  if ok and not err and f_lock then
    err = "lru eviction"
  end
  return ok, err, rev, nsid, nsb
end

-- One byte per position narrows explicit deletion to possible matches. Zero
-- means unknown, including positions created before this index was introduced.
local function update_fingerprint(self, pos, dkey)
  local dict = self.dict
  local offset = (pos - 1) % FINGERPRINT_BLOCK_SIZE + 1
  local block = self.kp .. "B" .. encode_u48(math_floor((pos - 1) / FINGERPRINT_BLOCK_SIZE))
  local tags = dict:get(block) or UNKNOWN_FINGERPRINTS
  local tag = ngx.crc32_short(dkey) % 255 + 1
  if string_byte(tags, offset) ~= tag then
    tags = string_sub(tags, 1, offset - 1) .. string_char(tag) .. string_sub(tags, offset + 1)
    if not dict:safe_set(block, tags) then
      -- A reused position must never keep the previous occupant's fingerprint.
      dict:delete(block)
    end
  end
end

-- Readers follow either P or D to S. Publish S last so neither reader can
-- consume a series that may still be rolled back.
local function publish_series(self, sid, sid_bytes, pkey, dkey, sval, old_sid)
  local dict = self.dict
  local write = dict.safe_set or dict.set
  local ok, err, forced = write(dict, pkey, sid)
  if not ok then
    return nil, err, forced
  end
  local dok, derr, df = write(dict, dkey, sid)
  if dok then
    update_fingerprint(self, decode_u48(sval), dkey)
    local sok, serr, sf = write(dict, self.kp .. "S" .. sid_bytes, sval)
    if sok then
      return true, nil, forced or df or sf
    end
    dict:delete(dkey)
    derr = serr
    forced = forced or sf
  end
  if old_sid then
    -- Keep the slot reserved for the caller's retry/cleanup of a revival.
    local restored, rerr, rf = write(dict, pkey, old_sid)
    log_ctl_write("series position rollback", restored, rerr, rf)
    forced = forced or rf
  else
    dict:delete(pkey)
  end
  return nil, derr, forced or df
end

local function renew_or_revive_lease_locked(self, sid, sid_bytes, exptime, max_slot,
                                            prealloc_slot0)
  local dict = self.dict
  local kp = self.kp
  local sval = dict:get(kp .. "S" .. sid_bytes)
  if sval == nil then
    return false, "reclaimed", false, nil, nil
  end
  local pos, rec_max_slot, has_exp, metric_name, label_suffix = unpack_srecord(sval)
  if not pos then
    return false, "reclaimed", false, nil, nil
  end
  local set_fn = dict.safe_set or dict.set
  local new_max_slot = math_max(max_slot or 0, rec_max_slot or 0)
  if not has_exp then
    local ok_l0, err_l0, f_l0 = set_fn(dict, kp .. "L" .. sid_bytes, 1, exptime)
    if not ok_l0 then
      return false, err_l0 or "lru eviction", false, nil, nil
    end
    local f_he = false
    if dict:get(self.has_exp_key) ~= true then
      local ok_he, err_he
      ok_he, err_he, f_he = set_fn(dict, self.has_exp_key, true)
      if not ok_he then
        dict:delete(kp .. "L" .. sid_bytes)
        return false, err_he or "lru eviction", false, nil, nil
      end
    end
    self.has_expiring_entries = true
    local up_sval = pack_srecord(
      encode_u48(pos), new_max_slot, true, metric_name, label_suffix)
    local ok_s0, err_s0, f_s0 = set_fn(dict, kp .. "S" .. sid_bytes, up_sval)
    if not ok_s0 then
      dict:delete(kp .. "L" .. sid_bytes)
      return false, err_s0 or "lru eviction", false, nil, nil
    end
    local _, verr0, f_dv0 = bump_del_ver(self)
    if f_l0 or f_he or f_s0 then
      log_ctl_write("series lease upgrade", true, nil, true)
    end
    if f_l0 or f_he or f_s0 or f_dv0 or verr0 then
      return true, verr0 or "lru eviction", false, sid, sid_bytes
    end
    return true, nil, false, sid, sid_bytes
  end

  local lkey = kp .. "L" .. sid_bytes
  if dict:get(lkey) ~= nil then
    local ok, err = dict:expire(lkey, exptime)
    if ok then
      if new_max_slot > (rec_max_slot or 0) then
        local up_sval = pack_srecord(
          encode_u48(pos), new_max_slot, true, metric_name, label_suffix)
        local ok_w, err_w, f_w = set_fn(dict, kp .. "S" .. sid_bytes, up_sval)
        if not ok_w then
          return false, err_w or "lru eviction", false, nil, nil
        end
        if f_w then
          log_ctl_write("series record", true, nil, true)
          return true, "lru eviction", false, sid, sid_bytes
        end
      end
      return true, nil, false, sid, sid_bytes
    end
    if err ~= "not found" then
      ngx.log(ngx.ERR, "error renewing lease in shdict: ", err)
      return false, err, false, nil, nil
    end
  end
  dict:delete(lkey)
  dict:delete(kp .. "S" .. sid_bytes)

  local vprefix_old = kp .. "V" .. sid_bytes
  local wipe_max = math_max(new_max_slot, rec_max_slot or 0)
  for s = 0, wipe_max do
    dict:delete(vprefix_old .. SLOT_BYTES[s])
  end

  local dkey = kp .. "D" .. metric_name .. "\0" .. label_suffix
  local pos_bytes = encode_u48(pos)
  local pkey = kp .. "P" .. pos_bytes

  local function cleanup_aborted_revival()
    release_series_pos_and_counts_locked(self, sid, pos, metric_name, dkey)
    bump_del_ver(self)
  end

  local p_cur = dict:get(pkey)
  if p_cur ~= nil and p_cur ~= sid then
    cleanup_aborted_revival()
    return false, "reclaimed", false, nil, nil
  end

  local function attempt_revive()
    local new_sid, alloc_err, f_sid = alloc_monotonic_sid_locked(self)
    if not new_sid then
      local is_oom = (alloc_err == "no memory")
      return nil, nil, alloc_err, is_oom, f_sid
    end

    local new_sid_bytes = encode_u48(new_sid)
    local new_sval = pack_srecord(pos_bytes, new_max_slot, true, metric_name, label_suffix)
    local do_prealloc = (prealloc_slot0 == true)
    local vkey0 = kp .. "V" .. new_sid_bytes .. SLOT_BYTES[0]
    local f_any = f_sid == true

    if do_prealloc then
      local ok_v, err_v, f_v = set_fn(dict, vkey0, 0)
      f_any = f_any or (f_v == true)
      if not ok_v then
        return nil, nil, err_v or "lru eviction", (err_v == "no memory"), f_any
      end
    end

    local ok_l, err_l, f_l = set_fn(dict, kp .. "L" .. new_sid_bytes, 1, exptime)
    f_any = f_any or (f_l == true)
    if not ok_l then
      if do_prealloc then
        dict:delete(vkey0)
      end
      return nil, nil, err_l or "lru eviction", (err_l == "no memory"), f_any
    end

    local ok, err, forced = publish_series(self, new_sid, new_sid_bytes, pkey, dkey, new_sval, sid)
    f_any = f_any or forced
    if not ok then
      if do_prealloc then
        dict:delete(vkey0)
      end
      dict:delete(kp .. "L" .. new_sid_bytes)
      return nil, nil, err, (err == "no memory"), f_any
    end

    if f_any and not f_sid then
      log_ctl_write("revived series", true, nil, true)
    end
    return new_sid, new_sid_bytes, nil, false, f_any
  end

  local new_sid, new_sid_bytes, rev_err, is_oom, rev_f = attempt_revive()
  if not new_sid and is_oom then
    local now = ngx.now and ngx.now() or 0
    if can_try_reclaim_expired(self, dict, now) then
      local rec_n, rec_f = reclaim_expired_batch_locked(self, 1024)
      rev_f = rev_f or rec_f
      if rec_n > 0 then
        local r_sid, r_sb, r_err, r_oom, r_f = attempt_revive()
        new_sid, new_sid_bytes, rev_err, is_oom = r_sid, r_sb, r_err, r_oom
        rev_f = rev_f or r_f
      else
        arm_reclaim_cooldown(self, dict, now)
      end
    end
  end
  if not new_sid then
    if is_oom then
      arm_reclaim_cooldown(self, dict, ngx.now and ngx.now() or 0)
    end
    cleanup_aborted_revival()
    if not is_oom then
      ngx.log(ngx.ERR, "error reviving lease in shdict: ", rev_err)
    end
    return false, is_oom and "no memory" or rev_err, false, nil, nil
  end

  local _, verr, f_dv = bump_del_ver(self)
  if rev_f or f_dv or verr then
    return true, verr or "lru eviction", true, new_sid, new_sid_bytes
  end
  return true, nil, true, new_sid, new_sid_bytes
end

function SeriesStore:renew_or_revive_lease(sid, sid_bytes, exptime, max_slot,
                                           prealloc_slot0)
  local exp_err
  exptime, exp_err = normalize_exptime(exptime)
  if exp_err or not exptime or exptime <= 0 then
    return false, exp_err or "Invalid exptime", false, nil, nil
  end
  local dict = self.dict
  local kp = self.kp
  local lkey = kp .. "L" .. sid_bytes
  if dict:get(lkey) ~= nil then
    local can_fast_expire = true
    if dict.ttl then
      local rem_ttl = dict:ttl(lkey)
      can_fast_expire = (rem_ttl ~= nil and rem_ttl > 0.05)
    end
    if can_fast_expire then
      -- D and L can be visible before the publisher commits S.
      local sval = dict:get(kp .. "S" .. sid_bytes)
      if sval == nil then
        return false, "reclaimed", false, nil, nil
      end
      local ok, err = dict:expire(lkey, exptime)
      if ok then
        if (string_byte(sval, 7) or 0) >= (max_slot or 0) then
          return true, nil, false, sid, sid_bytes
        end
      elseif err ~= "not found" then
        ngx.log(ngx.ERR, "error renewing lease in shdict: ", err)
        return false, err, false, nil, nil
      end
    end
  elseif dict:get(kp .. "S" .. sid_bytes) == nil then
    return false, "reclaimed", false, nil, nil
  end

  local locked, lock_err, f_lock = acquire_lock(self)
  if not locked then
    local out_err = (lock_err == "no memory") and "no memory"
      or ("Failed to acquire series index lock: " .. tostring(lock_err))
    return false, out_err, false, nil, nil
  end
  local ok, err, revived, nsid, nsb =
    renew_or_revive_lease_locked(self, sid, sid_bytes, exptime, max_slot, prealloc_slot0)
  release_lock(self, locked)
  if ok and not err and f_lock then
    err = "lru eviction"
  end
  return ok, err, revived, nsid, nsb
end

local function lookup_existing_sid(self, sid, metric_name, max_slot, exptime,
                                   prealloc_slot0, expected_metric)
  -- Check the descriptor after reading D and before touching this SID's lease.
  -- A later layout change retires this SID, so it cannot target its replacement.
  if expected_metric then
    local layout_err = self:metric_layout_error(metric_name, expected_metric)
    if layout_err then
      return nil, nil, layout_err, false
    end
  end
  if not sid then
    return nil, nil, nil, false
  end
  local sid_bytes = encode_u48(sid)
  local revived = false
  local warn_err
  if exptime and exptime > 0 then
    self.has_expiring_entries = true
    local ok, lerr, rev, nsid, nsb =
      self:renew_or_revive_lease(sid, sid_bytes, exptime, max_slot, prealloc_slot0)
    if not ok then
      if lerr == "reclaimed" then
        return nil, nil, nil, false
      end
      return nil, nil, lerr, false
    end
    revived = rev
    warn_err = lerr
    if nsid then
      sid = nsid
      sid_bytes = nsb
    end
  else
    local ok, lerr = self:ensure_no_expiry(sid, sid_bytes, max_slot, expected_metric ~= nil)
    if not ok then
      if lerr == "reclaimed" then
        return nil, nil, nil, false
      end
      return nil, nil, lerr, false
    end
    warn_err = lerr
  end
  return sid, sid_bytes, warn_err, revived
end

-- Fast lookup for an already-registered series in shared_dict.
function SeriesStore:lookup_sid(metric_name, label_suffix, max_slot, exptime,
                                prealloc_slot0, expected_metric)
  local exp_err
  exptime, exp_err = normalize_exptime(exptime)
  if exp_err then
    return nil, nil, exp_err, false
  end
  local dkey = self.kp .. "D" .. metric_name .. "\0" .. label_suffix
  if #self.prefix + 5 + #metric_name > MAX_SHDICT_KEY_LEN or #dkey > MAX_SHDICT_KEY_LEN then
    return nil, nil, "Series key exceeds maximum 65535-byte shared_dict key length", false
  end
  return lookup_existing_sid(self, self.dict:get(dkey), metric_name, max_slot, exptime,
                             prealloc_slot0, expected_metric)
end

-- Pure read: never revive, claim a raw reservation or extend a lease here.
-- The caller checks the journal *after* reading D. From that point onward
-- only this particular SID can receive the delta, even after a peer delete.
function SeriesStore:published_sid(item)
  local m = item.metric
  if item.expire_at or not m._meta_synced then return end
  local key = self.kp .. "D" .. m.name .. "\0" .. item.label_suffix
  if #key > MAX_SHDICT_KEY_LEN then return end
  local sid = self.dict:get(key)
  if not sid then return end
  local packed = encode_u48(sid)
  local record = self.dict:get(self.kp .. "S" .. packed)
  if record and string_byte(record, 8) == 0 and string_byte(record, 7) >= m.max_slot
      and not self:metric_layout_error(m.name, m) then
    return sid, packed
  end
end

local function metric_count_locked(self, key, name)
  local count = self.dict:get(key)
  if count ~= nil then
    return count
  end
  count = 0
  local kp = self.kp
  for pos = 1, self:get_max_pos(true) do
    local sid = self.dict:get(kp .. "P" .. encode_u48(pos))
    local sval = sid and self.dict:get(kp .. "S" .. encode_u48(sid))
    if sval then
      local _, _, _, mname = unpack_srecord(sval)
      if mname == name then
        count = count + 1
      end
    end
  end
  if count > 0 then
    -- A full family may reject the current admission. Repair its count now
    -- so later rejected requests do not repeatedly scan surviving records.
    local ok, err, forced = self.dict:safe_add(key, count)
    if not ok and err ~= "exists" then
      log_ctl_write("restoring metric series counter", ok, err, forced)
    end
  end
  return count
end

local function register_series_internal(self, metric_name, label_suffix, max_slot,
                                        exptime, err_msg_lru_eviction, max_series,
                                        prealloc_slot0, bypass_watermark, expected_metric, batch)
  local dict = self.dict
  local kp = self.kp
  local dkey = kp .. "D" .. metric_name .. "\0" .. label_suffix
  if #self.prefix + 5 + #metric_name > MAX_SHDICT_KEY_LEN or #dkey > MAX_SHDICT_KEY_LEN then
    return nil, nil, "Series key exceeds maximum 65535-byte shared_dict key length", false
  end

  local full_err_msg = err_msg_lru_eviction or DEFAULT_FULL_ERR
  local err_suffix = "; key index: add series: " .. metric_name .. label_suffix
  local function full(suffix)
    if not batch then return report_eviction(self, full_err_msg, suffix) end
    batch.full = true
    return full_err_msg .. (suffix or "")
  end
  local function format_warn(lerr, forced)
    if not lerr and not forced then
      return nil
    end
    if not lerr or lerr == "lru eviction" or lerr == "no memory" then
      return full(err_suffix)
    end
    return lerr
  end

  local function notify_full(reason)
    local msg = full()
    return reason and (msg .. ": " .. reason) or msg
  end

  local locked, lock_err, f_lock
  if not batch then
    local existing, existing_bytes, lookup_err, revived = lookup_existing_sid(
      self, dict:get(dkey), metric_name, max_slot, exptime, prealloc_slot0, expected_metric)
    if existing or lookup_err then
      return existing, existing_bytes, format_warn(lookup_err, not existing), revived
    end

    -- Unlocked fast-path checks before contending on v2_idx_lock
    local now_pre = ngx.now and ngx.now() or 0
    if max_series and max_series > 0 then
      local cur_mcnt = dict:get(self.prefix .. "mcnt:" .. metric_name) or 0
      if cur_mcnt >= max_series and not can_try_reclaim_expired(self, dict, now_pre) then
        return nil, nil, "metric_max_series_exceeded"
      end
    end

    if not bypass_watermark and is_below_watermark(self, dict) then
      if not can_try_reclaim_expired(self, dict, now_pre) then
        return nil, nil, notify_full()
      end
    end

    locked, lock_err, f_lock = acquire_lock(self)
    if not locked then
      if lock_err == "no memory" then
        return nil, nil, notify_full(lock_err)
      end
      return nil, nil, "Failed to acquire series index lock: " .. tostring(lock_err)
    end
  end
  -- A batch owns the outer lock through validation and delta binding.
  local function unlock()
    if locked then release_lock(self, locked) end
  end
  local layout_err = self:metric_layout_error(metric_name, expected_metric)
  if layout_err then
    unlock()
    return nil, nil, layout_err, false
  end

  local sid = dict:get(dkey)
  if sid then
    local sid_bytes = encode_u48(sid)
    if exptime and exptime > 0 then
      self.has_expiring_entries = true
      local ok, lerr, rev, nsid, nsb =
        renew_or_revive_lease_locked(self, sid, sid_bytes, exptime, max_slot, prealloc_slot0)
      if ok then
        unlock()
        return nsid or sid, nsb or sid_bytes, format_warn(lerr, f_lock), rev
      end
      if lerr ~= "reclaimed" then
        unlock()
        return nil, nil, format_warn(lerr, true), false
      end
      dict:delete(dkey)
    else
      local ok, lerr = ensure_no_expiry_locked(self, sid, sid_bytes, max_slot, expected_metric ~= nil)
      if ok then
        unlock()
        return sid, sid_bytes, format_warn(lerr, f_lock), false
      end
      if lerr ~= "reclaimed" then
        unlock()
        return nil, nil, format_warn(lerr, true), false
      end
      dict:delete(dkey)
    end
  end

  local did_reclaim = false
  local mcnt_key = self.prefix .. "mcnt:" .. metric_name
  local cur_mcnt
  if max_series and max_series > 0 then
    cur_mcnt = metric_count_locked(self, mcnt_key, metric_name)
    if cur_mcnt >= max_series then
      local now = ngx.now and ngx.now() or 0
      if can_try_reclaim_expired(self, dict, now) then
        local _, rec_f = reclaim_expired_batch_locked(self, 1024)
        f_lock = f_lock or rec_f
        did_reclaim = true
        cur_mcnt = metric_count_locked(self, mcnt_key, metric_name)
      end
      if cur_mcnt >= max_series then
        if did_reclaim then
          arm_reclaim_cooldown(self, dict, now)
        end
        unlock()
        return nil, nil, "metric_max_series_exceeded"
      end
    end
  end

  if not bypass_watermark and is_below_watermark(self, dict) then
    local now = ngx.now and ngx.now() or 0
    if not did_reclaim and can_try_reclaim_expired(self, dict, now) then
      local _, rec_f = reclaim_expired_batch_locked(self, 1024)
      f_lock = f_lock or rec_f
      did_reclaim = true
    end
    if is_below_watermark(self, dict) then
      arm_reclaim_cooldown(self, dict, now)
      unlock()
      return nil, nil, notify_full()
    end
  end

  -- Allocate the SID before reserving capacity. Failed admissions may leave gaps.
  local new_sid, sid_err, f1 = alloc_monotonic_sid_locked(self)
  if not new_sid and sid_err == "no memory" and not did_reclaim then
    local now_oom = ngx.now and ngx.now() or 0
    if can_try_reclaim_expired(self, dict, now_oom) then
      did_reclaim = true
      local rec_n, rec_f = reclaim_expired_batch_locked(self, 1024)
      f_lock = f_lock or rec_f
      if rec_n > 0 then
        local r_sid, r_err, r_f1 = alloc_monotonic_sid_locked(self)
        new_sid, sid_err, f1 = r_sid, r_err, (f1 or r_f1)
      else
        arm_reclaim_cooldown(self, dict, now_oom)
      end
    end
  end
  if not new_sid then
    if sid_err == "no memory" and did_reclaim then
      arm_reclaim_cooldown(self, dict, ngx.now and ngx.now() or 0)
    end
    unlock()
    if sid_err == "no memory" then
      return nil, nil, notify_full(sid_err)
    end
    return nil, nil, sid_err
  end

  local sid_bytes = encode_u48(new_sid)
  local has_exp = (exptime ~= nil and exptime > 0)
  local safe_set = dict.safe_set or dict.set
  local vkey0 = kp .. "V" .. sid_bytes .. SLOT_BYTES[0]
  local do_prealloc = prealloc_slot0 and ((max_slot and max_slot > 0) or dict.safe_set ~= nil)
  local pos, pos_from_max
  local f2, f3, f4, f7 = false, false, false, false

  local function try_commit_pos_and_keys()
    pos = nil
    pos_from_max = false
    local picked_free_top = nil
    local free_top = dict:get(self.free_top_key) or 0
    while free_top > 0 do
      local fkey = kp .. "F" .. encode_u48(free_top)
      local candidate = dict:get(fkey)
      if candidate and dict:get(kp .. "P" .. encode_u48(candidate)) == nil then
        pos = candidate
        picked_free_top = free_top
        break
      end
      dict:delete(fkey)
      local ok_ft, err_ft, f_ft = dict:set(self.free_top_key, free_top - 1)
      f2 = f2 or f_ft
      if not ok_ft then
        return false, "Unexpected error updating free_top: " .. tostring(err_ft),
          (err_ft == "no memory")
      end
      free_top = free_top - 1
    end

    if not pos then
      if not bypass_watermark and is_below_watermark(self, dict) then
        return false, nil, true
      end
      local pos_err, f_pos
      pos, pos_err, f_pos = dict:incr(self.max_pos_key, 1)
      if not pos and pos_err == "not found" then
        pos, pos_err, f_pos = dict:incr(self.max_pos_key, 1, self:get_max_pos(true))
      end
      f2 = f2 or f_pos
      if not pos or pos_err then
        return false, "Unexpected error allocating pos: " .. tostring(pos_err),
          (pos_err == "no memory")
      end
      if pos <= self.known_max_pos then
        local repaired_pos = self.known_max_pos + 1
        local ok_mp, err_mp, f_mp = dict:set(self.max_pos_key, repaired_pos)
        f2 = f2 or f_mp
        if not ok_mp then
          return false, "Unexpected error repairing pos: " .. tostring(err_mp),
            (err_mp == "no memory")
        end
        pos = repaired_pos
      end
      local pos_repairs = 0
      while dict:get(kp .. "P" .. encode_u48(pos)) ~= nil do
        pos_repairs = pos_repairs + 1
        if pos_repairs >= MAX_COUNTER_REPAIRS then
          return false, nil, true
        end
        local f_rep
        pos, pos_err, f_rep = dict:incr(self.max_pos_key, 1, pos)
        f2 = f2 or f_rep
        if not pos or pos_err then
          return false, "Unexpected error repairing pos: " .. tostring(pos_err),
            (pos_err == "no memory")
        end
      end
      pos_from_max = true
    end

    local pos_bytes = encode_u48(pos)
    local raw_reservation = not expected_metric and not do_prealloc and (max_slot or 0) == 0
    local sval = pack_srecord(pos_bytes, max_slot or 0, has_exp, metric_name, label_suffix, raw_reservation)

    local function rollback_pos()
      if pos_from_max then
        local rb_mp, rb_err, f_rb = dict:incr(self.max_pos_key, -1)
        f2 = f2 or f_rb
        log_ctl_write("max_pos", rb_mp ~= nil and rb_err == nil, rb_err, f_rb)
      end
    end

    if pos_from_max then
      local saved, serr = safe_set(dict, self.pos_checkpoint_key, pos)
      if not saved then
        rollback_pos()
        return false, serr, serr == "no memory"
      end
    end

    if do_prealloc then
      local ok_v0, err_v0, f_v0 = safe_set(dict, vkey0, 0)
      f7 = f7 or f_v0
      if not ok_v0 then
        rollback_pos()
        return false, "Unexpected error preallocating value slot: " .. tostring(err_v0),
          (err_v0 == "no memory")
      end
    end

    if has_exp then
      local ok_l, err_l, f_l = safe_set(dict, kp .. "L" .. sid_bytes, 1, exptime)
      f3 = f3 or f_l
      if not ok_l then
        if do_prealloc then
          dict:delete(vkey0)
        end
        rollback_pos()
        return false, "Unexpected error setting lease: " .. tostring(err_l),
          (err_l == "no memory")
      end
      if dict:get(self.has_exp_key) ~= true then
        local ok_he, err_he, f_he = safe_set(dict, self.has_exp_key, true)
        f3 = f3 or f_he
        if not ok_he then
          dict:delete(kp .. "L" .. sid_bytes)
          if do_prealloc then
            dict:delete(vkey0)
          end
          rollback_pos()
          return false, "Unexpected error setting expiring marker: " .. tostring(err_he),
            (err_he == "no memory")
        end
      end
      self.has_expiring_entries = true
    end

    if picked_free_top then
      local ok_ft, err_ft, f_ft = dict:set(self.free_top_key, picked_free_top - 1)
      f2 = f2 or f_ft
      if not ok_ft then
        if do_prealloc then
          dict:delete(vkey0)
        end
        if has_exp then
          dict:delete(kp .. "L" .. sid_bytes)
        end
        return false, "Unexpected error updating free_top: " .. tostring(err_ft),
          (err_ft == "no memory")
      end
      dict:delete(kp .. "F" .. encode_u48(picked_free_top))
    end

    local function restore_picked_or_max_pos()
      if picked_free_top then
        local top, terr, f_top = dict:incr(self.free_top_key, 1, 0)
        f2 = f2 or f_top
        log_ctl_write("free_top", top ~= nil and terr == nil, terr, f_top)
        if top and not terr then
          if not safe_set(dict, kp .. "F" .. encode_u48(top), pos) then
            local rb_t, rb_te, f_rbt = dict:incr(self.free_top_key, -1, 0)
            f2 = f2 or f_rbt
            log_ctl_write("free_top", rb_t ~= nil and rb_te == nil, rb_te, f_rbt)
          end
        end
      else
        rollback_pos()
      end
    end

    local ok, err, forced = publish_series(self, new_sid, sid_bytes, kp .. "P" .. pos_bytes,
                                            dkey, sval)
    f4 = f4 or forced
    if not ok then
      if do_prealloc then
        dict:delete(vkey0)
      end
      if has_exp then
        dict:delete(kp .. "L" .. sid_bytes)
      end
      restore_picked_or_max_pos()
      return false, "Unexpected error publishing series: " .. tostring(err), err == "no memory"
    end

    return true, nil, false
  end

  local mc_val, mc_err, f_mc = dict:incr(mcnt_key, 1, cur_mcnt)
  if not mc_val and cur_mcnt ~= nil then
    log_ctl_write("metric series counter", false, mc_err, f_mc)
    unlock()
    return nil, nil, mc_err == "no memory" and notify_full(mc_err) or mc_err
  elseif not mc_val and mc_err ~= "not found" then
    -- An uncapped writer may proceed; force the next capped writer to recount.
    log_ctl_write("metric series counter", false, mc_err, f_mc)
    dict:delete(mcnt_key)
  elseif f_mc then
    log_ctl_write("metric series counter", true, nil, true)
  end
  local committed, commit_err, is_oom = try_commit_pos_and_keys()
  if not committed and is_oom and not did_reclaim then
    local now_oom = ngx.now and ngx.now() or 0
    if can_try_reclaim_expired(self, dict, now_oom) then
      did_reclaim = true
      local rec_n, rec_f = reclaim_expired_batch_locked(self, 1024)
      f_lock = f_lock or rec_f
      if rec_n > 0 then
        committed, commit_err, is_oom = try_commit_pos_and_keys()
      else
        arm_reclaim_cooldown(self, dict, now_oom)
      end
    end
  end
  if not committed then
    if mc_val then
      local value, rerr, rf = dict:incr(mcnt_key, -1)
      if not value then
        dict:delete(mcnt_key)
      end
      log_ctl_write("metric series counter rollback", value ~= nil, rerr, rf)
    end
    if is_oom and did_reclaim then
      arm_reclaim_cooldown(self, dict, ngx.now and ngx.now() or 0)
    end
    unlock()
    if is_oom then
      return nil, nil, notify_full(commit_err)
    end
    return nil, nil, commit_err
  end

  if pos_from_max and pos > self.known_max_pos then
    self.known_max_pos = pos
  end
  local ac_val, ac_err, f_ac = dict:incr(self.active_cnt_key, 1, 0)
  log_ctl_write("active_series counter", ac_val ~= nil and ac_err == nil, ac_err, f_ac)

  unlock()

  if f_lock or f1 or f2 or f3 or f4 or f7 or f_ac or f_mc then
    local full_err = full(err_suffix)
    return new_sid, sid_bytes, full_err, false
  end

  return new_sid, sid_bytes, nil, false
end

local function split_full_key(full_key)
  local brace = string_find(full_key, "{", 1, true)
  if brace then
    return string_sub(full_key, 1, brace - 1), string_sub(full_key, brace)
  end
  return full_key, ""
end

-- Unified registration entry point supporting both v2 structured specs and
-- v1 KeyIndex:add(key_or_keys, err_msg_lru_eviction, exptime) callers/hooks.
function SeriesStore:add(key_or_spec, err_msg_lru_eviction, exptime)
  local exp_err
  exptime, exp_err = normalize_exptime(exptime)
  if exp_err then
    return exp_err
  end
  if type(key_or_spec) == "table" and key_or_spec.metric_name ~= nil then
    local sid, sid_bytes, err, revived = register_series_internal(
      self,
      key_or_spec.metric_name,
      key_or_spec.label_suffix or "",
      key_or_spec.max_slot or 0,
      exptime,
      err_msg_lru_eviction,
      key_or_spec.max_series,
      key_or_spec.prealloc_slot0 ~= false,
      key_or_spec.bypass_watermark == true,
      key_or_spec.expected_metric
    )
    key_or_spec.sid = sid
    key_or_spec.sid_bytes = sid_bytes
    key_or_spec.revived = revived
    return err
  end

  local keys = type(key_or_spec) == "table" and key_or_spec or { key_or_spec }
  local last_err
  for _, full_key in ipairs(keys) do
    if type(full_key) ~= "string" then
      last_err = "Invalid key type: " .. type(full_key)
    else
      local mname, lsuf = split_full_key(full_key)
      local _, _, err = register_series_internal(
        self, mname, lsuf, 0, exptime, err_msg_lru_eviction, nil, false)
      if err then
        last_err = err
      end
    end
  end
  return last_err
end

function SeriesStore:get_or_create(metric_name, label_suffix, max_slot, exptime,
                                   err_msg_lru_eviction, max_series, prealloc_slot0,
                                   bypass_watermark, expected_metric, batch)
  local normalized, err = normalize_exptime(exptime)
  if err then
    return nil, nil, err
  end
  -- register_series_internal already checks D and the layout before locking.
  return register_series_internal(self, metric_name, label_suffix, max_slot,
    normalized, err_msg_lru_eviction, max_series, prealloc_slot0 ~= false,
    bypass_watermark == true, expected_metric, batch)
end

-- The callback is internal and must not yield. Report pressure after unlock
-- because a user callback may scrape recursively.
function SeriesStore:with_registration_batch(fn, parent, items, first, last)
  -- Scrapes wait for this replay. Items stay queued if the lock is busy.
  local token, err, forced = acquire_lock(self, REQUEST_LOCK_TIMEOUT)
  if not token then return nil, err end
  local batch = {}
  local ok, next_item = pcall(fn, parent, items, first, last, batch)
  release_lock(self, token)
  if forced or batch.full then report_eviction(self, self.full_err_msg) end
  if not ok then error(next_item) end
  return next_item
end

-- Scans can yield before deletion. Check the handle inside each mutation
-- lock so a reload cannot replace the family between the check and deletion.
local function acquire_removal_lock(self, timeout, expected_metric)
  local token, err, forced = acquire_lock(self, timeout)
  if token and expected_metric then
    err = self:metric_layout_error(expected_metric.name, expected_metric)
    if err then
      release_lock(self, token)
      return nil, err, forced
    end
  end
  return token, err, forced
end

function SeriesStore:remove_series(metric_name, label_suffix, err_msg_lru_eviction,
                                   silent_if_missing, expected_metric)
  local dict = self.dict
  local kp = self.kp
  local dkey = kp .. "D" .. metric_name .. "\0" .. label_suffix
  if #self.prefix + 5 + #metric_name > MAX_SHDICT_KEY_LEN or #dkey > MAX_SHDICT_KEY_LEN then
    return "Series key exceeds maximum 65535-byte shared_dict key length"
  end

  local to_delete = {}
  local seen = {}
  local dsid = dict:get(dkey)
  if dsid then
    seen[dsid] = true
    to_delete[1] = dsid
  end

  local max_pos = self:get_max_pos()
  local can_yield = ngx.get_phase and can_yield_phases[ngx.get_phase()]
  local target_tag = ngx.crc32_short(dkey) % 255 + 1
  local tags
  for pos = 1, max_pos do
    if can_yield and pos % 200 == 0 then
      ngx.sleep(0)
      tags = nil
    end
    local offset = (pos - 1) % FINGERPRINT_BLOCK_SIZE + 1
    if tags == nil or offset == 1 then
      tags = dict:get(kp .. "B" .. encode_u48(math_floor((pos - 1) / FINGERPRINT_BLOCK_SIZE))) or false
    end
    local tag = tags and string_byte(tags, offset)
    local psid
    if not tag or tag == 0 or tag == target_tag then
      psid = dict:get(kp .. "P" .. encode_u48(pos))
    end
    if psid and not seen[psid] then
      local sval = dict:get(kp .. "S" .. encode_u48(psid))
      if sval then
        local _, _, _, mname, lsuf = unpack_srecord(sval)
        if mname == metric_name and lsuf == label_suffix then
          seen[psid] = true
          to_delete[#to_delete + 1] = psid
        end
      end
    end
  end

  if #to_delete == 0 and not dict:get(kp .. "J") then
    if not silent_if_missing then
      ngx.log(ngx.ERR, "Trying to remove non-existent key: ", metric_name, label_suffix)
    end
    return nil
  end

  local locked, lock_err, f_lock = acquire_removal_lock(self, nil, expected_metric)
  if not locked then
    if lock_err == "no memory" then
      report_eviction(self, err_msg_lru_eviction or self.full_err_msg)
    end
    return lock_err or err_msg_lru_eviction or "lock timeout"
  end

  invalidate_pending(self, metric_name .. "\0" .. label_suffix)
  local cur_dsid = dict:get(dkey)
  if cur_dsid and not seen[cur_dsid] then
    to_delete[#to_delete + 1] = cur_dsid
  end
  local any_forcible = false
  for i = 1, #to_delete do
    local sid = to_delete[i]
    local sid_bytes = encode_u48(sid)
    local sval = dict:get(kp .. "S" .. sid_bytes)
    if sval then
      local _, _, _, mname, lsuf = unpack_srecord(sval)
      if mname == metric_name and lsuf == label_suffix then
        local _, del_f = delete_series_locked(self, sid, sid_bytes, sval)
        any_forcible = any_forcible or del_f
      end
    elseif dict:get(dkey) == sid then
      dict:delete(dkey)
    end
  end

  local _, verr, forcible = bump_del_ver(self)
  release_lock(self, locked)
  if verr then
    if verr == "no memory" then
      report_eviction(self, err_msg_lru_eviction or self.full_err_msg)
    end
    return verr
  end
  if f_lock or forcible or any_forcible then
    return report_eviction(self, err_msg_lru_eviction)
  end
  return nil
end

function SeriesStore:remove(full_key, err_msg_lru_eviction)
  if type(full_key) ~= "string" then
    ngx.log(ngx.ERR, "Trying to remove non-existent key: ", tostring(full_key))
    return nil
  end
  local mname, lsuf = split_full_key(full_key)
  return self:remove_series(mname, lsuf, err_msg_lru_eviction, false)
end

function SeriesStore:remove_metric(metric_name, max_sid, lock_timeout_sec,
                                   err_msg_lru_eviction, preserve_empty, expected_metric, expected_descriptor)
  local dict = self.dict
  local kp = self.kp
  local max_pos = self:get_max_pos()

  local can_yield = ngx.get_phase and can_yield_phases[ngx.get_phase()]
  local to_delete = {}
  for pos = 1, max_pos do
    if can_yield and pos % 200 == 0 then
      ngx.sleep(0)
    end
    local sid = dict:get(kp .. "P" .. encode_u48(pos))
    if sid and (not max_sid or sid <= max_sid) then
      local sid_bytes = encode_u48(sid)
      local sval = dict:get(kp .. "S" .. sid_bytes)
      if sval and matches_removal(self, sid_bytes, sval, metric_name, preserve_empty) then
        to_delete[#to_delete + 1] = sid
      end
    end
  end

  local total = #to_delete
  if total == 0 and not (expected_metric and dict:get(kp .. "J")) then
    return nil
  end

  local batch_size = 32
  local any_forcible = false
  local last_verr
  for start_i = 1, math_max(1, total), batch_size do
    local locked, lock_err, f_lock = acquire_removal_lock(self, lock_timeout_sec, expected_metric)
    if not locked then
      if lock_err == "no memory" then
        report_eviction(self, err_msg_lru_eviction or self.full_err_msg)
      end
      return lock_err or "lock timeout"
    end
    any_forcible = any_forcible or f_lock
    if expected_descriptor ~= nil and (dict:get(kp .. "M" .. metric_name) or false) ~= expected_descriptor then
      release_lock(self, locked)
      return ERR_META_CHANGED
    end
    if expected_metric and start_i == 1 then
      invalidate_pending(self, metric_name)
    end
    local end_i = math_min(start_i + batch_size - 1, total)
    for idx = start_i, end_i do
      local sid = to_delete[idx]
      local sid_bytes = encode_u48(sid)
      local sval = dict:get(kp .. "S" .. sid_bytes)
      if sval and matches_removal(self, sid_bytes, sval, metric_name, preserve_empty) then
        local _, del_f = delete_series_locked(self, sid, sid_bytes, sval)
        any_forcible = any_forcible or del_f
      end
    end
    local _, verr, f_dv = bump_del_ver(self)
    any_forcible = any_forcible or (f_dv == true)
    if verr then
      last_verr = verr
    end
    release_lock(self, locked)
    if can_yield and end_i < total then
      ngx.sleep(0)
    end
  end
  if last_verr then
    if last_verr == "no memory" then
      report_eviction(self, err_msg_lru_eviction or self.full_err_msg)
    end
    return last_verr
  end
  if any_forcible then
    local ev_err = report_eviction(self, err_msg_lru_eviction or self.full_err_msg)
    if err_msg_lru_eviction then
      return ev_err
    end
    if self.error_metric_name and self:ensure_namespace() then
      dict:incr(self.error_metric_name, 1, 0)
    end
  end
  return nil
end

-- These directories only grow. Keep the longest snapshot readable while a
-- larger shdict string is allocated: replacing the old key can lose it on OOM.
local function read_error_names(self)
  local key = self.kp .. "E"
  local first = self.dict:get(key) or "\n"
  local second = self.dict:get(key .. "2") or "\n"
  if #first >= #second then
    return first, key .. "2"
  end
  return second, key
end

function SeriesStore:error_names()
  local names = read_error_names(self)
  local own = self.error_metric_name
  if own and not names:find("\n" .. own .. "\n", 1, true) then
    local token = acquire_lock(self, nil, true)
    if token then
      local next_key
      names, next_key = read_error_names(self)
      if not names:find("\n" .. own .. "\n", 1, true) then
        local updated = names .. own .. "\n"
        if self.schema_pending then
          self.schema_pending = not initialize_schema_locked(self)
        end
        local ok = not self.schema_pending and self.dict:safe_set(next_key, updated)
        self.error_name_pending = not ok
        names = updated
      else
        self.error_name_pending = false
      end
      release_lock(self, token)
    else
      self.error_name_pending = true
      names = names .. own .. "\n"
    end
  else
    self.error_name_pending = false
  end
  return names
end

function SeriesStore:list()
  local dict = self.dict
  local kp = self.kp
  local max_pos = self:get_max_pos()
  local out = {}
  local seen = {}
  local seen_keys = {}
  local n = 0
  for pos = 1, max_pos do
    local sid = dict:get(kp .. "P" .. encode_u48(pos))
    if sid and not seen[sid] then
      seen[sid] = true
      local sid_bytes = encode_u48(sid)
      local sval = dict:get(kp .. "S" .. sid_bytes)
      if sval then
        local _, _, has_exp, mname, lsuf = unpack_srecord(sval)
        if not has_exp or dict:get(kp .. "L" .. sid_bytes) ~= nil then
          local full_key = mname .. lsuf
          if not seen_keys[full_key] then
            seen_keys[full_key] = true
            n = n + 1
            out[n] = full_key
          end
        end
      end
    end
  end
  for name in self:error_names():gmatch("[^\n]+") do
    if not seen_keys[name] then
      out[#out + 1] = name
    end
  end
  return out
end

function SeriesStore:sync()
  return self:get_max_pos()
end

local function scan_and_reclaim_expired(self)
  local dict = self.dict
  local kp = self.kp
  local max_pos = self:get_max_pos()
  local batch = {}
  local batch_n = 0
  local skipped_series = 0
  local first_batch_logged = 0
  local last_skip_err
  local had_forcible = false
  local had_oom_skip = false
  local had_err = false

  local function finalize_cleanup_errors()
    if not self:ensure_namespace() then
      return
    end
    if had_forcible or had_oom_skip then
      report_eviction(self, self.full_err_msg)
    end
    if (had_forcible or had_err or skipped_series > 0) and self.error_metric_name then
      dict:incr(self.error_metric_name, 1, 0)
    end
  end

  local function flush_expired_batch()
    if batch_n == 0 then
      return
    end
    local locked, lerr, f_lock = acquire_lock(self)
    if locked then
      if f_lock then
        had_forcible = true
      end
      local reclaimed_any = false
      for i = 1, batch_n do
        local bsid = batch[i]
        local bsb = encode_u48(bsid)
        local sval2 = dict:get(kp .. "S" .. bsb)
        if sval2 and string_byte(sval2, 8) == 1
            and dict:get(kp .. "L" .. bsb) == nil then
          local deleted, del_f = delete_series_locked(self, bsid, bsb, sval2)
          if deleted then
            reclaimed_any = true
          end
          if del_f then
            had_forcible = true
          end
        end
        batch[i] = nil
      end
      if reclaimed_any then
        local _, verr, f_dv = bump_del_ver(self)
        if f_dv then
          had_forcible = true
        end
        if verr then
          had_err = true
        end
      end
      release_lock(self, locked)
    else
      last_skip_err = lerr
      had_err = true
      if lerr == "no memory" then
        had_oom_skip = true
      end
      if skipped_series == 0 then
        first_batch_logged = batch_n
        ngx.log(ngx.ERR, "skipping expired series cleanup batch (" .. batch_n ..
          " series): " .. tostring(lerr))
      end
      skipped_series = skipped_series + batch_n
      for i = 1, batch_n do
        batch[i] = nil
      end
    end
    batch_n = 0
  end

  for pos = 1, max_pos do
    if pos > 1 and (pos - 1) % REMOVE_EXPIRED_KEYS_YIELD_EVERY == 0 then
      flush_expired_batch()
      ngx.sleep(0)
      if ngx.worker.exiting and ngx.worker.exiting() then
        if skipped_series > first_batch_logged then
          ngx.log(ngx.ERR, "skipped " .. skipped_series ..
            " expired series in total during cleanup: " .. tostring(last_skip_err))
        end
        finalize_cleanup_errors()
        return
      end
    end

    local sid = dict:get(kp .. "P" .. encode_u48(pos))
    if sid then
      local sid_bytes = encode_u48(sid)
      local sval = dict:get(kp .. "S" .. sid_bytes)
      if sval then
        local _, _, has_exp = unpack_srecord(sval)
        if has_exp and dict:get(kp .. "L" .. sid_bytes) == nil then
          batch_n = batch_n + 1
          batch[batch_n] = sid
          if batch_n >= RECLAIM_LOCK_BATCH_SIZE then
            flush_expired_batch()
          end
        end
      end
    end
  end

  flush_expired_batch()
  if skipped_series > first_batch_logged then
    ngx.log(ngx.ERR, "skipped " .. skipped_series ..
      " expired series in total during cleanup: " .. tostring(last_skip_err))
  end
  finalize_cleanup_errors()
end

function SeriesStore:remove_expired_keys()
  if self.removing or not self:ensure_namespace() then
    return
  end

  local dict = self.dict
  if not self.has_expiring_entries then
    if not dict:get(self.has_exp_key) then
      return
    end
    self.has_expiring_entries = true
  elseif not dict:get(self.has_exp_key) then
    local set_fn = dict.safe_set or dict.set
    set_fn(dict, self.has_exp_key, true)
  end

  self.removing = true
  local ok, err = pcall(scan_and_reclaim_expired, self)
  self.removing = false

  if not ok then
    ngx.log(ngx.ERR, "failed to remove expired keys: ", tostring(err))
    if self.error_metric_name and self:ensure_namespace() then
      dict:incr(self.error_metric_name, 1, 0)
    end
  end

  if not self:ensure_namespace() or not self.auto_flush_expired
      or not dict.flush_expired or (ngx.worker.exiting and ngx.worker.exiting()) then
    return
  end

  if dict.safe_add then
    local added, add_err = dict:safe_add(self.flush_marker, true, self.flush_marker_ttl)
    if added or add_err == "no memory" then
      dict:flush_expired()
    end
  else
    dict:flush_expired()
  end
end

function SeriesStore:stats()
  local dict = self.dict
  return {
    active_series = dict:get(self.active_cnt_key) or 0,
    max_pos = self:get_max_pos(),
    free_positions = dict:get(self.free_top_key) or 0,
    next_sid = dict:get(self.next_sid_key) or 0,
    capacity_bytes = dict.capacity and dict:capacity() or nil,
    free_bytes = dict.free_space and dict:free_space() or nil,
  }
end

return SeriesStore
