-- vim: ts=2:sw=2:sts=2:expandtab
luaunit = require("luaunit")
rex_pcre2 = require("rex_pcre2")
package.loaded["resty.core.shdict"] = {has_atomic_ownership = true}

local namespace_seq = 0
package.loaded["resty.random"] = {bytes = function(n)
  namespace_seq = namespace_seq + 1
  return string.format("%0" .. n .. "d", namespace_seq)
end}

-- Simple implementation of a nginx shared dictionary
local SimpleDict = {}
SimpleDict.__index = SimpleDict

local function is_forcible_kv(self, k, v)
  local ks = tostring(k or "")
  local vs = tostring(v or "")
  if ks:find("willnotfit", 1, true) or vs:find("willnotfit", 1, true) then
    return true
  end
  if self.forcible_keys and self.forcible_keys[k] then
    return true
  end
  return false
end

local function dict_now(self)
  return self.now_fn and self.now_fn() or os.time()
end

function SimpleDict:set(k, v, exptime)
  local forcible = is_forcible_kv(self, k, v)
  if not self.dict then
    self.dict = {}
  end
  if v == nil then
    self.dict[k] = nil
  else
    local expired = exptime and exptime > 0 and (dict_now(self) + exptime) or nil
    self.dict[k] = {value = v, expired = expired}
  end
  return true, nil, forcible
end

function SimpleDict:replace(k, v, exptime)
  if self:get(k) == nil then
    return false, "not found", false
  end
  return self:set(k, v, exptime)
end

function SimpleDict:add(k, v, exptime)
  local forcible = is_forcible_kv(self, k, v)
  if self:get(k) ~= nil then
    return false, "exists", false
  end
  self:set(k, v, exptime)
  return true, nil, forcible
end

function SimpleDict:safe_add(k, v, exptime)
  if self.no_memory or (self.free_bytes ~= nil and self.free_bytes <= 0) then
    return nil, "no memory", false
  end
  local ok, err, forcible = self:add(k, v, exptime)
  return ok, err, forcible
end

function SimpleDict:incr(k, v, init)
  local forcible = is_forcible_kv(self, k, v)
  if not self.dict then
    self.dict = {}
  end
  local e = self.dict[k]
  if not e or (e["expired"] and e["expired"] < dict_now(self)) then
    if init == nil then
      return nil, "not found", false
    end
    self.dict[k] = {value = init}
    e = self.dict[k]
  end
  e["value"] = e["value"] + (v or 1)
  return e["value"], nil, forcible
end

function SimpleDict:get(k)
  if self.missing_keys and self.missing_keys[k] then
    return nil, nil
  end
  if self.error_keys and self.error_keys[k] then
    return nil, self.error_keys[k]
  end
  if not self.dict then
    self.dict = {}
  end
  local e = self.dict[k]
  if not e or (e["expired"] and e["expired"] < dict_now(self)) then
    return nil, nil
  end
  return e["value"], nil
end

function SimpleDict:get_stale(k)
  local e = self.dict and self.dict[k]
  if not e then
    return nil
  end
  return e.value, nil, e.expired ~= nil and e.expired < dict_now(self)
end

function SimpleDict:get_keys()
  local keys = {}
  for key in pairs(self.dict or {}) do
    if self:get(key) ~= nil then
      keys[#keys + 1] = key
    end
  end
  return keys
end

function SimpleDict:delete(k)
  if self.dict then
    self.dict[k] = nil
  end
end

function SimpleDict:expire(k, exptime)
  if not self.dict or not self.dict[k] then
    return nil, "not found"
  end
  self.dict[k]["expired"] = exptime ~= 0 and (dict_now(self) + exptime) or nil
  return true
end

function SimpleDict:compare_expire(k, value, exptime)
  assert(exptime == nil, "the index releases locks without an expiration")
  if type(value) ~= "string" then
    return nil, "bad value type"
  end
  local e = self.dict and self.dict[k]
  if not e or e.value ~= value or (e.expired and e.expired <= dict_now(self)) then
    return nil, "lock ownership lost"
  end
  self.dict[k] = nil
  return true
end

function SimpleDict:flush_all()
  if not self.dict then
    return
  end
  local past = dict_now(self) - 1
  for _, v in pairs(self.dict) do
    v["expired"] = past
  end
end

function SimpleDict:flush_expired(n)
  if not self.dict then
    self.dict = {}
  end
  local flushed = 0
  local now = dict_now(self)
  for k, v in pairs(self.dict) do
    if v["expired"] and v["expired"] < now then
      self.dict[k] = nil
      flushed = flushed + 1
      if n and n > 0 and flushed >= n then
        break
      end
    end
  end
  return flushed
end

function SimpleDict:capacity()
  return self.cap_bytes or (10 * 1048576)
end

function SimpleDict:free_space()
  if self.free_bytes ~= nil then
    return self.free_bytes
  end
  return self:capacity()
end

function SimpleDict:safe_set(k, v, exptime)
  if self.no_memory or (self.free_bytes ~= nil and self.free_bytes <= 0) then
    return nil, "no memory", false
  end
  local ok, err, forcible = self:set(k, v, exptime)
  return ok, err, forcible
end

function SimpleDict:ttl(k)
  local e = self.dict and self.dict[k]
  if not e then
    return nil, "not found"
  end
  if not e["expired"] then
    return 0
  end
  return e["expired"] - dict_now(self)
end

local function sleep(n)
  local t0 = os.time()
  while os.time() - t0 <= n do end
end

-- Global nginx object
local Nginx = {}
Nginx.__index = Nginx
-- A deterministic hash for exercising both fingerprint matches and collisions.
function Nginx.crc32_short(value)
  local h = 5381
  for i = 1, #value do
    h = (h * 33 + value:byte(i)) % 4294967296
  end
  return h
end
Nginx.ERR = {}
Nginx.WARN = {}
Nginx.INFO = {}
Nginx.DEBUG = {}
Nginx.header = {}
function Nginx.log(level, ...)
  if level == ngx.DEBUG or level == ngx.INFO then
    return
  end
  if not ngx.logs then
    ngx.logs = {}
  end
  table.insert(ngx.logs, table.concat({...}, " "))
end
function Nginx.print(printed)
  if not ngx.printed then
    ngx.printed = {}
  end
  for str in string.gmatch(table.concat(printed, ""), "([^\n]+)") do
    table.insert(ngx.printed, str)
  end
end
Nginx.worker = {}
function Nginx.worker.pid()
  return 12345
end
function Nginx.worker.id()
  return 0
end
function Nginx.worker.count()
  return 1
end
function Nginx.worker.exiting()
  return false
end
function Nginx.sleep() end
function Nginx.now()
  return os.time()
end
Nginx.timer = {}
function Nginx.timer.every(_, _, _)
  return true
end
function Nginx.timer.at(_, _, _)
  return true
end
function Nginx.get_phase()
  return "init_worker"
end
Nginx.re = {}
function Nginx.re.match(subject, regexp, _)
  local result = {rex_pcre2.match(subject, regexp)}
  if result[1] == nil or result[1] == false then
    return nil, nil
  end
  return result, nil
end
function Nginx.re.gsub(subject, regexp, replace, _)
  local result, _, substitutions = rex_pcre2.gsub(subject, regexp, replace)
  return result, substitutions, nil
end

ngx = setmetatable({shared = {}}, Nginx)

local function find_idx(tbl, element)
  for idx, value in pairs(tbl) do
    if value == element then
      return idx
    end
  end
end

-- Parses Prometheus exposition text into `{ [sample_name] = numeric_value }`
-- while asserting zero duplicate sample lines and monotonic histogram buckets.
local function parse_samples(p, options)
  local lines = p:metric_data(options)
  local map = {}
  local last_hpref, last_hval = nil, -1
  for _, line in ipairs(lines) do
    if line:sub(1, 1) ~= "#" then
      local sp = line:find(" [^ ]+\n?$")
      assert(sp ~= nil, "malformed sample line: " .. line)
      local k = line:sub(1, sp - 1)
      local vstr = line:sub(sp + 1):gsub("\n$", "")
      local v = tonumber(vstr)
      luaunit.assertNil(map[k])
      map[k] = v

      local bpos = k:find("_bucket{", 1, true)
      if bpos then
        local lepos = k:find('le="', bpos, true)
        if lepos then
          local hpref = k:sub(1, lepos - 1)
          if hpref == last_hpref then
            luaunit.assertTrue(v >= last_hval)
            last_hval = v
          else
            last_hpref = hpref
            last_hval = v
          end
        end
      else
        last_hpref = nil
      end
    end
  end
  return map
end

TestPrometheus = {}
function TestPrometheus:setUp()
  self.dict = setmetatable({}, SimpleDict)
  ngx.shared.metrics = self.dict
  self.p = require("prometheus").init("metrics")
  self.counter1 = self.p:counter("metric1", "Metric 1")
  self.counter2 = self.p:counter("metric2", "Metric 2", {"f2", "f1"})
  self.counter3 = self.p:counter("metric3", "Metric 3", {"f3"})
  self.counter4 = self.p:counter("metric4", "Metric 4", {"f1", "f2", "f3"})
  self.gauge1 = self.p:gauge("gauge1", "Gauge 1")
  self.gauge2 = self.p:gauge("gauge2", "Gauge 2", {"f2", "f1"})
  self.hist1 = self.p:histogram("l1", "Histogram 1")
  self.hist2 = self.p:histogram("l2", "Histogram 2", {"var", "site"})
  self.counter_exp = self.p:counter("metric_exp", "Metric expire", nil, 1)
  self.gauge_exp = self.p:gauge("gauge_exp", "Gauge expire", nil, 1)
  self.gauge_exp_2 = self.p:gauge("gauge_exp_2", "Gauge expire 2", nil, 1)
  self.hist_exp = self.p:histogram("l_exp", "Histogram expire", nil, nil, 1)
  self.counter_exp_2 = self.p:counter("metric_exp2", "Metric expire 2", nil, 1)
end

function TestPrometheus.tearDown()
  ngx.logs = nil
  ngx.printed = nil
end

function TestPrometheus:testInit()
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testInitOptions()
  self.dict = setmetatable({}, SimpleDict)
  ngx.shared.metrics = self.dict

  local p1 = require("prometheus").init("metrics")
  assert(p1.prefix == "")
  assert(p1.sync_interval == 1)
  assert(p1.error_metric_name == "nginx_metric_errors_total")

  local p2 = require("prometheus").init("metrics", "test_pref_")
  assert(p2.prefix == "test_pref_")
  assert(p2.sync_interval == 1)
  assert(p2.error_metric_name == "nginx_metric_errors_total")

  local p3 = require("prometheus").init("metrics", {sync_interval = 3})
  assert(p3.prefix == "")
  assert(p3.sync_interval == 3)
  assert(p3.error_metric_name == "nginx_metric_errors_total")

  local p4 = require("prometheus").init("metrics", {
    prefix = "foo", sync_interval = 3, error_metric_name = "foobar"})
  assert(p4.prefix == "foo")
  assert(p4.sync_interval == 3)
  assert(p4.error_metric_name == "foobar")
  assert(p4.remove_expired_keys_interval ~= 0 and p4.remove_expired_keys_interval ~= "")

  local p5 = require("prometheus").init("metrics", {remove_expired_keys_interval = 3})
  assert(p5.remove_expired_keys_interval == 3)

  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testErrorMetricLabels()
  local p = require("prometheus").init("metrics", {
    prefix = "pre_", error_metric_name = "errors_total",
  })
  p:counter("requests", "Requests"):inc(3)
  p:log_error("boom")
  ngx.logs = nil

  local output = table.concat(p:metric_data({
    error_metric_labels = {instance = 'i"1', group = 12},
  }))
  luaunit.assertStrContains(output, "# TYPE pre_errors_total counter\n")
  luaunit.assertStrContains(output, 'pre_errors_total{group="12",instance="i\\"1"} 1\n')
  luaunit.assertStrContains(output, "\npre_requests 3\n")
  luaunit.assertNotStrContains(output, "pre_errors_total 1")

  ngx.printed = nil
  p:collect({error_metric_labels = {active = false}})
  luaunit.assertNotNil(find_idx(ngx.printed, 'pre_errors_total{active="false"} 1'))
  local bare = table.concat(p:metric_data())
  luaunit.assertStrContains(bare, "\npre_errors_total 1\n")
  luaunit.assertEquals(table.concat(p:metric_data({error_metric_labels = {}})), bare)
  luaunit.assertEquals(self.dict:get("errors_total"), 1)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus.testPeerErrorNamesAndLabels()
  local lib = require("prometheus")
  local a = lib.init("metrics", {prefix = "reader_"})
  local b = lib.init("metrics", {error_metric_name = "other_errors"})
  lib.init("metrics", {error_metric_name = "other_errors"})
  b:log_error("diagnostic")
  local names = a.key_index:list()
  table.sort(names)
  luaunit.assertEquals(names, {"nginx_metric_errors_total", "other_errors"})
  luaunit.assertEquals(a:stats().active_series, 0)
  local options = {error_metric_labels = {zone = "one"}}
  local samples = parse_samples(a, options)
  luaunit.assertEquals(samples.reader_other_errors, 1)
  luaunit.assertEquals(samples['reader_nginx_metric_errors_total{zone="one"}'], 0)
  options.label_filter = {name = "zone", value = "two"}
  luaunit.assertEquals(parse_samples(a, options), {reader_other_errors = 1})
  luaunit.assertEquals(table.concat(a:metric_data(options)), "reader_other_errors 1\n")
  a:gauge("other_errors"):set(11)
  luaunit.assertEquals(parse_samples(a).reader_other_errors, 11)
end

function TestPrometheus:testPeerErrorNamesSurviveFailedRegistration()
  local lib, a, dict = require("prometheus"), self.p, self.dict
  local b = lib.init("metrics", {error_metric_name = "other_errors"})
  b:log_error("diagnostic")
  local save = dict.safe_set
  dict.safe_set = function(sd, key, value, ...)
    if type(value) == "string" and value:find("\nfull_errors\n", 1, true) then
      -- OpenResty can remove the old string before a larger allocation fails.
      sd:delete(key)
      return nil, "no memory"
    end
    return save(sd, key, value, ...)
  end
  local c = lib.init("metrics", {error_metric_name = "full_errors"})
  luaunit.assertEquals(parse_samples(a).other_errors, 1)
  dict.safe_set = save
  c._counter:sync()
  luaunit.assertEquals(parse_samples(a).full_errors, 0)

  assert(dict:add(a.key_index.lock_key, 1234, 5))
  local d = lib.init("metrics", {error_metric_name = "busy_errors"})
  luaunit.assertEquals(parse_samples(a).other_errors, 1)
  dict:delete(a.key_index.lock_key)
  d._counter:sync()
  luaunit.assertEquals(parse_samples(a).busy_errors, 0)
  luaunit.assertEquals(a:stats().active_series, 0)
end

function TestPrometheus:testInvalidErrorMetricLabels()
  self.counter1:inc(3)
  local cases = {
    {false, "must be a table"},
    {{"value"}, "keys must be strings"},
    {{["bad-name"] = "value"}, "label name 'bad-name' is invalid"},
    {{le = "value"}, "Invalid label name 'le'"},
    {{instance = {}}, "invalid error metric label value for instance"},
  }
  for i, case in ipairs(cases) do
    ngx.logs = nil
    local output = table.concat(self.p:metric_data({error_metric_labels = case[1]}))
    luaunit.assertStrContains(output, "\nnginx_metric_errors_total " .. i .. "\n")
    luaunit.assertStrContains(output, "\nmetric1 3\n")
    luaunit.assertEquals(#ngx.logs, 1)
    luaunit.assertStrContains(ngx.logs[1], case[2])
  end
end

function TestPrometheus:testMetricDataLabelFilter()
  local p = self.p
  local requests = p:gauge("requests", "Requests", {"route", "instance_id"})
  local duration = p:histogram("duration", "Duration", {"instance_id"}, {0.1, 1})
  local other = p:gauge("other", "Other", {"remote_instance_id", "route"})
  p:gauge("unlabelled", "Unlabelled"):set(5)
  p:gauge("retired", "Retired", {"instance_id"}):set(6, {"old"})

  local current = 'new"\\\n'
  requests:set(1, {"a", current})
  requests:set(2, {"a", current .. "suffix"})
  requests:set(3, {"a", "old"})
  duration:observe(0.5, {current})
  duration:observe(0.7, {"old"})
  other:set(4, {"old", 'request{instance_id="old",instance_id="old"'})
  p:log_error("test")

  local options = {
    label_filter = {name = "instance_id", value = current},
    error_metric_labels = {instance_id = current},
  }
  local output = table.concat(p:metric_data(options))
  local expected_label = 'instance_id="new\\"\\\\\\n"'
  luaunit.assertStrContains(output, 'requests{route="a",' .. expected_label .. '} 1\n')
  luaunit.assertStrContains(output, "# TYPE duration histogram\n")
  luaunit.assertStrContains(output, "duration_bucket{" .. expected_label .. ',le="+Inf"} 1\n')
  luaunit.assertStrContains(output, "duration_count{" .. expected_label .. "} 1\n")
  luaunit.assertStrContains(output, "duration_sum{" .. expected_label .. "} 0.5\n")
  luaunit.assertNotStrContains(output, 'duration_bucket{instance_id="old"')
  luaunit.assertNotStrContains(output, 'duration_count{instance_id="old"')
  luaunit.assertNotStrContains(output, 'duration_sum{instance_id="old"')
  luaunit.assertNotStrContains(output, "suffix")
  luaunit.assertNotStrContains(output, "retired")
  luaunit.assertStrContains(output, 'other{remote_instance_id="old",route=')
  luaunit.assertStrContains(output, "\nunlabelled 5\n")
  luaunit.assertStrContains(output, "nginx_metric_errors_total{" .. expected_label .. "} 1\n")

  options.label_filter.value = "old"
  output = table.concat(p:metric_data(options))
  luaunit.assertStrContains(output, 'requests{route="a",instance_id="old"} 3\n')
  luaunit.assertNotStrContains(output, expected_label)
  luaunit.assertNotStrContains(output, "nginx_metric_errors_total")
  luaunit.assertStrContains(table.concat(p:metric_data()), 'retired{instance_id="old"} 6\n')
end

function TestPrometheus:testMetricDataLabelFilterUsesFieldBoundaries()
  local p = self.p
  p:gauge("without_instance", "Without instance", {"route"}):set(3, {"books,instance_id="})
  local gauge = p:gauge("with_instance", "With instance", {"route", "instance_id"})
  local route = 'books"\\,instance_id='
  gauge:set(5, {route, "local"})
  gauge:set(7, {route, "remote"})

  local output = table.concat(
    p:metric_data({label_filter = {name = "instance_id", value = "local"}}))
  luaunit.assertStrContains(output, 'without_instance{route="books,instance_id="} 3\n')
  luaunit.assertStrContains(output, ',instance_id="local"} 5\n')
  luaunit.assertNotStrContains(output, ',instance_id="remote"}')
end

function TestPrometheus:testInitWorker()
  self.dict = setmetatable({}, SimpleDict)
  ngx.shared.metrics = self.dict

  local p1 = require("prometheus").init("metrics")
  p1:init_worker(3)

  luaunit.assertEquals(#ngx.logs, 1)
  luaunit.assertStrContains(ngx.logs[1], "do not explicitly call init_worker")
end

function TestPrometheus.testErrorUnitialized()
  local p = require("prometheus")
  p:counter("metric1")
  p:histogram("metric2")
  p:gauge("metric3")
  p:metric_data()

  luaunit.assertEquals(#ngx.logs, 4)
end

function TestPrometheus.testErrorUnknownDict()
  local pok, perr = pcall(require("prometheus").init, "nonexistent")
  luaunit.assertEquals(pok, false)
  luaunit.assertStrContains(perr, "does not seem to exist")
end

function TestPrometheus:testInfiniteGaugeSamples()
  local g = self.p:gauge("extended_gauge", nil, {"side"})
  g:set(math.huge, {"upper"})
  g:inc(-math.huge, {"lower"})
  local raw = table.concat(self.p:metric_data())
  luaunit.assertStrContains(raw, 'extended_gauge{side="upper"} +Inf\n')
  luaunit.assertStrContains(raw, 'extended_gauge{side="lower"} -Inf\n')
  luaunit.assertStrContains(raw, "nginx_metric_errors_total 0\n")
  luaunit.assertNil(self.p:gauge("bad_ttl", nil, nil, math.huge))
end

function TestPrometheus:testDirectoryOOMLogsOverflowWithoutDoubleCounting()
  local p = require("prometheus").init("metrics", {on_full = "overflow"})
  local c = p:counter("admission_failure", nil, {"k"})
  local set = self.dict.safe_set
  self.dict.safe_set = function(d, k, ...)
    if k == p.key_index.kp .. 'Dadmission_failure\0{k="lost"}' then
      return nil, "no memory", false
    end
    return set(d, k, ...)
  end
  c:inc(7, {"lost"})
  self.dict.safe_set = set
  local samples = parse_samples(p)
  luaunit.assertEquals(samples['admission_failure{k="__overflow__"}'], 7)
  luaunit.assertNil(samples['admission_failure{k="lost"}'])
  luaunit.assertEquals(samples.nginx_metric_errors_total, 1)
  local logs = table.concat(ngx.logs or {}, "\n")
  luaunit.assertStrContains(logs, "admission_failure")
  luaunit.assertStrContains(logs, "no memory")
end

function TestPrometheus.testPolicyOverflowDoesNotLogStorageFailure()
  local p = require("prometheus").init("metrics", {on_full = "overflow", max_series_per_metric = 2})
  local c = p:counter("policy_overflow", nil, {"k"})
  c:inc(1, {"first"})
  ngx.logs = {}
  c:inc(7, {"over_limit"})
  local samples = parse_samples(p)
  luaunit.assertEquals(samples['policy_overflow{k="__overflow__"}'], 7)
  luaunit.assertEquals(samples.nginx_metric_errors_total, 1)
  luaunit.assertEquals(ngx.logs, {})
end

function TestPrometheus:testErrorNoMemoryGaugeSet()
  local gauge3 = self.p:gauge("willnotfitk")
  self.counter1:inc(5)
  gauge3:set(111)

  local samples = parse_samples(self.p)
  luaunit.assertEquals(samples["metric1"], 5)
  luaunit.assertTrue(samples["nginx_metric_errors_total"] >= 1)
  luaunit.assertEquals(samples["willnotfitk"], 111)
  luaunit.assertTrue(#ngx.logs >= 1)
end

function TestPrometheus:testErrorNoMemoryGaugeInc()
  local gauge3 = self.p:gauge("willnotfitk")
  self.counter1:inc(5)
  gauge3:inc(111)

  local samples = parse_samples(self.p)
  luaunit.assertEquals(samples["metric1"], 5)
  luaunit.assertTrue(samples["nginx_metric_errors_total"] >= 1)
  luaunit.assertEquals(samples["willnotfitk"], 111)
  luaunit.assertTrue(#ngx.logs >= 1)
end

function TestPrometheus:testErrorNoMemoryCounter()
  local counter = self.p:counter("willnotfitk")
  self.counter1:inc(5)
  counter:inc(11)

  local samples = parse_samples(self.p)
  luaunit.assertEquals(samples["metric1"], 5)
  luaunit.assertTrue(samples["nginx_metric_errors_total"] >= 1)
  luaunit.assertEquals(samples["willnotfitk"], 11)
  luaunit.assertTrue(#ngx.logs >= 1)
end

function TestPrometheus:testErrorInvalidMetricName()
  self.p:histogram("name with a space", "Histogram")
  self.p:gauge("nonprintable\004characters", "Gauge")
  self.p:counter("0startswithadigit", "Counter")
  self.p:counter("__ngx_prom__usesinternalprefix", "Counter no.2")

  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 4)
  luaunit.assertEquals(#ngx.logs, 4)
end

function TestPrometheus:testErrorInvalidLabels()
  self.p:histogram("hist1", "Histogram", {"le"})
  self.p:gauge("count1", "Gauge", {"le"})
  self.p:counter("count1", "Counter", {"foo\002"})

  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 3)
  luaunit.assertEquals(#ngx.logs, 3)
end

function TestPrometheus:testErrorDuplicateMetrics()
  self.p:counter("metric1", "Another metric 1")
  self.p:counter("l1_count", "Conflicts with Histogram 1")
  self.p:counter("l2_sum", "Conflicts with Histogram 2")
  self.p:counter("l2_bucket", "Conflicts with Histogram 2")
  self.p:gauge("metric1", "Conflicts with Metric 1")
  self.p:histogram("l1", "Conflicts with Histogram 1")
  self.p:histogram("metric2", "Conflicts with Metric 2")
  self.p:counter("metric_A_count", "Metric ending with _count")
  self.p:histogram("metric_A", "Conflicts with metric_A_count")
  self.p:counter("metric_B_sum", "Metric ending with _sum")
  self.p:histogram("metric_B", "Conflicts with metric_B_sum")
  self.p:counter("metric_C_bucket", "Metric ending with _bucket")
  self.p:histogram("metric_C", "Conflicts with metric_C_bucket")
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 10)
  luaunit.assertEquals(#ngx.logs, 10)
end

function TestPrometheus:testErrorNegativeValue()
  self.counter1:inc(-5)

  local samples = parse_samples(self.p)
  luaunit.assertEquals(samples["metric1"], nil)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 1)
  luaunit.assertEquals(#ngx.logs, 1)
end

function TestPrometheus:testErrorIncorrectLabels()
  self.counter1:inc(1, {"should-be-no-labels"})
  self.counter2:inc(1, {"too-few-labels"})
  self.counter2:inc(1, {nil, "v"})
  self.counter2:inc(1, {"v", nil})
  self.counter2:inc(1)
  self.counter3:inc(1, {nil})
  self.counter4:inc(1, {"one", nil, "three"})
  self.gauge1:set(1, {"should-be-no-labels"})
  self.gauge2:set(1, {"too-few-labels"})
  self.gauge2:set(1)
  self.hist2:observe(1, {"too", "many", "labels"})
  self.hist2:observe(1, {nil, "label"})
  self.hist2:observe(1, {"label", nil})

  local samples = parse_samples(self.p)
  luaunit.assertEquals(samples["metric1"], nil)
  luaunit.assertEquals(samples["l1_count"], nil)
  luaunit.assertEquals(samples["gauge1"], nil)
  luaunit.assertEquals(samples["gauge2"], nil)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 13)
  luaunit.assertEquals(#ngx.logs, 13)
end

function TestPrometheus:testNumericLabelValues()
  self.counter2:inc(1, {0, 15.5})
  self.gauge2:set(1, {0, 15.5})
  self.hist2:observe(1, {-3, 90000})

  local samples = parse_samples(self.p)
  luaunit.assertEquals(samples['metric2{f2="0",f1="15.5"}'], 1)
  luaunit.assertEquals(samples['gauge2{f2="0",f1="15.5"}'], 1)
  luaunit.assertEquals(samples['l2_sum{var="-3",site="90000"}'], 1)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testMultibyteLabelValues()
  self.counter2:inc(1, {"foo", "baz\189\166qux"})
  self.counter2:inc(1, {"bad1\195\195bad", "bad2\224\161\209bad"})
  self.counter2:inc(1, {"bad3\240\144\129\192bad", "bad4\242\129\210bad"})
  self.counter2:inc(1, {"¢€𤭢", "Pay in €. Thanks."})
  self.gauge2:set(1, {"z\001", "\002"})
  self.gauge2:set(1, {"\224\143\175", "\237\129\128"})
  self.hist2:observe(1, {"\166omg", "fooшbar"})
  self.hist2:observe(1, {"\244\143\143\143", "\244"})

  local samples = parse_samples(self.p)
  luaunit.assertEquals(samples['metric2{f2="foo",f1="baz"}'], 1)
  luaunit.assertEquals(samples['metric2{f2="bad1",f1="bad2"}'], 1)
  luaunit.assertEquals(samples['metric2{f2="bad3",f1="bad4"}'], 1)
  luaunit.assertEquals(samples['metric2{f2="¢€𤭢",f1="Pay in €. Thanks."}'], 1)
  luaunit.assertEquals(samples['gauge2{f2="z\001",f1="\002"}'], 1)
  luaunit.assertEquals(samples['gauge2{f2="",f1="\237\129\128"}'], 1)
  luaunit.assertEquals(samples['l2_sum{var="",site="fooшbar"}'], 1)
  luaunit.assertEquals(samples['l2_sum{var="\244\143\143\143",site=""}'], 1)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testNoValues()
  self.counter1:inc()
  self.gauge1:set()
  self.hist1:observe()

  local samples = parse_samples(self.p)
  luaunit.assertEquals(samples["metric1"], 1)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 2)
  luaunit.assertEquals(#ngx.logs, 2)
end

function TestPrometheus:testCounters()
  self.counter1:inc()
  self.counter1:inc(4)
  self.counter2:inc(1, {"v2", "v1"})
  self.counter2:inc(3, {"v2", "v1"})

  local samples = parse_samples(self.p)
  luaunit.assertEquals(samples["metric1"], 5)
  luaunit.assertEquals(samples['metric2{f2="v2",f1="v1"}'], 4)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testBufferedCounterExpiry()
  local counter = self.p._counter
  counter:incr("pending_nil", 1, 60)
  counter:incr("pending_nil", 2)
  counter:incr("pending_zero", 1, 60)
  counter:incr("pending_zero", 0, 0)
  counter:incr("pending_ttl", 1, 60)
  counter:incr("pending_ttl", nil, 120)

  local before = os.time()
  luaunit.assertTrue(counter:sync())
  luaunit.assertEquals(self.dict:get("pending_nil"), 3)
  luaunit.assertEquals(self.dict:ttl("pending_nil"), 0)
  luaunit.assertEquals(self.dict:get("pending_zero"), 1)
  luaunit.assertEquals(self.dict:ttl("pending_zero"), 0)
  luaunit.assertEquals(self.dict:get("pending_ttl"), 2)
  local expiry = self.dict.dict.pending_ttl.expired
  luaunit.assertTrue(expiry >= before + 120 and expiry <= os.time() + 120)

  counter:incr("pending_ttl", 0.5)
  luaunit.assertTrue(counter:sync())
  luaunit.assertEquals(self.dict:get("pending_ttl"), 2.5)
  luaunit.assertEquals(self.dict.dict.pending_ttl.expired, expiry)

  counter:incr("pending_ttl", 0, 0)
  luaunit.assertTrue(counter:sync())
  luaunit.assertEquals(self.dict:get("pending_ttl"), 2.5)
  luaunit.assertEquals(self.dict:ttl("pending_ttl"), 0)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testRenewalFailurePreservesPendingCounter()
  local d = self.dict
  d.now_fn = function() return 50 end
  local c = self.p:counter("renew_oom", "Counter with a live lease", nil, 2)
  c:inc(10)
  self.p._counter:sync()
  c:inc(5)
  local _, entry = next(c.lookup)
  local lease = self.p.key_index.kp .. "L" .. entry.sid_bytes
  d:expire(lease, 0.02)
  local lock = self.p.key_index.lock_key
  local failures = 0
  function d.add(dict, k, ...)
    if k == lock then
      failures = failures + 1
      return nil, "no memory"
    end
    return SimpleDict.add(dict, k, ...)
  end
  c:inc(3)
  d.add = nil
  luaunit.assertEquals(failures, 1)
  luaunit.assertEquals(parse_samples(self.p).renew_oom, 15)
end

function TestPrometheus:testPermanentUpgradeDuringLeaseFlush()
  local d = self.dict
  local c = self.p:counter("upgrade_while_flushing", nil, nil, 60)
  local peer = require("prometheus").init("metrics")
  local permanent = peer:counter(c.name)
  c:inc(5)
  local _, entry = next(c.lookup)
  local lease = self.p.key_index.kp .. "L" .. entry.sid_bytes
  local upgraded = false
  function d.get(dict, k)
    if k == lease and not upgraded then
      upgraded = true
      permanent:inc(1)
    end
    return SimpleDict.get(dict, k)
  end
  self.p._counter:sync()
  d.get = nil
  luaunit.assertTrue(upgraded)
  luaunit.assertEquals(parse_samples(self.p)[c.name], 6)
end

local function setAfterDelayedTimerResume(self, release)
  local lock = self.p.key_index.lock_key
  self.dict:set(lock, "other")
  local saved_now, saved_phase, saved_sleep = ngx.now, ngx.get_phase, ngx.sleep
  local t, sleeps = 100, 0
  ngx.now = function() return t end
  ngx.get_phase = function() return "timer" end
  ngx.sleep = function()
    sleeps = sleeps + 1
    if release then self.dict:delete(lock) end
    -- The worker resumes after the 2 s deadline, e.g. after a long pause.
    t = t + 3
  end
  local ran, ok, err = pcall(self.gauge1.set, self.gauge1, 42)
  ngx.now, ngx.get_phase, ngx.sleep = saved_now, saved_phase, saved_sleep
  assert(ran, ok)
  luaunit.assertEquals(sleeps, 1)
  return ok, err
end

function TestPrometheus:testTimerRetriesReleasedIndexLockAfterDeadline()
  local ok, err = setAfterDelayedTimerResume(self, true)
  luaunit.assertTrue(ok)
  luaunit.assertNil(err)
  luaunit.assertNil(self.dict:get(self.p.key_index.lock_key))
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)
  luaunit.assertEquals(parse_samples(self.p).gauge1, 42)
end

function TestPrometheus:testTimerTimesOutOnBusyIndexLockAfterDeadline()
  local ok, err = setAfterDelayedTimerResume(self, false)
  luaunit.assertNil(ok)
  luaunit.assertEquals(err, "Failed to acquire series index lock: lock timeout")
  luaunit.assertEquals(self.dict:get(self.p.key_index.lock_key), "other")
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 1)
  self.dict:delete(self.p.key_index.lock_key)
  luaunit.assertNil(parse_samples(self.p).gauge1)
end

-- Another process releases the index lock after `held_for` seconds.
local function setWhileIndexLockHeld(self, phase, held_for)
  local lock = self.p.key_index.lock_key
  self.dict:set(lock, "other")
  local saved_now, saved_phase, saved_sleep, saved_update =
    ngx.now, ngx.get_phase, ngx.sleep, ngx.update_time
  local t = 100
  local function advance()
    t = t + 0.001
    if t >= 100 + held_for and self.dict:get(lock) == "other" then
      self.dict:delete(lock)
    end
  end
  ngx.now = function() return t end
  ngx.get_phase = function() return phase end
  ngx.sleep = advance
  ngx.update_time = advance
  local ran, ok, err = pcall(self.gauge1.set, self.gauge1, 42)
  ngx.now, ngx.get_phase, ngx.sleep, ngx.update_time =
    saved_now, saved_phase, saved_sleep, saved_update
  assert(ran, ok)
  self.dict:delete(lock)
  return ok, err, t - 100
end

function TestPrometheus:testTimerWaitsForIndexLockHeldAtStartup()
  local ok, err = setWhileIndexLockHeld(self, "timer", 0.5)
  luaunit.assertTrue(ok)
  luaunit.assertNil(err)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)
  luaunit.assertEquals(parse_samples(self.p).gauge1, 42)
end

function TestPrometheus:testInitWorkerWaitsForIndexLockHeldAtStartup()
  local ok, err = setWhileIndexLockHeld(self, "init_worker", 0.3)
  luaunit.assertTrue(ok)
  luaunit.assertNil(err)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)
  luaunit.assertEquals(parse_samples(self.p).gauge1, 42)
end

function TestPrometheus:testBackgroundIndexLockWaitIsBounded()
  for phase, limit in pairs({timer = 2, init_worker = 0.5}) do
    local ok, err, waited = setWhileIndexLockHeld(self, phase, 10)
    luaunit.assertNil(ok)
    luaunit.assertEquals(err, "Failed to acquire series index lock: lock timeout")
    luaunit.assertAlmostEquals(waited, limit, 0.01)
  end
end

function TestPrometheus:testRequestIndexLockWaitStaysShort()
  local ok, err, waited = setWhileIndexLockHeld(self, "content", 0.5)
  luaunit.assertNil(ok)
  luaunit.assertEquals(err, "Failed to acquire series index lock: lock timeout")
  luaunit.assertAlmostEquals(waited, 0.05, 0.01)
end

function TestPrometheus:testDeferredReplayKeepsShortIndexLockWait()
  local lock = self.p.key_index.lock_key
  local saved_now, saved_phase, saved_sleep = ngx.now, ngx.get_phase, ngx.sleep
  local t = 100
  ngx.now = function() return t end
  ngx.sleep = function() t = t + 0.001 end
  self.dict:set(lock, "other")
  ngx.get_phase = function() return "log" end
  self.counter1:inc(5)
  luaunit.assertEquals(self.p._deferred_count, 1)

  -- A scrape waits for this replay, so it must give up quickly.
  ngx.get_phase = function() return "timer" end
  local ran, err = pcall(self.p._counter.sync, self.p._counter)
  local waited, queued = t - 100, self.p._deferred_count
  self.dict:delete(lock)
  local ran2, err2 = pcall(self.p._counter.sync, self.p._counter)
  ngx.now, ngx.get_phase, ngx.sleep = saved_now, saved_phase, saved_sleep
  assert(ran, err)
  assert(ran2, err2)
  luaunit.assertAlmostEquals(waited, 0.05, 0.01)
  luaunit.assertEquals(queued, 1)
  luaunit.assertEquals(self.p._deferred_count, 0)
  luaunit.assertEquals(parse_samples(self.p).metric1, 5)
end

function TestPrometheus:testDeferredWaitRespectsBothLeaseDeadlines()
  local d, p = self.dict, self.p
  local t = 100
  local saved_now, saved_phase, saved_sleep = ngx.now, ngx.get_phase, ngx.sleep
  ngx.now = function() return t end
  d.now_fn = ngx.now
  local ordinary = p:counter("already_buffered", nil, nil, 1)
  local deferred = p:counter("expires_during_replay", nil, nil, 0.025)
  ordinary:inc(5)
  t = 100.98
  local lock = p.key_index.lock_key
  d:set(lock, "other")
  ngx.get_phase = function() return "log" end
  deferred:inc(3)
  ngx.get_phase = function() return "timer" end
  local waited = false
  ngx.sleep = function()
    waited = true
    t = 101.013
    d:delete(lock)
  end
  p._counter:sync()
  local samples = parse_samples(p)
  ngx.now, ngx.get_phase, ngx.sleep = saved_now, saved_phase, saved_sleep
  luaunit.assertTrue(waited)
  luaunit.assertEquals(samples.already_buffered, 5)
  luaunit.assertEquals(samples.expires_during_replay or 0, 0)
end

function TestPrometheus:testFullCallbackDuringDeferredFlushDoesNotWaitOnItself()
  local d = self.dict
  local p
  local callback_count = 0
  p = require("prometheus").init("metrics", {on_full_callback = function()
    callback_count = callback_count + 1
    if callback_count == 1 then
      p:metric_data()
    end
  end})
  local saved_phase, saved_sleep = ngx.get_phase, ngx.sleep
  local lock = p.key_index.lock_key
  d:set(lock, "other")
  ngx.get_phase = function() return "log" end
  local c = p:counter("reentrant_callback")
  d:delete(lock)
  function d.safe_set(dict, k, ...)
    if k == p.key_index.kp .. "M" .. c.name then
      return nil, "no memory"
    end
    return SimpleDict.safe_set(dict, k, ...)
  end
  local waits = 0
  ngx.get_phase = function() return "timer" end
  ngx.sleep = function() waits = waits + 1 end
  p._counter:sync()
  ngx.get_phase, ngx.sleep = saved_phase, saved_sleep
  luaunit.assertEquals(callback_count, 1)
  luaunit.assertEquals(waits, 0)
end

function TestPrometheus:testExpiredDeferredBatchIsNotExtendedByNewIncrement()
  local d, p = self.dict, self.p
  local t = 100
  local saved_now, saved_phase = ngx.now, ngx.get_phase
  ngx.now = function() return t end
  d.now_fn = ngx.now
  local c = p:counter("deferred_generations", nil, nil, 1)
  local lock = p.key_index.lock_key
  d:set(lock, "other")
  ngx.get_phase = function() return "log" end
  c:inc(10)
  t = 102
  c:inc(2)
  d:delete(lock)
  ngx.get_phase = function() return "timer" end
  local samples = parse_samples(p)
  ngx.now, ngx.get_phase = saved_now, saved_phase
  luaunit.assertEquals(samples.deferred_generations, 2)
end

function TestPrometheus:testBufferedMetricsAcrossSyncs()
  self.counter1:inc()
  self.counter1:inc(4)
  self.hist1:observe(0.25)
  self.hist1:observe(0.5)
  self.hist1:observe(-0.125)

  luaunit.assertTrue(self.p._counter:sync())
  luaunit.assertTrue(self.p._counter:sync())
  local samples = parse_samples(self.p)
  luaunit.assertEquals(samples["metric1"], 5)
  luaunit.assertEquals(samples["l1_count"], 3)
  luaunit.assertEquals(samples["l1_sum"], 0.625)
  luaunit.assertEquals(samples['l1_bucket{le="0.005"}'], 1)
  luaunit.assertEquals(samples['l1_bucket{le="0.5"}'], 3)
  luaunit.assertEquals(samples['l1_bucket{le="+Inf"}'], 3)

  self.counter1:inc(0)
  self.counter1:inc()
  self.hist1:observe(0.125)
  luaunit.assertTrue(self.p._counter:sync())
  samples = parse_samples(self.p)
  luaunit.assertEquals(samples["metric1"], 6)
  luaunit.assertEquals(samples["l1_count"], 4)
  luaunit.assertEquals(samples["l1_sum"], 0.75)
  luaunit.assertEquals(samples['l1_bucket{le="0.005"}'], 1)
  luaunit.assertEquals(samples['l1_bucket{le="0.5"}'], 4)
  luaunit.assertEquals(samples['l1_bucket{le="+Inf"}'], 4)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testGaugeIncDec()
  self.gauge1:inc(-1)
  luaunit.assertEquals(parse_samples(self.p)["gauge1"], -1)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)

  self.gauge1:inc(3)
  luaunit.assertEquals(parse_samples(self.p)["gauge1"], 2)

  self.gauge1:inc()
  luaunit.assertEquals(parse_samples(self.p)["gauge1"], 3)

  self.gauge2:inc(1, {"f2value", "f1value"})
  luaunit.assertEquals(parse_samples(self.p)['gauge2{f2="f2value",f1="f1value"}'], 1)

  self.gauge2:inc(5, {"f2value", "f1value"})
  local s = parse_samples(self.p)
  luaunit.assertEquals(s['gauge2{f2="f2value",f1="f1value"}'], 6)
  luaunit.assertEquals(s['gauge2{f2="f2value",f1="othervalue"}'], nil)

  self.gauge2:inc(-2, {"f2value", "f1value"})
  luaunit.assertEquals(parse_samples(self.p)['gauge2{f2="f2value",f1="f1value"}'], 4)

  self.gauge2:inc(-5, {"f2value", "f1value"})
  luaunit.assertEquals(parse_samples(self.p)['gauge2{f2="f2value",f1="f1value"}'], -1)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)

  self.gauge1:inc(1, {"should-be-no-labels"})
  self.gauge2:inc(1, {"too-few-labels"})
  s = parse_samples(self.p)
  luaunit.assertEquals(s["gauge1"], 3)
  luaunit.assertEquals(s['gauge2{f2="f2value",f1="f1value"}'], -1)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 2)
end

function TestPrometheus:testGaugeDel()
  self.gauge1:inc(1)
  luaunit.assertEquals(parse_samples(self.p)["gauge1"], 1)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)

  self.gauge1:del()
  luaunit.assertEquals(parse_samples(self.p)["gauge1"], nil)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)

  self.gauge2:inc(1, {"f2value", "f1value"})
  luaunit.assertEquals(parse_samples(self.p)['gauge2{f2="f2value",f1="f1value"}'], 1)

  self.gauge2:del({"f2value"})
  luaunit.assertEquals(parse_samples(self.p)['gauge2{f2="f2value",f1="f1value"}'], 1)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 1)

  self.gauge2:del({"f2value", "f1value"})
  luaunit.assertEquals(parse_samples(self.p)['gauge2{f2="f2value",f1="f1value"}'], nil)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 1)
end

function TestPrometheus:testCounterDel()
  self.counter1:inc(1)
  luaunit.assertEquals(parse_samples(self.p)["metric1"], 1)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)

  self.counter1:del()
  luaunit.assertEquals(parse_samples(self.p)["metric1"], nil)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)

  self.counter2:inc(1, {"f2value", "f1value"})
  luaunit.assertEquals(parse_samples(self.p)['metric2{f2="f2value",f1="f1value"}'], 1)

  self.counter2:del()
  luaunit.assertEquals(parse_samples(self.p)['metric2{f2="f2value",f1="f1value"}'], 1)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 1)

  self.counter2:del({"f2value", "f1value"})
  luaunit.assertEquals(parse_samples(self.p)['metric2{f2="f2value",f1="f1value"}'], nil)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 1)
end

function TestPrometheus:testReset()
  self.gauge1:inc(1)
  luaunit.assertEquals(parse_samples(self.p)["gauge1"], 1)
  self.gauge1:reset()
  luaunit.assertEquals(parse_samples(self.p)["gauge1"], nil)

  self.gauge1:inc(3)
  self.gauge2:inc(1, {"f2value", "f1value"})
  self.gauge2:inc(4, {"f2value", "f1value2"})
  self.gauge2:reset()
  local s = parse_samples(self.p)
  luaunit.assertEquals(s['gauge2{f2="f2value",f1="f1value"}'], nil)
  luaunit.assertEquals(s['gauge2{f2="f2value",f1="f1value2"}'], nil)
  luaunit.assertEquals(s["gauge1"], 3)

  self.counter1:inc()
  self.counter1:inc(4)
  self.counter2:inc(1, {"v2", "v1"})
  self.counter2:inc(3, {"v2", "v2"})
  s = parse_samples(self.p)
  luaunit.assertEquals(s["metric1"], 5)
  luaunit.assertEquals(s['metric2{f2="v2",f1="v1"}'], 1)
  luaunit.assertEquals(s['metric2{f2="v2",f1="v2"}'], 3)

  self.counter1:reset()
  s = parse_samples(self.p)
  luaunit.assertEquals(s["metric1"], nil)
  luaunit.assertEquals(s['metric2{f2="v2",f1="v1"}'], 1)

  self.counter1:inc(4)
  self.counter2:reset()
  s = parse_samples(self.p)
  luaunit.assertEquals(s["metric1"], 4)
  luaunit.assertEquals(s['metric2{f2="v2",f1="v1"}'], nil)
  luaunit.assertEquals(s['metric2{f2="v2",f1="v2"}'], nil)
  luaunit.assertEquals(s["gauge1"], 3)

  self.hist1:observe(0.35)
  self.hist1:observe(0.4)
  self.hist2:observe(0.001, {"ok", "site1"})
  self.hist2:observe(0.15, {"ok", "site1"})
  s = parse_samples(self.p)
  luaunit.assertEquals(s['l1_bucket{le="0.3"}'], 0)
  luaunit.assertEquals(s['l1_bucket{le="0.4"}'], 2)
  luaunit.assertEquals(s['l1_bucket{le="0.5"}'], 2)
  luaunit.assertEquals(s['l1_bucket{le="+Inf"}'], 2)
  luaunit.assertEquals(s["l1_count"], 2)
  luaunit.assertEquals(s["l1_sum"], 0.75)
  luaunit.assertEquals(s['l2_bucket{var="ok",site="site1",le="0.005"}'], 1)
  luaunit.assertEquals(s['l2_bucket{var="ok",site="site1",le="0.2"}'], 2)

  self.hist1:reset()
  s = parse_samples(self.p)
  luaunit.assertEquals(s["l1_count"], nil)
  luaunit.assertEquals(s["l1_sum"], nil)
  luaunit.assertEquals(s['l2_count{var="ok",site="site1"}'], 2)

  self.hist1:observe(0.35)
  self.hist2:reset()
  s = parse_samples(self.p)
  luaunit.assertEquals(s["l1_count"], 1)
  luaunit.assertEquals(s["l1_sum"], 0.35)
  luaunit.assertEquals(s['l2_count{var="ok",site="site1"}'], nil)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)

  -- dict get error during metric_data() is logged and counted
  self.gauge2:set(4, {"dict_error", "dict_error"})
  local err_entry = self.gauge2.lookup['10:dict_error10:dict_error']
  assert(err_entry ~= nil)
  self.dict.error_keys = {[err_entry.vkey0] = "dict error"}
  s = parse_samples(self.p)
  luaunit.assertEquals(s['gauge2{f2="dict_error",f1="dict_error"}'], nil)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 1)
  self.dict.error_keys = nil
end

function TestPrometheus:testLatencyHistogram()
  self.hist1:observe(0.35)
  self.hist1:observe(0.4)
  self.hist2:observe(0.001, {"ok", "site1"})
  self.hist2:observe(0.15, {"ok", "site1"})

  local s = parse_samples(self.p)
  luaunit.assertEquals(s['l1_bucket{le="0.3"}'], 0)
  luaunit.assertEquals(s['l1_bucket{le="0.4"}'], 2)
  luaunit.assertEquals(s['l1_bucket{le="0.5"}'], 2)
  luaunit.assertEquals(s['l1_bucket{le="+Inf"}'], 2)
  luaunit.assertEquals(s["l1_count"], 2)
  luaunit.assertEquals(s["l1_sum"], 0.75)
  luaunit.assertEquals(s['l2_bucket{var="ok",site="site1",le="0.005"}'], 1)
  luaunit.assertEquals(s['l2_bucket{var="ok",site="site1",le="0.1"}'], 1)
  luaunit.assertEquals(s['l2_bucket{var="ok",site="site1",le="0.2"}'], 2)
  luaunit.assertEquals(s['l2_bucket{var="ok",site="site1",le="+Inf"}'], 2)
  luaunit.assertEquals(s['l2_count{var="ok",site="site1"}'], 2)
  luaunit.assertEquals(s['l2_sum{var="ok",site="site1"}'], 0.151)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testLabelEscaping()
  self.counter2:inc(1, {"v2", "\""})
  self.counter2:inc(5, {"v2", "\\"})
  self.gauge2:set(1, {"v2", "\""})
  self.gauge2:set(5, {"v2", "\\"})
  self.gauge2:set(7, {"v3", "foo\nbar"})
  self.hist2:observe(0.001, {"ok", "site\"1"})
  self.hist2:observe(0.15, {"ok", "site\"1"})

  local s = parse_samples(self.p)
  luaunit.assertEquals(s['metric2{f2="v2",f1="\\""}'], 1)
  luaunit.assertEquals(s['metric2{f2="v2",f1="\\\\"}'], 5)
  luaunit.assertEquals(s['gauge2{f2="v2",f1="\\""}'], 1)
  luaunit.assertEquals(s['gauge2{f2="v2",f1="\\\\"}'], 5)
  luaunit.assertEquals(s['gauge2{f2="v3",f1="foo\\nbar"}'], 7)
  luaunit.assertEquals(s['l2_bucket{var="ok",site="site\\"1",le="0.005"}'], 1)
  luaunit.assertEquals(s['l2_bucket{var="ok",site="site\\"1",le="0.1"}'], 1)
  luaunit.assertEquals(s['l2_bucket{var="ok",site="site\\"1",le="0.2"}'], 2)
  luaunit.assertEquals(s['l2_bucket{var="ok",site="site\\"1",le="+Inf"}'], 2)
  luaunit.assertEquals(s['l2_count{var="ok",site="site\\"1"}'], 2)
  luaunit.assertEquals(s['l2_sum{var="ok",site="site\\"1"}'], 0.151)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testCustomBucketer1()
  local hist3 = self.p:histogram("l3", "Histogram 3", {"var"}, {1, 2, 3})
  self.hist1:observe(0.35)
  hist3:observe(2, {"ok"})
  hist3:observe(0.151, {"ok"})

  local s = parse_samples(self.p)
  luaunit.assertEquals(s['l1_bucket{le="0.3"}'], 0)
  luaunit.assertEquals(s['l1_bucket{le="0.4"}'], 1)
  luaunit.assertEquals(s['l3_bucket{var="ok",le="1"}'], 1)
  luaunit.assertEquals(s['l3_bucket{var="ok",le="2"}'], 2)
  luaunit.assertEquals(s['l3_bucket{var="ok",le="3"}'], 2)
  luaunit.assertEquals(s['l3_bucket{var="ok",le="+Inf"}'], 2)
  luaunit.assertEquals(s['l3_count{var="ok"}'], 2)
  luaunit.assertEquals(s['l3_sum{var="ok"}'], 2.151)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testCustomBucketer2()
  local hist3 = self.p:histogram("l3", "Histogram 3", {"var"}, {0.000005, 5, 50000})
  hist3:observe(0.000001, {"ok"})
  hist3:observe(3, {"ok"})
  hist3:observe(7, {"ok"})
  hist3:observe(70000, {"ok"})

  local s = parse_samples(self.p)
  luaunit.assertEquals(
    s['l3_bucket{var="ok",le="5e-06"}'] or s['l3_bucket{var="ok",le="0.000005"}'], 1)
  luaunit.assertEquals(s['l3_bucket{var="ok",le="5"}'], 2)
  luaunit.assertEquals(s['l3_bucket{var="ok",le="50000"}'], 3)
  luaunit.assertEquals(s['l3_bucket{var="ok",le="+Inf"}'], 4)
  luaunit.assertEquals(s['l3_count{var="ok"}'], 4)
  luaunit.assertAlmostEquals(s['l3_sum{var="ok"}'], 70010.000001, 1e-9)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testCollect()
  local hist3 = self.p:histogram("b1", "Bytes", {"var", "stale"}, {0.1, 100, 2000})
  local hist4 = self.p:histogram("b2", "Labels", {}, {100, 2000})
  self.counter1:inc(5)
  self.counter2:inc(2, {"v2", "v1"})
  self.counter2:inc(2, {"v2", "v1"})
  self.gauge1:set(3)
  self.gauge2:set(2, {"v2", "v1"})
  self.gauge2:set(5, {"v2", "v1"})
  self.hist1:observe(0.000001)
  self.hist2:observe(0.000001, {"ok", "site2"})
  self.hist2:observe(3, {"ok", "site2"})
  self.hist2:observe(7, {"ok", "site2"})
  self.hist2:observe(70000, {"ok", "site2"})
  hist3:observe(0.01, {"ok", "true"})
  hist3:observe(50, {"ok", "true"})
  hist3:observe(50, {"ok", "true"})
  hist3:observe(150, {"ok", "true"})
  hist3:observe(5000, {"ok", "true"})
  hist4:observe(50, {})
  hist4:observe(50, {})
  hist4:observe(150, {})
  hist4:observe(5000, {})
  self.p:collect()

  assert(find_idx(ngx.printed, "# HELP metric1 Metric 1") ~= nil)
  assert(find_idx(ngx.printed, "# TYPE metric1 counter") ~= nil)
  assert(find_idx(ngx.printed, "metric1 5") ~= nil)

  assert(find_idx(ngx.printed, "# TYPE metric2 counter") ~= nil)
  assert(find_idx(ngx.printed, 'metric2{f2="v2",f1="v1"} 4') ~= nil)

  assert(find_idx(ngx.printed, "# TYPE gauge1 gauge") ~= nil)
  assert(find_idx(ngx.printed, "gauge1 3") ~= nil)

  assert(find_idx(ngx.printed, "# TYPE gauge2 gauge") ~= nil)
  assert(find_idx(ngx.printed, 'gauge2{f2="v2",f1="v1"} 5') ~= nil)

  assert(find_idx(ngx.printed, "# TYPE b1 histogram") ~= nil)
  assert(find_idx(ngx.printed, "# HELP b1 Bytes") ~= nil)
  assert(find_idx(ngx.printed, 'b1_bucket{var="ok",stale="true",le="0.1"} 1') ~= nil)
  assert(find_idx(ngx.printed, 'b1_bucket{var="ok",stale="true",le="100"} 3') ~= nil)
  assert(find_idx(ngx.printed, 'b1_sum{var="ok",stale="true"} 5250.01') ~= nil)
  assert(find_idx(ngx.printed, 'b2_bucket{le="100"} 2') ~= nil)
  assert(find_idx(ngx.printed, "b2_sum{} 5250") ~= nil)

  assert(find_idx(ngx.printed, 'l2_bucket{var="ok",site="site2",le="4"} 2') ~= nil)
  assert(find_idx(ngx.printed, 'l2_bucket{var="ok",site="site2",le="+Inf"} 4') ~= nil)

  local type_idx = find_idx(ngx.printed, "# TYPE l1 histogram")
  assert(type_idx ~= nil)
  assert(ngx.printed[type_idx - 1]:find("^l1") == nil)
  assert(ngx.printed[type_idx + 1]:find("^l1") ~= nil)
  luaunit.assertEquals(ngx.logs, nil)
end

function TestPrometheus:testCollectWithPrefix()
  self.dict = setmetatable({}, SimpleDict)
  ngx.shared.metrics = self.dict
  local p = require("prometheus").init("metrics", "test_pref_")

  local counter1 = p:counter("metric1", "Metric 1")
  local gauge1 = p:gauge("gauge1", "Gauge 1")
  local hist1 = p:histogram("b1", "Bytes", {"var"}, {100, 2000})
  counter1:inc(5)
  gauge1:set(3)
  hist1:observe(50, {"ok"})
  hist1:observe(50, {"ok"})
  hist1:observe(150, {"ok"})
  hist1:observe(5000, {"ok"})
  p:collect()

  assert(find_idx(ngx.printed, "# HELP test_pref_metric1 Metric 1") ~= nil)
  assert(find_idx(ngx.printed, "# TYPE test_pref_metric1 counter") ~= nil)
  assert(find_idx(ngx.printed, "test_pref_metric1 5") ~= nil)

  assert(find_idx(ngx.printed, "# HELP test_pref_gauge1 Gauge 1") ~= nil)
  assert(find_idx(ngx.printed, "# TYPE test_pref_gauge1 gauge") ~= nil)
  assert(find_idx(ngx.printed, "test_pref_gauge1 3") ~= nil)

  assert(find_idx(ngx.printed, "# TYPE test_pref_b1 histogram") ~= nil)
  assert(find_idx(ngx.printed, "# HELP test_pref_b1 Bytes") ~= nil)
  assert(find_idx(ngx.printed, 'test_pref_b1_bucket{var="ok",le="100"} 2') ~= nil)
  assert(find_idx(ngx.printed, 'test_pref_b1_sum{var="ok"} 5250') ~= nil)
end

function TestPrometheus:testLookupMaxSize()
  local c = self.p:counter("testc", "Counter", {"tag"})
  local g = self.p:gauge("testg", "Gauge", {"tag"})
  local h = self.p:histogram("testh", "Histogram", {"tag"})

  luaunit.assertEquals(c.lookup_size, 0)
  luaunit.assertEquals(g.lookup_size, 0)
  luaunit.assertEquals(h.lookup_size, 0)
  luaunit.assertEquals(c.lookup_max_size, 4096)
  luaunit.assertEquals(g.lookup_max_size, 4096)
  luaunit.assertEquals(h.lookup_max_size, 4096)

  for _, max_size in ipairs({10, 17, 101}) do
    local p1 = require("prometheus").init("metrics", {lookup_max_size = max_size})
    local c1 = p1:counter("testc1", "Counter", {"tag"})
    local g1 = p1:gauge("testg1", "Gauge", {"tag"})
    local h1 = p1:histogram("testh1", "Histogram", {"tag"})

    luaunit.assertEquals(p1.lookup_max_size, max_size)
    luaunit.assertEquals(c1.lookup_max_size, max_size)
    luaunit.assertEquals(g1.lookup_max_size, max_size)
    luaunit.assertEquals(h1.lookup_max_size, max_size)

    for i = 0, max_size * 2.1, 1 do
      c1:inc(1, {tostring(i)})
      g1:set(3, {tostring(i)})
      h1:observe(50, {tostring(i)})

      luaunit.assertEquals(c1.lookup_size, (i % max_size) + 1)
      luaunit.assertEquals(g1.lookup_size, (i % max_size) + 1)
      luaunit.assertEquals(h1.lookup_size, (i % max_size) + 1)
    end

    -- Verify cold generation promotion back into hot lookup without shdict access
    local cold_tag = tostring(max_size)
    luaunit.assertNotNil(c1.lookup_cold[cold_tag])
    luaunit.assertNil(c1.lookup[cold_tag])
    c1:inc(2, {cold_tag})
    luaunit.assertNotNil(c1.lookup[cold_tag])
  end

  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)
end

function TestPrometheus.testPrintfTable()
  local p = require("prometheus")
  luaunit.assertEquals(p._table_to_string(nil), "nil")
  luaunit.assertEquals(p._table_to_string({}), "<>")
  luaunit.assertEquals(p._table_to_string({"foo"}), "<foo>")
  luaunit.assertEquals(p._table_to_string({"foo", 2, "bar"}), "<foo,2,bar>")
  local sparse = {nil, 2, nil, "foo", nil}
  local expected = (#sparse == 2) and "<nil,2>" or "<nil,2,nil,foo>"
  luaunit.assertEquals(p._table_to_string(sparse), expected)
end

function TestPrometheus:testKeyTimeout()
  self.counter_exp:inc(1)
  luaunit.assertEquals(parse_samples(self.p)["metric_exp"], 1)

  sleep(1)
  luaunit.assertEquals(parse_samples(self.p)["metric_exp"], nil)

  self.gauge_exp:inc(1)
  luaunit.assertEquals(parse_samples(self.p)["gauge_exp"], 1)

  sleep(1)
  luaunit.assertEquals(parse_samples(self.p)["gauge_exp"], nil)

  self.gauge_exp_2:set(1)
  self.p.key_index:remove_expired_keys()
  luaunit.assertEquals(parse_samples(self.p)["gauge_exp_2"], 1)

  sleep(1)
  self.dict:delete("__ngx_prom__flush_expired")
  self.p.key_index:remove_expired_keys()
  luaunit.assertEquals(parse_samples(self.p)["gauge_exp_2"], nil)

  self.hist_exp:observe(0.35)
  self.hist_exp:observe(0.4)
  local s = parse_samples(self.p)
  luaunit.assertEquals(s['l_exp_bucket{le="0.3"}'], 0)
  luaunit.assertEquals(s['l_exp_bucket{le="0.4"}'], 2)
  luaunit.assertEquals(s['l_exp_bucket{le="+Inf"}'], 2)
  luaunit.assertEquals(s["l_exp_count"], 2)
  luaunit.assertEquals(s["l_exp_sum"], 0.75)

  sleep(1)
  s = parse_samples(self.p)
  luaunit.assertEquals(s['l_exp_bucket{le="0.4"}'], nil)
  luaunit.assertEquals(s['l_exp_bucket{le="+Inf"}'], nil)
  luaunit.assertEquals(s["l_exp_count"], nil)
  luaunit.assertEquals(s["l_exp_sum"], nil)
end

function TestPrometheus:testKeyTimeout2()
  self.counter_exp_2:inc(1)
  luaunit.assertEquals(parse_samples(self.p)["metric_exp2"], 1)
  sleep(2)
  self.p.key_index:remove_expired_keys()
  self.counter_exp_2:inc(1)
  luaunit.assertEquals(parse_samples(self.p)["metric_exp2"], 1)
end

function TestPrometheus:testExpiredMetricIsReclaimedFromDict()
  self.counter_exp:inc(1)
  luaunit.assertEquals(parse_samples(self.p)["metric_exp"], 1)
  luaunit.assertEquals(self.p:stats().active_series, 1)

  sleep(2)
  luaunit.assertEquals(parse_samples(self.p)["metric_exp"], nil)
  self.p.key_index:remove_expired_keys()
  luaunit.assertEquals(self.p:stats().active_series, 0)
  luaunit.assertEquals(self.dict:get("nginx_metric_errors_total"), 0)
end

function TestPrometheus:testColdHistogramBucketSurvivesWhileSeriesLive()
  local h = self.p:histogram("cold_hist", "Cold tail test", {"r"}, {0.1, 1, 5}, 2)
  h:observe(4.5, {"api"})
  luaunit.assertEquals(parse_samples(self.p)['cold_hist_bucket{r="api",le="5"}'], 1)

  -- Keep series alive with fast observations past initial TTL
  for _ = 1, 2 do
    sleep(1)
    h:observe(0.05, {"api"})
    self.p._counter:sync()
  end

  local s = parse_samples(self.p)
  luaunit.assertEquals(s['cold_hist_bucket{r="api",le="0.1"}'], 2)
  luaunit.assertEquals(s['cold_hist_bucket{r="api",le="5"}'], 3)
  luaunit.assertEquals(s['cold_hist_count{r="api"}'], 3)

  -- Let entire series expire, then revive from 0
  sleep(2)
  luaunit.assertEquals(parse_samples(self.p)['cold_hist_count{r="api"}'], nil)
  h:observe(0.05, {"api"})
  s = parse_samples(self.p)
  luaunit.assertEquals(s['cold_hist_bucket{r="api",le="5"}'], 1)
  luaunit.assertEquals(s['cold_hist_count{r="api"}'], 1)
end

function TestPrometheus.testWatermarkAndMaxSeriesProtection()
  local full_notifications = 0
  local p = require("prometheus").init("metrics", {
    max_series_per_metric = 3,
    on_full = "overflow",
    on_full_callback = function()
      full_notifications = full_notifications + 1
    end,
  })
  local c = p:counter("capped", "Capped counter", {"k"})
  local unused = p:counter("capped_unused", "Unused capped counter", {"k"})
  luaunit.assertNotNil(unused)
  -- Unused overflow series must not emit phantom `0` samples before any overflow
  luaunit.assertNil(parse_samples(p)['capped{k="__overflow__"}'])
  luaunit.assertNil(parse_samples(p)['capped_unused{k="__overflow__"}'])

  for i = 1, 5 do
    c:inc(1, {"k" .. i})
  end
  local s = parse_samples(p)
  luaunit.assertEquals(s['capped{k="k1"}'], 1)
  luaunit.assertEquals(s['capped{k="k2"}'], 1)
  luaunit.assertEquals(s['capped{k="__overflow__"}'], 3)
  luaunit.assertEquals(full_notifications, 0)

  -- reset() must preserve overflow handling on subsequent overflows
  c:reset()
  for i = 1, 4 do
    c:inc(1, {"r" .. i})
  end
  s = parse_samples(p)
  luaunit.assertEquals(s['capped{k="__overflow__"}'], 2)
end

function TestPrometheus:testWatermarkDropNewAndRollback()
  -- Check free_space < watermark_bytes triggers on_full_callback + drop_new
  local d = setmetatable({cap_bytes = 1048576, free_bytes = 1048576}, SimpleDict)
  ngx.shared.wm_metrics = d
  local cb_calls = 0
  local p = require("prometheus").init("wm_metrics", {
    watermark_free_ratio = 0.1,
    on_full = "drop_new",
    on_full_callback = function()
      cb_calls = cb_calls + 1
    end,
  })
  local c = p:counter("wm_c", "WM", {"k"})
  c:inc(1, {"core"})
  luaunit.assertEquals(parse_samples(p)['wm_c{k="core"}'], 1)

  d.free_bytes = 100 -- below 10% watermark (104857.6 B)
  c:inc(1, {"flood1"})
  c:inc(1, {"flood2"})
  luaunit.assertTrue(cb_calls >= 2)
  local s = parse_samples(p)
  luaunit.assertEquals(s['wm_c{k="core"}'], 1)
  luaunit.assertNil(s['wm_c{k="flood1"}'])
  luaunit.assertEquals(p:stats().max_pos, 1)
  luaunit.assertEquals(p:stats().free_positions, 0)

  -- Check safe_set "no memory" rollback leaves max_pos and free_positions intact
  d.free_bytes = 1048576
  d.no_memory = true
  c:inc(1, {"nomem"})
  d.no_memory = false
  s = parse_samples(p)
  luaunit.assertNil(s['wm_c{k="nomem"}'])
  luaunit.assertEquals(p:stats().max_pos, 1)
  luaunit.assertEquals(p:stats().free_positions, 0)

  -- Also verify free_positions > 0 does not leak when safe_set fails with "no memory"
  c:inc(1, {"temp_pos"})
  c:del({"temp_pos"})
  luaunit.assertEquals(p:stats().max_pos, 2)
  luaunit.assertEquals(p:stats().free_positions, 1)
  d.no_memory = true
  c:inc(1, {"nomem2"})
  d.no_memory = false
  luaunit.assertEquals(p:stats().max_pos, 2)
  luaunit.assertEquals(p:stats().free_positions, 1)
  c:inc(1, {"reused_after_oom"})
  p._counter:sync()
  luaunit.assertEquals(p:stats().max_pos, 2)
  luaunit.assertEquals(p:stats().free_positions, 0)
  ngx.shared.wm_metrics = self.dict
end

function TestPrometheus:testNearExpiryHistogramPreservesColdBuckets()
  local t = 1000
  local d = setmetatable({now_fn = function() return t end}, SimpleDict)
  ngx.shared.exp_edge_metrics = d
  local orig_now = ngx.now
  ngx.now = function() return t end

  local p = require("prometheus").init("exp_edge_metrics", {sync_interval = 1})
  local h = p:histogram("edge_h", "Edge", {"r"}, {0.1, 1, 5}, 3)
  h:observe(4.5, {"api"}) -- hits le=5 bucket at t=1000 (lease expires at 1003)
  p._counter:sync()
  luaunit.assertEquals(parse_samples(p)['edge_h_bucket{r="api",le="5"}'], 1)

  -- Simulate observation at t=1002 (within 3s TTL, within guard window of 2s),
  -- then sync() firing after t=1003: lease was renewed synchronously at t=1002!
  t = 1002
  h:observe(0.05, {"api"})
  t = 1004
  p._counter:sync()

  local s = parse_samples(p)
  luaunit.assertEquals(s['edge_h_bucket{r="api",le="0.1"}'], 1)
  luaunit.assertEquals(s['edge_h_bucket{r="api",le="5"}'], 2)
  luaunit.assertEquals(s['edge_h_count{r="api"}'], 2)

  -- Exact ttl() == 0 boundary must still renew/revive instead of returning early
  local g_zero = p:gauge("edge_g_ttl0", "TTL0", {"r"}, 1)
  t = 1010
  g_zero:set(7, {"api"}) -- expires at 1011
  t = 1011               -- SimpleDict:get is non-nil while SimpleDict:ttl(lkey) == 0
  g_zero:set(8, {"api"}) -- must extend lease to 1012
  t = 1012
  luaunit.assertEquals(parse_samples(p)['edge_g_ttl0{r="api"}'], 8)

  -- Sub-millisecond exptime clamps to 0.001s and extreme exptime is rejected
  local c_subms = p:counter("edge_c_subms", "Subms", {"r"}, 0.0005)
  luaunit.assertEquals(c_subms.exptime, 0.001)
  luaunit.assertNil(p:counter("edge_c_huge", "Huge", {"r"}, 1e20))

  ngx.now = orig_now
  ngx.shared.exp_edge_metrics = self.dict
end

function TestPrometheus.testImmediateCrossWorkerDelAndRecreate()
  local orig_now = ngx.now
  local t = 1000
  ngx.now = function() return t end
  local writer = require("prometheus").init("metrics")
  local reader = require("prometheus").init("metrics")
  local wg = writer:gauge("xdel_g", "Cross del gauge", {"k"})
  local rg = reader:gauge("xdel_g", "Cross del gauge", {"k"})
  local wc_a = writer:counter("xdel_ca", "Cross del counter A", {"k"})
  local wc_b = writer:counter("xdel_cb", "Cross del counter B", {"k"})
  local rc_b = reader:counter("xdel_cb", "Cross del counter B", {"k"})
  local wh = writer:histogram("xdel_h", "Cross del hist", {"k"}, {1, 10})
  local rh = reader:histogram("xdel_h", "Cross del hist", {"k"}, {1, 10})

  wg:set(10, {"a"})
  wc_a:inc(5, {"y"})
  wc_b:inc(7, {"x"})
  wh:observe(3, {"z"})
  writer._counter:sync()
  luaunit.assertEquals(parse_samples(reader)['xdel_g{k="a"}'], 10)
  luaunit.assertEquals(parse_samples(reader)['xdel_cb{k="x"}'], 7)
  luaunit.assertEquals(parse_samples(reader)['xdel_h_count{k="z"}'], 1)

  -- Sibling del() across workers must not mask invalidation of wc_b once the
  -- 100 ms del_ver throttle window elapses.
  rc_b:del({"x"})
  wc_a:del({"y"})
  rg:del({"a"})
  rh:reset()
  t = t + 0.1
  wg:set(42, {"a"})
  wc_b:inc(3, {"x"})
  wh:observe(0.5, {"z"})
  writer._counter:sync()
  ngx.now = orig_now

  local s = parse_samples(reader)
  luaunit.assertEquals(s['xdel_g{k="a"}'], 42)
  luaunit.assertEquals(s['xdel_cb{k="x"}'], 3)
  luaunit.assertEquals(s['xdel_h_bucket{k="z",le="1"}'], 1)
  luaunit.assertEquals(s['xdel_h_count{k="z"}'], 1)
end

function TestPrometheus:testInvalidValuesAndBuckets()
  local c = self.p:counter("val_c", "Val counter")
  local g = self.p:gauge("val_g", "Val gauge")
  local h = self.p:histogram("val_h", "Val hist", nil, {1, 10})

  -- Numeric string should work; NaN, Inf, non-numeric strings should error safely
  g:set("42")
  c:inc("3")
  h:observe("5")
  g:set(0 / 0)
  g:inc("abc")
  c:inc(1 / 0)
  h:observe("not-a-number")
  self.p:histogram("bad_inf_h", "Bad", nil, {1, 1 / 0})
  self.p:histogram("bad_unsorted_h", "Bad", nil, {10, 1})

  local s = parse_samples(self.p)
  luaunit.assertEquals(s["val_g"], 42)
  luaunit.assertEquals(s["val_c"], 3)
  luaunit.assertEquals(s["val_h_count"], 1)
  luaunit.assertEquals(s["nginx_metric_errors_total"], 6)
end

function TestPrometheus.testInitThenInitWorkerPhaseSplit()
  ngx.shared.phase_metrics = setmetatable({}, SimpleDict)
  local orig_phase = ngx.get_phase
  ngx.get_phase = function() return "init" end
  local timer_calls = 0
  local orig_every, orig_at = ngx.timer.every, ngx.timer.at
  ngx.timer.every = function() timer_calls = timer_calls + 1; return true end
  ngx.timer.at = function() timer_calls = timer_calls + 1; return true end

  local p = require("prometheus").init("phase_metrics")
  luaunit.assertEquals(timer_calls, 0) -- no timers started in init_by_lua

  ngx.get_phase = function() return "init_worker" end
  p:init_worker(2)
  luaunit.assertEquals(timer_calls, 2) -- counter sync timer + KeyIndex cleanup timer

  ngx.get_phase = orig_phase
  ngx.timer.every = orig_every
  ngx.timer.at = orig_at
  luaunit.assertEquals(p:stats().active_series, 0)
  ngx.shared.phase_metrics = nil
end

function TestPrometheus:testControlKeyEvictionRecovery()
  local c = self.p:counter("ctl_c", "Control recovery", {"k"})
  c:inc(10, {"s1"})
  c:inc(20, {"s2"})
  self.p._counter:sync()

  -- Simulate LRU eviction of both control counters
  self.dict:delete("__ngx_prom__v2_max_pos")
  self.dict:delete("__ngx_prom__v2_next_sid")

  c:inc(5, {"s3"})
  local s = parse_samples(self.p)
  luaunit.assertEquals(s['ctl_c{k="s1"}'], 10)
  luaunit.assertEquals(s['ctl_c{k="s2"}'], 20)
  luaunit.assertEquals(s['ctl_c{k="s3"}'], 5)
end

function TestPrometheus:testRetiredSeriesIdAfterAllocatorEviction()
  local c = self.p:counter("retired_c", "Retired counter", {"k"})
  c:inc(7, {"old"})
  local index = self.p.key_index
  local sid = self.dict:get(index.kp .. 'Dretired_c\0{k="old"}')
  luaunit.assertNotNil(sid)
  luaunit.assertNil(index:remove_series("retired_c", '{k="old"}'))
  self.dict:delete(index.next_sid_key)
  local peer = require("prometheus").init("metrics")
  peer:counter("retired_c", "Retired counter", {"k"}):inc(3, {"new"})
  luaunit.assertEquals(parse_samples(peer)['retired_c{k="new"}'], 3)
  luaunit.assertTrue(self.dict:get(index.kp .. 'Dretired_c\0{k="new"}') > sid)

  self.dict:delete(index.next_sid_key)
  self.dict:delete(index.sid_checkpoint_key)
  local fresh = require("prometheus").init("metrics")
  local counter = fresh:counter("retired_c", "Retired counter", {"k"})
  counter:inc(4, {"unknown"})
  luaunit.assertNil(parse_samples(fresh)['retired_c{k="unknown"}'])
  luaunit.assertEquals(parse_samples(fresh)['retired_c{k="new"}'], 3)

  -- A missing schema marker must not turn surviving series into a fresh namespace.
  for _, key in ipairs({index.schema_key, index.max_pos_key, index.pos_checkpoint_key, index.del_ver_key}) do
    self.dict:delete(key)
  end
  local rebuilt = require("prometheus").init("metrics")
  rebuilt:counter("retired_c", "Retired counter", {"k"}):inc(4, {"unknown"})
  local samples = parse_samples(rebuilt)
  luaunit.assertNil(samples['retired_c{k="unknown"}'])
  luaunit.assertEquals(samples['retired_c{k="new"}'], 3)
end

function TestPrometheus:testNewPeerRecoversScanBoundAfterEviction()
  local g = self.p:gauge("bounds_g", "Scan bound", {"k"})
  g:set(1, {"first"})
  g:set(2, {"last"})
  g:del({"first"})
  self.dict:delete(self.p.key_index.max_pos_key)
  local peer = require("prometheus").init("metrics")
  luaunit.assertEquals(parse_samples(peer)['bounds_g{k="last"}'], 2)
  peer:gauge("bounds_g", "Scan bound", {"k"}):set(3, {"replacement"})
  luaunit.assertEquals(parse_samples(peer)['bounds_g{k="last"}'], 2)
  self.dict:delete(peer.key_index.max_pos_key)
  self.dict:delete(peer.key_index.pos_checkpoint_key)
  local fresh = require("prometheus").init("metrics")
  luaunit.assertEquals(parse_samples(fresh)['bounds_g{k="last"}'], 2)
  luaunit.assertNotNil(self.dict:get(peer.key_index.pos_checkpoint_key))
end

function TestPrometheus:testOverflowReservationHonorsExistingSeriesCap()
  local now, original_now = 100, ngx.now
  ngx.now = function() return now end
  self.dict.now_fn = ngx.now
  local old = require("prometheus").init("metrics", {max_series_per_metric = 2})
  local replacement = require("prometheus").init("metrics",
    {max_series_per_metric = 2, on_full = "overflow"})
  for _, release in ipairs({"delete", "expire"}) do
    local name = "capped_switch_" .. release
    local old_g = old:gauge(name, nil, {"k"}, release == "expire" and 1 or nil)
    old_g:set(1, {"a"})
    old_g:set(2, {"b"})
    local g = replacement:gauge(name, nil, {"k"})
    g:set(4, {"a"})
    g:set(9, {"unavailable"})
    local full = parse_samples(replacement)
    luaunit.assertEquals(full[name .. '{k="a"}'], 4)
    luaunit.assertEquals(full[name .. '{k="b"}'], 2)
    luaunit.assertNil(full[name .. '{k="__overflow__"}'])
    luaunit.assertNil(full[name .. '{k="unavailable"}'])
    luaunit.assertEquals(self.dict:get(old.key_index.prefix .. "mcnt:" .. name), 2)
    if release == "expire" then
      now = now + 2
    else
      old_g:del({"b"})
    end
    g:set(7, {"excess"})
    local recovered = parse_samples(replacement)
    luaunit.assertEquals(recovered[name .. '{k="a"}'], 4)
    luaunit.assertNil(recovered[name .. '{k="b"}'])
    luaunit.assertEquals(recovered[name .. '{k="__overflow__"}'], 7)
    luaunit.assertNil(recovered[name .. '{k="excess"}'])
    luaunit.assertEquals(self.dict:get(old.key_index.prefix .. "mcnt:" .. name), 2)
  end
  ngx.now = original_now
end

function TestPrometheus:testCountWriteFailureDoesNotPublishCappedSeries()
  local p = require("prometheus").init("metrics", {max_series_per_metric = 1})
  local g = p:gauge("capped_g", "Capped gauge", {"k"})
  local d, index = self.dict, p.key_index
  local incr = d.incr
  local function reject_count(sd, k, ...)
    if k == index.prefix .. "mcnt:capped_g" then
      return nil, "no memory", false
    end
    return incr(sd, k, ...)
  end
  for attempt = 1, 2 do
    d.incr = reject_count
    g:set(attempt, {"rejected"})
    d.incr = incr
    g:set(attempt, {"accepted"})
    local samples = parse_samples(p)
    luaunit.assertNil(samples['capped_g{k="rejected"}'])
    luaunit.assertEquals(samples['capped_g{k="accepted"}'], attempt)
    d:delete(index.prefix .. "mcnt:capped_g")
    g:set(5, {"overlimit"})
    luaunit.assertNil(parse_samples(p)['capped_g{k="overlimit"}'])
    g:del({"accepted"})
  end
  local uncapped = self.p:gauge("capped_g", "Capped gauge", {"k"})
  uncapped:set(7, {"first"})
  d.incr = reject_count
  uncapped:set(8, {"second"})
  d.incr = incr
  g:set(9, {"third"})
  local samples = parse_samples(p)
  luaunit.assertEquals(samples['capped_g{k="first"}'], 7)
  luaunit.assertEquals(samples['capped_g{k="second"}'], 8)
  luaunit.assertNil(samples['capped_g{k="third"}'])
end

function TestPrometheus:testPositionScansIgnoreIncompleteSeries()
  local index, d = self.p.key_index, self.dict
  local reader = require("prometheus").init("metrics")
  local saved = d.safe_set
  local seen
  d.safe_set = function(sd, key, ...)
    if key == index.kp .. 'Dpublishing_c\0{k="x"}' then
      seen = reader.key_index:list()
      return nil, "no memory", false
    end
    return saved(sd, key, ...)
  end
  self.p:counter("publishing_c", "Publication", {"k"}):inc(1, {"x"})
  d.safe_set = saved
  luaunit.assertNotNil(seen)
  luaunit.assertNil(find_idx(seen, 'publishing_c{k="x"}'))
  luaunit.assertNil(parse_samples(reader)['publishing_c{k="x"}'])
end

function TestPrometheus:testPeerLookupPreservesLeaseDuringPublication()
  local writer, d = self.p, self.dict
  local peer = require("prometheus").init("metrics")
  local c = writer:counter("publishing_ttl", nil, nil, 60)
  local kp = writer.key_index.kp
  local write = d.safe_set
  local lease_key
  function d.safe_set(dict, key, ...)
    if key:sub(1, #kp + 1) == kp .. "S" then
      lease_key = kp .. "L" .. key:sub(#kp + 2)
      assert(dict:get(lease_key))
      luaunit.assertNil(peer.key_index:lookup_sid(c.name, "", 0, 60, true))
    end
    return write(dict, key, ...)
  end
  c:inc(7)
  d.safe_set = write
  luaunit.assertNotNil(lease_key)
  luaunit.assertNotNil(d:get(lease_key))
  luaunit.assertEquals(parse_samples(peer).publishing_ttl, 7)
end

function TestPrometheus:testGaugeDeleteReadCountAndFingerprintCollisions()
  local g = self.p:gauge("remove_me", "Remove", {"k"})
  local d, prefix = self.dict, self.p.key_index.kp .. "Dremove_me\0"
  local collision
  local tag = ngx.crc32_short(prefix .. '{k="500"}') % 255
  for i = 1, 1000 do
    g:set(i, {tostring(i)})
    if i ~= 500 and ngx.crc32_short(prefix .. '{k="' .. i .. '"}') % 255 == tag then
      collision = i
    end
  end
  luaunit.assertNotNil(collision)
  local reads, get = 0, d.get
  d.get = function(dict, key)
    reads = reads + 1
    return get(dict, key)
  end
  g:del({"500"})
  d.get = get
  luaunit.assertTrue(reads < 100, "single gauge delete performed " .. reads .. " reads")
  local s = parse_samples(self.p)
  luaunit.assertNil(s['remove_me{k="500"}'])
  luaunit.assertEquals(s['remove_me{k="' .. collision .. '"}'], collision)
end

function TestPrometheus:testGaugeDeleteWithMissingOrFailedFingerprintBlock()
  local g = self.p:gauge("hint_g", "Hint eviction", {"k"})
  local index, d = self.p.key_index, self.dict
  local encode = require("prometheus_resty_counter").encode_u48
  local target = index.kp .. 'Dhint_g\0{k="x"}'
  local block = index.kp .. "B" .. encode(0)
  for _, failure in ipairs({false, true}) do
    g:set(8, {"unused"})
    g:set(1, {"x"})
    local older = assert(d:get(target))
    g:del({"unused"})
    d:delete(target)
    g.lookup = {}
    g.lookup_cold = {}
    g.lookup_size = 0
    local write = d.safe_set
    if failure then
      d.safe_set = function(dict, key, ...)
        if key == block then
          return nil, "no memory"
        end
        return write(dict, key, ...)
      end
    else
      d:delete(block)
    end
    g:set(2, {"x"}) -- reuses the freed position while the older S is still live
    d.safe_set = write
    local newer = assert(d:get(target))
    luaunit.assertNotEquals(newer, older)
    g:del({"x"})
    luaunit.assertNil(d:get(index.kp .. "S" .. encode(older)))
    luaunit.assertNil(d:get(index.kp .. "S" .. encode(newer)))
    luaunit.assertEquals(index:stats().active_series, 0)
  end
end

function TestPrometheus:testOversizedKeyRejectedWithoutThrow()
  local huge = string.rep("x", 70000)
  local c = self.p:counter("huge_c", "Huge", {"k"})
  c:inc(1, {huge})
  local s = parse_samples(self.p)
  luaunit.assertEquals(s["nginx_metric_errors_total"], 1)
end

function TestPrometheus.testPeerInstanceRendersUnregisteredMetrics()
  local writer = require("prometheus").init("metrics")
  local reader = require("prometheus").init("metrics")
  local wg = writer:gauge("peer_g", "Peer gauge", {"k"})
  local wh = writer:histogram("peer_h", "Peer hist", {"k"}, {1, 10})
  wg:set(9, {"x"})
  wh:observe(5, {"x"})
  writer._counter:sync()

  local s = parse_samples(reader)
  luaunit.assertEquals(s['peer_g{k="x"}'], 9)
  luaunit.assertEquals(s['peer_h_bucket{k="x",le="1"}'], 0)
  luaunit.assertEquals(s['peer_h_bucket{k="x",le="10"}'], 1)
  luaunit.assertEquals(s['peer_h_count{k="x"}'], 1)
end

function TestPrometheus.testV1ToV2HotReloadMigration()
  local d = setmetatable({}, SimpleDict)
  d:set("__ngx_prom__key_count", 2)
  d:set("__ngx_prom__key_1", "legacy_v1_metric")
  d:set("legacy_v1_metric", 99)
  ngx.shared.mig_metrics = d

  luaunit.assertErrorMsgContains("v1 metrics", require("prometheus").init, "mig_metrics")
  luaunit.assertNil(d:get("__ngx_prom__schema_ver"))
  luaunit.assertEquals(d:get("legacy_v1_metric"), 99)
  ngx.shared.mig_metrics = nil
end

function TestPrometheus.testOverflowMonotonicUnderDirectInputAndWatermarkReset()
  local d = setmetatable({cap_bytes = 1048576, free_bytes = 1048576}, SimpleDict)
  ngx.shared.ov_mono_metrics = d
  local p = require("prometheus").init("ov_mono_metrics", {
    on_full = "overflow",
    max_series_per_metric = 3,
    watermark_free_ratio = 0.1,
  })
  local c = p:counter("ov_exp", "Expiring overflow counter", {"k"}, 1)
  for i = 1, 4 do
    c:inc(1, {"k" .. i})
  end
  -- Direct client label "__overflow__" must NOT reset monotonic overflow across TTL
  c:inc(10, {"__overflow__"})
  p._counter:sync()
  sleep(2)
  c:inc(5, {"__overflow__"})
  luaunit.assertEquals(parse_samples(p)['ov_exp{k="__overflow__"}'], 17)

  -- reset() while below soft watermark must still recreate __overflow__ sink
  d.free_bytes = 100
  c:reset()
  d:set("__ngx_prom__v2_free_top", 0)
  c:inc(3, {"any"})
  luaunit.assertEquals(parse_samples(p)['ov_exp{k="__overflow__"}'], 3)
  ngx.shared.ov_mono_metrics = nil
end

function TestPrometheus:testHistogramUsesCommittedLayoutDuringReload()
  local old = self.p:histogram("reload_h", "Reload", {"k"}, {1})
  old:observe(5, {"before"})
  self.p._counter:sync()
  local peer = require("prometheus").init("metrics")
  local add = self.dict.add
  self.dict.add = function(dict, key, ...)
    if key == peer.key_index.lock_key then
      return nil, "no memory", false
    end
    return add(dict, key, ...)
  end
  local new = peer:histogram("reload_h", "Reload", {"k"}, {10})
  local pending = parse_samples(peer)
  self.dict.add = add
  luaunit.assertFalse(new._meta_synced)
  luaunit.assertEquals(pending['reload_h_bucket{k="before",le="1"}'], 0)
  luaunit.assertEquals(pending['reload_h_bucket{k="before",le="+Inf"}'], 1)
  luaunit.assertNil(pending['reload_h_bucket{k="before",le="10"}'])

  -- A writer can register another old-layout SID after the first cleanup scan.
  local remove = peer.key_index.remove_metric
  peer.key_index.remove_metric = function(store, ...)
    local err = remove(store, ...)
    old:observe(5, {"during"})
    luaunit.assertNotNil(self.dict:get(peer.key_index.kp .. 'Dreload_h\0{k="during"}'))
    self.dict:delete(store.next_sid_key)
    return err
  end
  new:observe(5, {"after"})
  peer.key_index.remove_metric = remove
  luaunit.assertTrue(new._meta_synced)
  old:observe(5, {"late"})
  old:observe(5, {"after"})
  luaunit.assertStrContains(table.concat(ngx.logs or {}, "\n"),
    "Histogram bucket layout is no longer active for reload_h")
  for _, inst in ipairs({self.p, peer}) do
    local rows = parse_samples(inst)
    luaunit.assertEquals(rows['reload_h_bucket{k="after",le="10"}'], 1)
    luaunit.assertEquals(rows['reload_h_count{k="after"}'], 1)
    luaunit.assertNil(rows['reload_h_count{k="before"}'])
    luaunit.assertNil(rows['reload_h_count{k="during"}'])
    luaunit.assertNil(rows['reload_h_count{k="late"}'])
  end
  local reader = require("prometheus").init("metrics")
  luaunit.assertEquals(parse_samples(reader)['reload_h_count{k="after"}'], 1)
  self.dict:delete(peer.key_index.kp .. "Mreload_h")
  for _, inst in ipairs({reader, self.p, peer}) do
    luaunit.assertNil(parse_samples(inst)['reload_h_count{k="after"}'])
  end
end

function TestPrometheus:testRejectedHistogramWritePreservesActiveLease()
  local original_now = ngx.now
  local now = 100
  ngx.now = function() return now end
  self.dict.now_fn = ngx.now
  local old_expiring = self.p:histogram("becomes_permanent", nil, nil, {1}, 1)
  local old_permanent = self.p:histogram("becomes_expiring", nil, nil, {1})
  local peer = require("prometheus").init("metrics")
  local permanent = peer:histogram("becomes_permanent", nil, nil, {10})
  local expiring = peer:histogram("becomes_expiring", nil, nil, {10}, 1)
  permanent:observe(5)
  expiring:observe(5)
  peer._counter:sync()
  old_expiring:observe(5)
  old_permanent:observe(5)
  now = 102
  local samples = parse_samples(peer)
  ngx.now = original_now
  luaunit.assertEquals(samples.becomes_permanent_count, 1)
  luaunit.assertNil(samples.becomes_expiring_count)
end

function TestPrometheus:testRetiredMetricTypesCannotWriteReplacement()
  local previous = require("prometheus").init("metrics", {on_full = "overflow"})
  local g = previous:gauge("gauge_to_hist", nil, {"k"})
  local c = previous:counter("counter_to_gauge", nil, {"k"})
  local h = previous:histogram("hist_to_gauge", nil, {"k"}, {1})
  g:set(20, {"shared"})
  c:inc(20, {"shared"})
  h:observe(20, {"shared"})
  previous._counter:sync()

  local current = require("prometheus").init("metrics", {on_full = "overflow"})
  local new_hist = current:histogram("gauge_to_hist", nil, {"k"}, {10})
  local new_gauge = current:gauge("counter_to_gauge", nil, {"k"})
  local new_scalar = current:gauge("hist_to_gauge", nil, {"k"})
  for _, label in ipairs({"shared", "__overflow__"}) do
    new_hist:observe(5, {label})
    new_gauge:set(3, {label})
    new_scalar:set(4, {label})
  end
  current._counter:sync()
  for _, label in ipairs({"shared", "__overflow__", "late"}) do
    g:set(900, {label})
    c:inc(700, {label})
    h:observe(600, {label})
  end
  previous._counter:sync()
  local rows = parse_samples(current)
  for _, label in ipairs({"shared", "__overflow__"}) do
    local suffix = '{k="' .. label .. '"}'
    luaunit.assertEquals(rows["gauge_to_hist_sum" .. suffix], 5)
    luaunit.assertEquals(rows["gauge_to_hist_count" .. suffix], 1)
    luaunit.assertEquals(rows["counter_to_gauge" .. suffix], 3)
    luaunit.assertEquals(rows["hist_to_gauge" .. suffix], 4)
  end
  luaunit.assertNil(rows['counter_to_gauge{k="late"}'])
  luaunit.assertNil(rows['hist_to_gauge{k="late"}'])
  luaunit.assertNil(self.dict:get(self.p.key_index.kp .. 'Dgauge_to_hist\0{k="late"}'))
end

function TestPrometheus:testPendingRegistrationCannotReplaceLaterDeclaration()
  self.gauge1:set(1) -- A fresh family in log phase has to defer its directory scan.
  local original_phase = ngx.get_phase
  local active = require("prometheus").init("metrics")
  for _, path in ipairs({"scrape", "first_write", "lock", "target"}) do
    local name = "pending_decl_" .. path
    ngx.get_phase = function() return "log" end
    local pending = self.p:counter(name)
    ngx.get_phase = original_phase
    luaunit.assertFalse(pending._meta_synced)
    if path == "target" then
      active:counter(name):inc(7)
    elseif path == "lock" then
      local add = self.dict.add
      self.dict.add = function(d, key, ...)
        if key == active.key_index.lock_key then
          d.add = add
          active:gauge(name):set(7)
        end
        return add(d, key, ...)
      end
    else
      active:gauge(name):set(7)
    end
    if path == "scrape" then
      self.p:metric_data()
    else
      pending:inc(3)
    end
    local raw = table.concat(self.p:metric_data())
    local typ = path == "target" and "counter" or "gauge"
    luaunit.assertStrContains(raw, "# TYPE " .. name .. " " .. typ .. "\n")
    luaunit.assertEquals(parse_samples(active)[name], path == "target" and 10 or 7)
  end
end

function TestPrometheus:testPendingHandleCannotDeleteSameTypePeer()
  self.gauge1:set(1)
  local active = require("prometheus").init("metrics")
  local phase = ngx.get_phase
  for _, op in ipairs({"del", "reset"}) do
    local name = "pending_" .. op
    ngx.get_phase = function() return "log" end
    local pending = self.p:gauge(name, "Pending")
    ngx.get_phase = phase
    luaunit.assertFalse(pending._meta_synced)
    active:gauge(name, "Current"):set(7)
    if op == "del" then
      pending:set(999) -- Retire the declaration before deleting the series.
    end
    pending[op](pending)
    luaunit.assertEquals(parse_samples(active)[name], 7)
  end
end

function TestPrometheus:testShapeCleanupRechecksDescriptorBeforeDeleting()
  local owner = require("prometheus").init("metrics")
  local current = require("prometheus").init("metrics")
  for _, attempt in ipairs({"initial", "retry"}) do
    local name = attempt .. "_cleanup"
    self.p:gauge(name, "Old"):set(7)
    local counter
    if attempt == "retry" then
      local phase = ngx.get_phase
      ngx.get_phase = function() return "log" end
      counter = owner:counter(name)
      ngx.get_phase = phase
      luaunit.assertFalse(counter._meta_synced)
    end
    local store = owner.key_index
    local remove = store.remove_metric
    store.remove_metric = function(s, ...)
      s.remove_metric = remove
      current:gauge(name, "Current"):set(9)
      return remove(s, ...)
    end
    if not counter then
      counter = owner:counter(name)
    end
    counter:inc(4)
    luaunit.assertEquals(parse_samples(current)[name], 9)
    luaunit.assertStrContains(table.concat(owner:metric_data()), "# HELP " .. name .. " Current\n")
  end
end

function TestPrometheus:testExplicitRegistrationRecoversEvictedDescriptor()
  local Prometheus = require("prometheus")
  local old = self.p:gauge("lost_descriptor", "Retired", {"k"})
  old:set(-9, {"hot"})
  local reader = Prometheus.init("metrics")
  luaunit.assertStrContains(table.concat(reader:metric_data()), "# TYPE lost_descriptor gauge\n")
  local active = Prometheus.init("metrics")
  local counter = active:counter("lost_descriptor", "Current", {"k"})
  counter:inc(7, {"hot"})
  active._counter:sync()
  local mk = active.key_index.kp .. "Mlost_descriptor"
  self.dict:delete(mk)
  local raw = table.concat(self.p:metric_data()) .. table.concat(reader:metric_data())
  luaunit.assertNotStrContains(raw, "# TYPE lost_descriptor")
  luaunit.assertNil(self.dict:get(mk))
  old:set(999, {"hot"})
  counter:inc(1, {"cold"})
  luaunit.assertStrContains(table.concat(ngx.logs or {}, "\n"), "Missing shared metric metadata for lost_descriptor")
  luaunit.assertNil(self.dict:get(mk))
  local restored = Prometheus.init("metrics")
  restored:counter("lost_descriptor", "Current", {"k"}):inc(3, {"hot"})
  old:set(999, {"hot"})
  local samples = parse_samples(restored)
  luaunit.assertEquals(samples['lost_descriptor{k="hot"}'], 3)
  luaunit.assertNil(samples['lost_descriptor{k="cold"}'])
  luaunit.assertStrContains(table.concat(reader:metric_data()), "# TYPE lost_descriptor counter\n")

  local no_series = self.p:gauge("never_observed")
  self.dict:delete(active.key_index.kp .. "Mnever_observed")
  no_series:set(9)
  luaunit.assertNil(parse_samples(self.p).never_observed)
  restored:gauge("never_observed"):set(2)
  luaunit.assertEquals(parse_samples(restored).never_observed, 2)
end

function TestPrometheus:testEvictedHistogramMetadataBeforeRegistration()
  local h = self.p:histogram("layout_loss", "Histogram", {"k"}, {1})
  h:observe(5, {"old"})
  self.p._counter:sync()
  local peer = require("prometheus").init("metrics")
  self.dict:delete(self.p.key_index.kp .. "Mlayout_loss")
  local replacement = peer:histogram("layout_loss", "Histogram", {"k"}, {10})
  replacement:observe(5, {"new"})
  h:observe(5, {"late"})
  for _, instance in ipairs({self.p, peer}) do
    local samples = parse_samples(instance)
    luaunit.assertNil(samples['layout_loss_count{k="old"}'])
    luaunit.assertNil(samples['layout_loss_count{k="late"}'])
    luaunit.assertEquals(samples['layout_loss_bucket{k="new",le="10"}'], 1)
    luaunit.assertEquals(samples['layout_loss_sum{k="new"}'], 5)
  end
end

function TestPrometheus:testClaimedRawReservationRetiredAfterMetadataLoss()
  local store = self.p.key_index
  local dkey = store.kp .. "Dreserved" .. "\0"
  assert(not store:add("reserved", "eviction"))
  local sid = assert(self.dict:get(dkey))
  local old = self.p:gauge("reserved")
  old:set(-9)
  luaunit.assertEquals(self.dict:get(dkey), sid)
  local encode = require("prometheus_resty_counter").encode_u48
  self.dict:delete(store.kp .. "V" .. encode(sid) .. "\0")
  self.dict:delete(store.kp .. "Mreserved")
  local current = require("prometheus").init("metrics")
  current:counter("reserved"):inc(3)
  old:set(999)
  luaunit.assertNotEquals(self.dict:get(dkey), sid)
  luaunit.assertEquals(parse_samples(current).reserved, 3)
end

function TestPrometheus:testRetiredMetricCannotDeleteOrResetReplacement()
  local old = self.p:gauge("remove_after_reload", nil, {"k"})
  old:set(9, {"shared"})
  local current = require("prometheus").init("metrics", {on_full = "overflow"})
  local d, store = self.dict, self.p.key_index
  local add = d.add
  -- Commit the replacement after del() has scanned its targets and before
  -- it acquires the index lock and rereads the directory.
  local replacement
  d.add = function(dict, key, ...)
    if key == store.lock_key then
      d.add = add
      replacement = current:histogram("remove_after_reload", nil, {"k"}, {10})
      for _, label in ipairs({"shared", "other", "__overflow__"}) do
        replacement:observe(5, {label})
      end
      current._counter:sync()
    end
    return add(dict, key, ...)
  end
  old:del({"shared"})
  luaunit.assertNotNil(replacement)
  luaunit.assertEquals(parse_samples(current)['remove_after_reload_sum{k="shared"}'], 5)
  old:reset()
  local rows = parse_samples(current)
  for _, label in ipairs({"shared", "other", "__overflow__"}) do
    luaunit.assertEquals(rows['remove_after_reload_count{k="' .. label .. '"}'], 1)
  end
  local next_instance = require("prometheus").init("metrics")
  local same = next_instance:histogram("remove_after_reload", nil, {"k"}, {10})
  same:reset()
  luaunit.assertNil(parse_samples(current)['remove_after_reload_sum{k="shared"}'])
  replacement:observe(3, {"new"})
  local newer = require("prometheus").init("metrics")
  local changed = newer:histogram("remove_after_reload", nil, {"k"}, {20})
  changed:observe(6, {"new"})
  replacement:reset()
  luaunit.assertEquals(parse_samples(newer)['remove_after_reload_sum{k="new"}'], 6)
end

function TestPrometheus:testBusyHistogramLayoutChangeRetriesWithNewCutoff()
  local old = self.p:histogram("busy_layout", "Histogram", nil, {1})
  old:observe(5)
  self.p._counter:sync()
  local peer = require("prometheus").init("metrics")
  local store = peer.key_index
  local remove = store.remove_metric
  store.remove_metric = function(index, ...)
    local err = remove(index, ...)
    -- Other families consume IDs while the unlocked position scan yields.
    assert(self.dict:incr(index.next_sid_key, 1000))
    return err
  end
  local new = peer:histogram("busy_layout", "Histogram", nil, {10})
  store.remove_metric = remove
  luaunit.assertFalse(new._meta_synced)
  luaunit.assertEquals(store:get_metric_meta("busy_layout").le_suffixes[1], 'le="1"}')
  new:observe(5)
  luaunit.assertEquals(parse_samples(peer)['busy_layout_bucket{le="10"}'], 1)
end

function TestPrometheus:testLayoutChangeCatchesUpAcrossSidBatches()
  local old = self.p:histogram("busy_tail", nil, {"k"}, {1})
  old:observe(5, {"before"})
  local unrelated = self.p:gauge("other_tail", nil, {"k"})
  local peer = require("prometheus").init("metrics")
  local store = peer.key_index
  local remove = store.remove_metric
  store.remove_metric = function(index, ...)
    local err = remove(index, ...)
    for i = 1, 33 do
      unrelated:set(1, {i})
    end
    old:observe(5, {"late"})
    return err
  end
  local replacement = peer:histogram("busy_tail", nil, {"k"}, {10})
  store.remove_metric = remove
  luaunit.assertTrue(replacement._meta_synced)
  replacement:observe(5, {"active"})
  local samples = parse_samples(peer)
  luaunit.assertNil(samples['busy_tail_count{k="late"}'])
  luaunit.assertEquals(samples['busy_tail_bucket{k="active",le="10"}'], 1)
  luaunit.assertEquals(samples['other_tail{k="33"}'], 1)
end

function TestPrometheus:testLargeLayoutCatchUpResumesWithoutScanningPositionsAgain()
  local unrelated = self.p:gauge("prior_tail", nil, {"k"})
  for i = 1, 400 do
    unrelated:set(i, {i})
  end
  local peer = require("prometheus").init("metrics")
  local store = peer.key_index
  local scans, remove = 0, store.remove_metric
  store.remove_metric = function(index, ...)
    scans = scans + 1
    local err = remove(index, ...)
    assert(self.dict:incr(index.next_sid_key, 300))
    return err
  end
  local g = peer:gauge("first_write_after_churn")
  luaunit.assertFalse(g._meta_synced)
  g:set(5)
  store.remove_metric = remove
  luaunit.assertEquals(scans, 1)
  luaunit.assertEquals(parse_samples(peer).first_write_after_churn, 5)
end

function TestPrometheus:testBucketLabelsRoundTripAdjacentDoubles()
  local buckets = {1e-20, 1e-20 + 2 ^ -119, 0.000000123456789, 1, 1 + 2 ^ -52}
  local h = self.p:histogram("precise_h", nil, nil, buckets)
  for _, bound in ipairs(buckets) do
    h:observe(bound)
  end
  local raw = table.concat(self.p:metric_data())
  local pos = 0
  for label, count in raw:gmatch('precise_h_bucket{le="([^"]+)"} (%d+)\n') do
    if label ~= "+Inf" then
      pos = pos + 1
      luaunit.assertEquals(tonumber(label), buckets[pos])
      luaunit.assertEquals(tonumber(count), pos)
    end
  end
  luaunit.assertEquals(pos, #buckets)
end

function TestPrometheus:testExtremeBucketsReloadShapeAndDirectoryDedupe()
  local h_sub = self.p:histogram("sub_micro_h", "Sub micro", nil, {1e-7, 5e-7})
  local h_big = self.p:histogram("huge_bound_h", "Huge bound", nil, {1, 1e100})
  h_sub:observe(2e-7)
  h_big:observe(5)
  self.p._counter:sync()
  local raw = table.concat(self.p:metric_data())
  luaunit.assertStrContains(raw, 'sub_micro_h_bucket{le="1e-07"} 0\n')
  luaunit.assertStrContains(raw, 'sub_micro_h_bucket{le="5e-07"} 1\n')
  luaunit.assertStrContains(raw, 'huge_bound_h_bucket{le="1"} 0\n')
  luaunit.assertEquals(parse_samples(self.p)["nginx_metric_errors_total"], 0)

  -- Reload with updated histogram bucket shape clears incompatible old slots
  local p2 = require("prometheus").init("metrics")
  local h_reloaded = p2:histogram("huge_bound_h", "Huge bound", nil, {2, 20})
  h_reloaded:observe(10)
  p2._counter:sync()
  local s = parse_samples(p2)
  luaunit.assertEquals(s['huge_bound_h_bucket{le="2"}'], 0)
  luaunit.assertEquals(s['huge_bound_h_bucket{le="20"}'], 1)

  -- Simulated eviction of cold D<mname>\0<lsuf> must not emit duplicate lines
  local dc = self.p:counter("dedup_c", "Dedup", {"k"})
  dc:inc(10, {"hot"})
  self.p._counter:sync()
  self.dict:delete(self.p.key_index.kp .. "Ddedup_c\0{k=\"hot\"}")
  dc.lookup = {}
  dc.lookup_cold = {}
  dc.lookup_size = 0
  dc:inc(4, {"hot"})
  self.p._counter:sync()
  local out = table.concat(self.p:metric_data())
  local _, count = out:gsub('dedup_c{k="hot"} ', "")
  luaunit.assertEquals(count, 1)
  luaunit.assertEquals(parse_samples(self.p)['dedup_c{k="hot"}'], 4)
  -- del() after D eviction and shadowing must remove all duplicate entries
  dc:del({"hot"})
  luaunit.assertNil(parse_samples(self.p)['dedup_c{k="hot"}'])
end

function TestPrometheus:testCrossWorkerRevivalIsolationOverflowUTF8AndLockTimeout()
  -- 1. Invalid UTF-8 suffix after "__overflow__" must not wipe monotonic overflow
  local ov_p = require("prometheus").init("metrics", {
    on_full = "overflow",
    max_series_per_metric = 3,
  })
  local ov_c = ov_p:counter("ov_utf8_exp", "Overflow UTF8", {"k"}, 1)
  for i = 1, 4 do
    ov_c:inc(1, {"u" .. i})
  end
  ov_c:inc(10, {"__overflow__"})
  ov_p._counter:sync()
  ov_c:inc(1, {"__overflow__\255"})
  ov_p._counter:sync()
  luaunit.assertEquals(parse_samples(ov_p)['ov_utf8_exp{k="__overflow__"}'], 13)

  -- 2. Isolated second worker counter buffer must drop pre-expiry increments on revival
  local rc_lib = require("prometheus_resty_counter")
  local w1 = require("prometheus").init("metrics", {sync_interval = 2})
  local w2 = require("prometheus").init("metrics", {sync_interval = 2})
  local w2_st = {
    dict = self.dict,
    kp = w2.key_index.kp,
    ctl_prefix = "__ngx_prom__",
    increments = {},
    slot_increments = {},
    leases = {},
    sid_bytes_cache = {},
    sid_cache_count = 0,
  }
  w2._counter = setmetatable({
    dict = self.dict,
    state = w2_st,
    increments = w2_st.increments,
    slot_increments = w2_st.slot_increments,
    leases = w2_st.leases,
    sid_bytes_cache = w2_st.sid_bytes_cache,
    error_metric_name = w2.error_metric_name,
  }, {__index = rc_lib})

  local c1 = w1:counter("xw_revive", "Cross worker revive", {"k"}, 1)
  local c2 = w2:counter("xw_revive", "Cross worker revive", {"k"}, 1)
  c2:inc(100, {"api"}) -- buffered in worker 2 before expiry
  sleep(2)
  c1:inc(1, {"api"})   -- worker 1 revives expired series with fresh sid
  w1._counter:sync()
  w2._counter:sync()   -- worker 2 late sync must drop stale +100
  luaunit.assertEquals(parse_samples(w1)['xw_revive{k="api"}'], 1)

  -- 3. Yieldable phase lock contention respects 50ms deadline instead of 3s stall
  self.dict:set("__ngx_prom__v2_idx_lock", true, 5)
  local sleeps = 0
  local mock_t = 1000
  local orig_sleep, orig_phase = ngx.sleep, ngx.get_phase
  local orig_now, orig_upd = ngx.now, ngx.update_time
  ngx.get_phase = function() return "content" end
  ngx.now = function() return mock_t end
  ngx.update_time = function() end
  ngx.sleep = function(sec)
    sleeps = sleeps + 1
    mock_t = mock_t + (sec or 0)
  end
  c1:inc(1, {"lock_timeout_test"})
  ngx.sleep = orig_sleep
  ngx.get_phase = orig_phase
  ngx.now = orig_now
  ngx.update_time = orig_upd
  self.dict:delete("__ngx_prom__v2_idx_lock")
  luaunit.assertTrue(sleeps >= 45 and sleeps <= 55)

  -- 4. Non-yieldable phase (e.g. log_by_lua) bounds lock attempts without spinning 50ms,
  --    and owner-token guarded release_lock never deletes another holder's lock.
  self.dict:set("__ngx_prom__v2_idx_lock", 999999, 5)
  local log_adds, log_sleeps = 0, 0
  local orig_add = self.dict.add
  self.dict.add = function(sd, k, v, exp)
    if k == "__ngx_prom__v2_idx_lock" then
      log_adds = log_adds + 1
    end
    return orig_add(sd, k, v, exp)
  end
  ngx.get_phase = function() return "log" end
  ngx.sleep = function() log_sleeps = log_sleeps + 1 end
  local mut_lbl = {"non_yield_lock_test"}
  c1:inc(1, mut_lbl)
  mut_lbl[1] = "mutated_after_log"
  self.dict.add = orig_add
  ngx.sleep = orig_sleep
  ngx.get_phase = orig_phase
  luaunit.assertEquals(log_sleeps, 0)
  luaunit.assertEquals(log_adds, 8)
  -- Peer releases lock before sync -> deferred non_yield_lock_test flushes with 0 loss!
  self.dict:delete("__ngx_prom__v2_idx_lock")
  w1._counter:sync()
  luaunit.assertEquals(parse_samples(w1)['xw_revive{k="non_yield_lock_test"}'], 1)

  -- If lock remains stuck across sync(), deferred item logs lock timeout and increments errors
  local err_before_stuck = parse_samples(w1)["nginx_metric_errors_total"] or 0
  self.dict:set("__ngx_prom__v2_idx_lock", 999999, 5)
  ngx.get_phase = function() return "log" end
  c1:inc(1, {"stuck_lock_test"})
  ngx.get_phase = orig_phase
  w1._counter:sync()
  self.dict:delete("__ngx_prom__v2_idx_lock")
  local post_lock_samples = parse_samples(w1)
  luaunit.assertEquals(post_lock_samples['xw_revive{k="stuck_lock_test"}'], 1)
  luaunit.assertEquals(post_lock_samples["nginx_metric_errors_total"], err_before_stuck + 1)

  -- Simulate lock stolen by another worker during critical section (stalled >5s TTL):
  -- Worker A's release_lock must NOT delete Worker B's distinct lock token!
  local orig_get = self.dict.get
  local stole_lock = false
  self.dict.get = function(sd, k)
    if not stole_lock and k == "__ngx_prom__v2_free_top" then
      stole_lock = true
      sd.dict["__ngx_prom__v2_idx_lock"] = {value = 777777, expired = dict_now(sd) + 5}
    end
    return orig_get(sd, k)
  end
  c1:inc(1, {"owner_token_test"})
  self.dict.get = orig_get
  luaunit.assertEquals(self.dict:get("__ngx_prom__v2_idx_lock"), 777777)
  self.dict:delete("__ngx_prom__v2_idx_lock")
end

function TestPrometheus:testBatchedExpiryReclaimSharedTimerGuardAndShdictWriteChecks()
  -- 1. scan_and_reclaim_expired batches lock + bump_del_ver (<= ceil(100/32) = 4 bumps)
  local t = 5000
  local d = setmetatable({
    cap_bytes = 1048576,
    free_bytes = 1048576,
    now_fn = function() return t end,
  }, SimpleDict)
  ngx.shared.rev_batch_metrics = d
  local orig_now = ngx.now
  ngx.now = function() return t end

  local p1 = require("prometheus").init("rev_batch_metrics", {sync_interval = 5})
  local cb_exp = p1:counter("batch_exp_c", "Batch exp", {"k"}, 1)
  for i = 1, 100 do
    cb_exp:inc(1, {"e_" .. i})
  end
  p1._counter:sync()
  t = 5005

  local del_ver_bumps = 0
  local orig_incr = d.incr
  d.incr = function(sd, k, v, init)
    if k == "__ngx_prom__v2_del_ver" then
      del_ver_bumps = del_ver_bumps + 1
    end
    return orig_incr(sd, k, v, init)
  end
  p1.key_index:remove_expired_keys()
  d.incr = orig_incr
  luaunit.assertEquals(del_ver_bumps, 4)
  luaunit.assertEquals(p1:stats().active_series, 0)

  -- 2. Effective shared timer interval (p1 sync_interval=5) guards p2 (sync_interval=0.4)
  local p2 = require("prometheus").init("rev_batch_metrics", {sync_interval = 0.4})
  local c_short_guard = p2:counter("shared_timer_c", "Shared timer", {"k"}, 3)
  t = 5010
  c_short_guard:inc(10, {"s1"}) -- expires at 5013
  p2._counter:sync()
  t = 5011.9 -- 5011.9 + 1 < 5013 (old guard=1 would NOT renew!), but eff_sync=5 -> guard=10!
  c_short_guard:inc(5, {"s1"})
  t = 5013.5 -- past initial 5013 deadline before 5s timer ran, yet within renewed 5014.9!
  p2._counter:sync()
  luaunit.assertEquals(parse_samples(p2)['shared_timer_c{k="s1"}'], 15)

  -- 3. Checked shdict set/expire failure paths (bump_del_ver, next_sid repair, counter expire)
  local orig_set = d.set
  local known_before = p1.key_index.known_del_ver
  d:set("__ngx_prom__v2_del_ver", 1) -- force v <= known_del_ver repair branch
  d.set = function(sd, k, v, exp)
    if k == "__ngx_prom__v2_del_ver" then
      return false, "no memory", false
    end
    return orig_set(sd, k, v, exp)
  end
  local rerr = p1.key_index:remove_series("shared_timer_c", '{k="s1"}', "evict_err", true)
  d.set = orig_set
  luaunit.assertEquals(rerr, "no memory")
  luaunit.assertEquals(p1.key_index.known_del_ver, known_before)

  d:set("__ngx_prom__v2_next_sid", 0) -- force next_sid <= known_next_sid repair branch
  d.set = function(sd, k, v, exp)
    if k == "__ngx_prom__v2_next_sid" then
      return false, "write failed", false
    end
    return orig_set(sd, k, v, exp)
  end
  c_short_guard:inc(1, {"fail_sid_repair"})
  d.set = orig_set
  p2._counter:sync()
  luaunit.assertNil(parse_samples(p2)['shared_timer_c{k="fail_sid_repair"}'])

  local orig_expire = d.expire
  d.expire = function(sd, k, exp)
    if k == "raw_exp_fail_k" then
      return nil, "expire failed"
    end
    return orig_expire(sd, k, exp)
  end
  p2._counter:incr("raw_exp_fail_k", 1, 5)
  luaunit.assertFalse(p2._counter:sync())
  d.expire = orig_expire

  ngx.now = orig_now
  ngx.shared.rev_batch_metrics = self.dict
end

function TestPrometheus.testWatermarkFlushCooldownOverflowFilterAndKeyIndexDefaults()
  -- 1. Watermark reclaim cooldown prevents per-request scan and never calls flush_expired inline
  local d = setmetatable({cap_bytes = 1048576, free_bytes = 1048576}, SimpleDict)
  local flushes = 0
  local reclaim_scans = 0
  local orig_safe_set = d.safe_set
  d.flush_expired = function(sd, n)
    flushes = flushes + 1
    return SimpleDict.flush_expired(sd, n)
  end
  d.safe_set = function(sd, k, v, exp)
    if k == "__ngx_prom__v2_reclaim_cur" then
      reclaim_scans = reclaim_scans + 1
    end
    return orig_safe_set(sd, k, v, exp)
  end
  ngx.shared.wm_cd_metrics = d
  local p = require("prometheus").init("wm_cd_metrics", {
    watermark_free_ratio = 0.1,
    on_full = "overflow",
  })
  local c_exp = p:counter("wm_exp_c", "Expiring", {"k"}, 1)
  c_exp:inc(1, {"live"})
  d.free_bytes = 100 -- below 10% watermark while v2_has_expiring is true
  local real_now = ngx.now
  local now = real_now()
  ngx.now = function() return now end
  d.now_fn = ngx.now
  for i = 1, 50 do
    c_exp:inc(1, {"flood_" .. i})
  end
  ngx.now = real_now
  d.now_fn = nil
  luaunit.assertEquals(flushes, 0)
  luaunit.assertEquals(reclaim_scans, 1)

  -- 2. Non-capacity error (oversized key) must NOT route into __overflow__
  p._counter:sync()
  local ov_before = parse_samples(p)['wm_exp_c{k="__overflow__"}']
  c_exp:inc(1, {string.rep("z", 70000)})
  p._counter:sync()
  luaunit.assertEquals(parse_samples(p)['wm_exp_c{k="__overflow__"}'], ov_before)

  -- 3. sync() must not write dead bucket slots after lease expires
  d.free_bytes = 1048576
  local h_exp = p:histogram("dead_sync_h", "Dead sync", {"k"}, {1, 10}, 1)
  h_exp:observe(5, {"dead"})
  sleep(2)
  local incr_calls = 0
  local orig_incr = d.incr
  d.incr = function(sd, k, v, init)
    if k ~= "nginx_metric_errors_total" then
      incr_calls = incr_calls + 1
    end
    return orig_incr(sd, k, v, init)
  end
  p._counter:sync()
  d.incr = orig_incr
  luaunit.assertEquals(incr_calls, 0)

  -- 4. KeyIndex:add without err_msg_lru_eviction still returns non-nil error on full
  d.free_bytes = 100
  d:delete("__ngx_prom__v2_wm_flush")
  local ki = require("prometheus_keys").new(d, "_ki_def_", 0, false, 0.1)
  luaunit.assertEquals(ki:add("k_fail"), "lru eviction")
  ngx.shared.wm_cd_metrics = nil

  -- 5. init_worker() without args preserves sync_interval passed in init_by_lua
  ngx.shared.si_metrics = setmetatable({}, SimpleDict)
  local orig_phase = ngx.get_phase
  ngx.get_phase = function() return "init" end
  local p_si = require("prometheus").init("si_metrics", {sync_interval = 5})
  ngx.get_phase = function() return "init_worker" end
  p_si:init_worker()
  ngx.get_phase = orig_phase
  luaunit.assertEquals(p_si.sync_interval, 5)
  ngx.shared.si_metrics = nil
end

function TestPrometheus:testOnDemandExpiryReclaimFreeStackAndLabelTypeGuard()
  -- 1. Non-table label_values logs error safely instead of throwing on #label_values
  local c = self.p:counter("bad_lv_c", "Bad lv", {"k"})
  local g = self.p:gauge("bad_lv_g", "Bad lv g")
  c:inc(1, 200)
  g:set(1, "not_a_table")
  luaunit.assertEquals(parse_samples(self.p)["nginx_metric_errors_total"], 2)

  -- 2. Invalid watermark_free_ratio >= 1 or < 0 fails fast on init
  luaunit.assertErrorMsgContains("watermark_free_ratio", function()
    require("prometheus").init("metrics", {watermark_free_ratio = 5})
  end)

  -- 3. On-demand expiry reclaim unblocks both max_series_per_metric and watermark
  local t = 2000
  local d = setmetatable({
    cap_bytes = 1048576,
    free_bytes = 1048576,
    now_fn = function() return t end,
  }, SimpleDict)
  ngx.shared.reclaim_metrics = d
  local orig_now = ngx.now
  ngx.now = function() return t end

  local p = require("prometheus").init("reclaim_metrics", {
    watermark_free_ratio = 0.1,
    max_series_per_metric = 2,
  })
  local mc = p:counter("cap_exp_c", "Cap exp", {"k"}, 2)
  mc:inc(1, {"s1"})
  mc:inc(1, {"s2"})
  p._counter:sync()

  -- Expire both series without calling remove_expired_keys(); new series must succeed!
  t = 2005
  d.free_bytes = 96000 -- simulate slab free_space pinned 1-2 pages below 10% watermark
  mc:inc(7, {"s3_fresh"})
  p._counter:sync()
  luaunit.assertEquals(parse_samples(p)['cap_exp_c{k="s3_fresh"}'], 7)

  -- 4. Non-expiring counter recovers after S<sid> eviction once check_at elapses
  d.free_bytes = 1048576
  local pc = p:counter("perm_heal_c", "Perm heal", {"k"})
  pc:inc(10, {"p1"})
  p._counter:sync()
  for k in pairs(d.dict) do
    if type(k) == "string" and k:sub(1, #p.key_index.kp + 1) == p.key_index.kp .. "S" then
      d:delete(k)
    end
  end
  d:delete(p.key_index.kp .. "Dperm_heal_c\0{k=\"p1\"}")
  t = 2010
  pc:inc(5, {"p1"})
  p._counter:sync()
  luaunit.assertEquals(parse_samples(p)['perm_heal_c{k="p1"}'], 5)

  ngx.now = orig_now
  ngx.shared.reclaim_metrics = nil
end

function TestPrometheus.testExptimeTransitionsRevivalOOMAndInitOptionValidation()
  -- 1. Init option boundary validation (NaN, Inf, <=0, non-numeric)
  luaunit.assertErrorMsgContains("lookup_max_size", function()
    require("prometheus").init("metrics", {lookup_max_size = 0 / 0})
  end)
  luaunit.assertErrorMsgContains("max_series_per_metric", function()
    require("prometheus").init("metrics", {max_series_per_metric = 0})
  end)
  luaunit.assertErrorMsgContains("remove_expired_keys_interval", function()
    require("prometheus").init("metrics", {remove_expired_keys_interval = 1 / 0})
  end)

  -- 2. Reload exptime > 0 -> nil (live upgrades in-place, expired resets cleanly)
  local t = 3000
  local d = setmetatable({
    cap_bytes = 1048576,
    free_bytes = 1048576,
    now_fn = function() return t end,
  }, SimpleDict)
  ngx.shared.ttl_tx_metrics = d
  local orig_now = ngx.now
  ngx.now = function() return t end

  local p_exp = require("prometheus").init("ttl_tx_metrics")
  local c_exp = p_exp:counter("reload_ttl_c", "TTL transition", {"k"}, 2)
  c_exp:inc(10, {"live"})
  c_exp:inc(10, {"expired"})
  p_exp._counter:sync()

  local p_perm = require("prometheus").init("ttl_tx_metrics")
  local c_perm = p_perm:counter("reload_ttl_c", "TTL transition", {"k"})
  c_perm:inc(5, {"live"}) -- upgrades "live" to permanent before TTL expires
  p_perm._counter:sync()
  t = 3005 -- "expired" lease is now past 2s TTL
  c_perm:inc(7, {"live"})
  c_perm:inc(3, {"expired"})
  p_perm._counter:sync()
  local s = parse_samples(p_perm)
  luaunit.assertEquals(s['reload_ttl_c{k="live"}'], 22)
  luaunit.assertEquals(s['reload_ttl_c{k="expired"}'], 3)

  -- 3. Reload permanent -> exptime=2 attaches lease and expires after 2s
  local p_exp2 = require("prometheus").init("ttl_tx_metrics")
  local c_exp2 = p_exp2:counter("reload_ttl_c", "TTL transition", {"k"}, 2)
  c_exp2:inc(1, {"live"})
  p_exp2._counter:sync()
  t = 3010
  luaunit.assertNil(parse_samples(p_exp2)['reload_ttl_c{k="live"}'])

  -- 4. Revival of cached series under genuine OOM routes to __overflow__ + callback
  local cb_hits = 0
  local p_ov = require("prometheus").init("ttl_tx_metrics", {
    on_full = "overflow",
    on_full_callback = function() cb_hits = cb_hits + 1 end,
  })
  local c_ov = p_ov:counter("rev_oom_c", "Rev OOM", {"k"}, 2)
  c_ov:inc(4, {"seen"})
  p_ov._counter:sync()
  t = 3015 -- "seen" expired, still cached in c_ov.lookup
  d.no_memory = true
  c_ov:inc(9, {"seen"})
  d.no_memory = false
  p_ov._counter:sync()
  luaunit.assertEquals(parse_samples(p_ov)['rev_oom_c{k="__overflow__"}'], 9)
  luaunit.assertTrue(cb_hits >= 1)

  -- 5. Unsynced expiring buffer survives permanent upgrade; perm->exp does not blackhole
  local rc_lib = require("prometheus_resty_counter")
  local w_old = require("prometheus").init("ttl_tx_metrics")
  local w_old_st = {
    dict = d,
    kp = w_old.key_index.kp,
    safe_write = true,
    ctl_prefix = "__ngx_prom__",
    increments = {},
    slot_increments = {},
    leases = {},
    sid_bytes_cache = {},
    sid_cache_count = 0,
  }
  w_old._counter = setmetatable({
    dict = d,
    state = w_old_st,
    increments = w_old_st.increments,
    slot_increments = w_old_st.slot_increments,
    leases = w_old_st.leases,
    sid_bytes_cache = w_old_st.sid_bytes_cache,
    error_metric_name = w_old.error_metric_name,
  }, {__index = rc_lib})
  local c_old = w_old:counter("unsynced_tx_c", "Unsynced tx", {"k"}, "2")
  c_old:inc(10, {"u"}) -- buffered in w_old before upgrade
  local w_new = require("prometheus").init("ttl_tx_metrics")
  local c_new = w_new:counter("unsynced_tx_c", "Unsynced tx", {"k"})
  c_new:inc(5, {"u"})
  w_new._counter:sync()
  w_old._counter:sync()
  luaunit.assertEquals(parse_samples(w_new)['unsynced_tx_c{k="u"}'], 15)

  -- Cached permanent writer recovers immediately when peer attaches lease & it expires
  local c_p2e_perm = w_new:counter("p2e_tx_c", "P2E", {"k"})
  local c_p2e_exp = w_old:counter("p2e_tx_c", "P2E", {"k"}, 1)
  c_p2e_perm:inc(10, {"s"})
  w_new._counter:sync()
  c_p2e_exp:inc(1, {"s"})
  w_old._counter:sync()
  t = 3017 -- within 2s check_at window of w_new if bump_del_ver were missing!
  c_p2e_perm:inc(9, {"s"})
  w_new._counter:sync()
  luaunit.assertEquals(parse_samples(w_new)['p2e_tx_c{k="s"}'], 9)

  -- 6. Invalid metric_name / label_names / exptime / sparse arrays / help escaping
  w_new:counter(nil)
  w_new:counter("bad_ln_c", "Bad", "not_table")
  w_new:counter("bad_exp_c", "Bad", nil, 0 / 0)
  w_new:counter("bad_sparse_ln", "Bad", {"ok", nil, "le"})
  w_new:histogram("bad_sparse_b", "Bad", nil, {1, nil, 10})
  w_new:counter("bad_help_type", true)
  local c_help = w_new:counter("esc_help_c", "line1\ninjected\\tail")
  c_help:inc(1)
  w_new._counter:sync()
  local hout = table.concat(w_new:metric_data())
  luaunit.assertStrContains(hout, "# HELP esc_help_c line1\\ninjected\\\\tail\n")
  luaunit.assertTrue(parse_samples(w_new)["nginx_metric_errors_total"] >= 6)

  -- 7. Invalid prefix / error_metric_name / on_full_callback fail fast on init,
  --    and inc() before init_worker() does not preallocate phantom 0 samples.
  luaunit.assertErrorMsgContains("Invalid error_metric_name", function()
    require("prometheus").init("ttl_tx_metrics", {error_metric_name = "__ngx_prom__schema_ver"})
  end)
  luaunit.assertErrorMsgContains("Invalid prefix", function()
    require("prometheus").init("ttl_tx_metrics", {prefix = "bad\nprefix_"})
  end)
  luaunit.assertErrorMsgContains("on_full_callback", function()
    require("prometheus").init("ttl_tx_metrics", {on_full_callback = "not_fn"})
  end)
  local orig_phase = ngx.get_phase
  ngx.get_phase = function() return "init" end
  local p_pre = require("prometheus").init("ttl_tx_metrics")
  ngx.get_phase = orig_phase
  local c_pre = p_pre:counter("pre_init_worker_c", "Pre init_worker")
  c_pre:inc(5)
  luaunit.assertNil(parse_samples(w_new)["pre_init_worker_c"])

  -- 8. Peer exptime reduction revives within check_at; permanent upgrade resists
  --    concurrent remove_expired_keys(); __overflow__ OOM does not fall through;
  --    KeyIndex:remove(nil) and 65535B escaped help truncation stay clean.
  local c_long = w_old:counter("shrink_exp_c", "Shrink", {"k"}, 60)
  local c_short = w_new:counter("shrink_exp_c", "Shrink", {"k"}, 1)
  c_long:inc(10, {"api"})
  w_old._counter:sync()
  c_short:inc(1, {"api"})
  w_new._counter:sync()
  t = 3020 -- L<sid> expired after 1s, while w_old check_at (2s) elapsed << 60s lease_until
  c_long:inc(7, {"api"})
  w_old._counter:sync()
  luaunit.assertEquals(parse_samples(w_new)['shrink_exp_c{k="api"}'], 7)

  -- Simulate concurrent upgrade to permanent during scan_and_reclaim_expired yield
  local c_race_exp = w_old:counter("race_up_c", "Race up", {"k"}, 2)
  for i = 1, 505 do
    c_race_exp:inc(1, {"s_" .. i})
  end
  w_old._counter:sync()
  local c_race_perm = w_new:counter("race_up_c", "Race up", {"k"})
  local orig_sleep = ngx.sleep
  ngx.sleep = function()
    c_race_perm:inc(99, {"s_505"})
    w_new._counter:sync()
    t = 3025
  end
  w_old.key_index:remove_expired_keys()
  ngx.sleep = orig_sleep
  luaunit.assertEquals(parse_samples(w_new)['race_up_c{k="s_505"}'], 100)

  -- Direct __overflow__ input under OOM must not fall through to expiring get_or_create
  local p_ov2 = require("prometheus").init("ttl_tx_metrics", {on_full = "overflow"})
  d.no_memory = true
  local c_ov2 = p_ov2:counter("ov_oom_direct_c", "OV direct", {"k"}, 2)
  c_ov2:inc(3, {"__overflow__"})
  c_ov2:inc(3, {"__overflow__\255"})
  d.no_memory = false
  p_ov2._counter:sync()
  luaunit.assertNil(parse_samples(p_ov2)['ov_oom_direct_c{k="__overflow__"}'])

  -- KeyIndex:remove(nil) logs error safely and 65535B help does not leave trailing '\'
  luaunit.assertNil(w_new.key_index:remove(nil))
  local long_help = string.rep("a", 65534) .. "\n"
  local c_lh = w_new:counter("long_help_c", long_help)
  c_lh:inc(1)
  w_new._counter:sync()
  local peer_lh = require("prometheus").init("ttl_tx_metrics")
  local lh_out = table.concat(peer_lh:metric_data())
  luaunit.assertStrContains(lh_out, "# TYPE long_help_c counter\nlong_help_c 1\n")

  ngx.now = orig_now
  ngx.shared.ttl_tx_metrics = nil
end

TestKeyIndex = {}
function TestKeyIndex:setUp()
  self.dict = setmetatable({}, SimpleDict)
  ngx.shared.metrics = self.dict
  self.key_index = require("prometheus_keys").new(self.dict, "_prefix_", 1)
end

function TestKeyIndex.tearDown()
  ngx.logs = nil
  ngx.sleep = Nginx.sleep
end

function TestKeyIndex.testInit()
  luaunit.assertEquals(ngx.logs, nil)
end

function TestKeyIndex.testRequiresAtomicSharedDict()
  local dict = setmetatable({compare_expire = false}, SimpleDict)
  local new = require("prometheus_keys").new
  local ok, err = pcall(new, dict)
  luaunit.assertFalse(ok)
  luaunit.assertStrContains(err, "compare_expire")
  luaunit.assertNil(dict.dict)

  dict.compare_expire = nil
  local core = require("resty.core.shdict")
  core.has_atomic_ownership = false
  ok, err = pcall(new, dict)
  core.has_atomic_ownership = true
  luaunit.assertFalse(ok)
  luaunit.assertStrContains(err, "compare_expire")
  luaunit.assertNil(dict.dict)
end

function TestKeyIndex:testAdd()
  self.key_index:add("single", "eviction_err")
  luaunit.assertEquals(ngx.logs, nil)
  luaunit.assertEquals(self.key_index:stats().active_series, 1)

  self.key_index:add({"multiple", "keys"}, "eviction_err")
  luaunit.assertEquals(ngx.logs, nil)
  luaunit.assertEquals(self.key_index:stats().active_series, 3)

  -- adding already existing key does not allocate a new series
  self.key_index:add("single", "eviction_err")
  luaunit.assertEquals(self.key_index:stats().active_series, 3)
  luaunit.assertEquals(self.key_index:stats().max_pos, 3)

  -- forcible eviction surfaces warning message
  local err = self.key_index:add("willnotfitv", "eviction_err")
  luaunit.assertStrContains(err, "eviction_err")
end

function TestKeyIndex:testReleaseOnlyRemovesItsOwnLock()
  local d, index = self.dict, self.key_index
  local owners = {}
  d.compare_expire = function(dict, key, owner, exptime)
    luaunit.assertEquals(key, index.lock_key)
    luaunit.assertEquals(type(owner), "string")
    luaunit.assertEquals(dict:get(key), owner)
    luaunit.assertNil(exptime)
    owners[#owners + 1] = owner
    if #owners == 2 then
      -- The previous lease has expired and another writer acquired the lock.
      dict:set(key, "next writer", 5)
    end
    return SimpleDict.compare_expire(dict, key, owner, exptime)
  end
  luaunit.assertNil(index:add("first", "eviction"))
  luaunit.assertNil(d:get(index.lock_key))
  luaunit.assertNil(index:add("second", "eviction"))
  luaunit.assertEquals(d:get(index.lock_key), "next writer")
  luaunit.assertEquals(#owners, 2)
  luaunit.assertNotEquals(owners[1], owners[2])
end

function TestKeyIndex:testRemove()
  self.key_index:add({"key1", "key2", "key3"}, "eviction_err")

  self.key_index:remove("key2")
  luaunit.assertEquals(ngx.logs, nil)
  local keys = self.key_index:list()
  luaunit.assertEquals(keys, {"key1", "key3"})
  luaunit.assertEquals(self.key_index:stats().free_positions, 1)

  self.key_index:remove("key4")
  luaunit.assertEquals(#ngx.logs, 1)
  luaunit.assertEquals(self.key_index:list(), {"key1", "key3"})
end

function TestKeyIndex:testList()
  self.key_index:add({"key1", "key2", "key3"}, "eviction_err")
  local keys = self.key_index:list()
  luaunit.assertEquals(ngx.logs, nil)
  luaunit.assertEquals(keys, {"key1", "key2", "key3"})
end

function TestKeyIndex:testSync()
  luaunit.assertEquals(self.key_index:sync(), 0)
  local peer = require("prometheus_keys").new(self.dict, "_prefix_", 1)
  peer:add({"key1", "key2", "key3"}, "eviction_err")
  luaunit.assertEquals(self.key_index:sync(), 3)
  luaunit.assertEquals(self.key_index:list(), {"key1", "key2", "key3"})
  peer:remove("key2")
  luaunit.assertEquals(self.key_index:list(), {"key1", "key3"})
end

function TestKeyIndex:testCleanupTimersAreStaggeredByWorker()
  local id, count = ngx.worker.id, ngx.worker.count
  local at, every = ngx.timer.at, ngx.timer.every
  local scheduled
  ngx.worker.count = function() return 4 end
  ngx.timer.at = function(delay, callback, context)
    scheduled = {kind = "at", delay = delay, callback = callback, context = context}
    return true
  end
  ngx.timer.every = function(delay, callback, context)
    scheduled = {kind = "every", delay = delay, callback = callback, context = context}
    return true
  end

  local cases = {{id = 0}, {id = 2}, {}}
  local results = {}
  for i, case in ipairs(cases) do
    ngx.worker.id = function() return case.id end
    local key_index = require("prometheus_keys").new(self.dict, "_timer_", 60)
    local calls = 0
    key_index.remove_expired_keys = function() calls = calls + 1 end
    local first = scheduled
    if first.kind == "at" then
      first.callback(true, first.context)
      local after_shutdown = calls
      first.callback(false, first.context)
      results[i] = {first.kind, first.delay, scheduled.kind, scheduled.delay,
                    after_shutdown, calls}
    else
      results[i] = {first.kind, first.delay}
    end
  end
  ngx.worker.id, ngx.worker.count = id, count
  ngx.timer.at, ngx.timer.every = at, every

  luaunit.assertEquals(results, {{"every", 60},
    {"at", 30, "every", 60, 0, 1}, {"every", 60}})
end

function TestKeyIndex:testCleanupTimerSkipsPrematureCallbacks()
  local every = ngx.timer.every
  local callback, context
  ngx.timer.every = function(_, fn, key_index)
    callback, context = fn, key_index
    return true
  end
  local key_index = require("prometheus_keys").new(self.dict, "_timer_", 60)
  ngx.timer.every = every

  local calls = 0
  key_index.remove_expired_keys = function() calls = calls + 1 end
  callback(true, context)
  luaunit.assertEquals(calls, 0)
  callback(false, context)
  luaunit.assertEquals(calls, 1)
end

function TestKeyIndex:testCleanupTimerFailureIsLogged()
  local id, count = ngx.worker.id, ngx.worker.count
  local at, every = ngx.timer.at, ngx.timer.every
  local function fail() return nil, "too many pending timers" end
  local first
  ngx.worker.count = function() return 2 end
  ngx.timer.every = fail

  require("prometheus_keys").new(self.dict, "_timer_", 60)
  luaunit.assertEquals(#ngx.logs, 1)

  ngx.worker.id = function() return 1 end
  ngx.timer.at = fail
  require("prometheus_keys").new(self.dict, "_timer_", 60)
  luaunit.assertEquals(#ngx.logs, 2)

  ngx.timer.at = function(_, callback, context)
    first = {callback = callback, context = context}
    return true
  end
  local key_index = require("prometheus_keys").new(self.dict, "_timer_", 60)
  key_index.remove_expired_keys = function() end
  first.callback(false, first.context)
  ngx.worker.id, ngx.worker.count = id, count
  ngx.timer.at, ngx.timer.every = at, every

  luaunit.assertEquals(#ngx.logs, 3)
  for _, log in ipairs(ngx.logs) do
    luaunit.assertStrContains(log, "failed to start the remove expired keys timer")
    luaunit.assertStrContains(log, "too many pending timers")
  end
end

function TestKeyIndex:testNonPositiveIntervalDisablesCleanup()
  local at, every = ngx.timer.at, ngx.timer.every
  local intervals = {}
  local function schedule(delay, _, context)
    if type(context) == "table" and context.remove_expired_keys_interval then
      intervals[#intervals + 1] = delay
    end
    return true
  end
  ngx.timer.at, ngx.timer.every = schedule, schedule
  local zero = require("prometheus_keys").new(self.dict, "_zero_", 0)
  require("prometheus_keys").new(self.dict, "_negative_", -1)
  require("prometheus_keys").new(self.dict, "_default_")
  local p = require("prometheus").init("metrics", {remove_expired_keys_interval = 0})
  local capped = require("prometheus").init("metrics",
                                            {remove_expired_keys_interval = 7200})
  ngx.timer.at, ngx.timer.every = at, every
  luaunit.assertEquals(intervals, {600, 3600})
  luaunit.assertEquals(p.remove_expired_keys_interval, 0)
  luaunit.assertEquals(capped.remove_expired_keys_interval, 3600)
  luaunit.assertFalse(zero.auto_flush_expired)
end

local function count_flushes(dict)
  local flushes = {n = 0}
  dict.flush_expired = function(d)
    flushes.n = flushes.n + 1
    return SimpleDict.flush_expired(d)
  end
  return flushes
end

function TestKeyIndex:testOneFlushPerInterval()
  luaunit.assertEquals(self.key_index:add("expiring", "eviction_err", 3600), nil)
  local worker2 = require("prometheus_keys").new(self.dict, "_prefix_", 1)
  local flushes = count_flushes(self.dict)

  self.key_index:remove_expired_keys()
  worker2:remove_expired_keys()
  self.key_index:remove_expired_keys()
  luaunit.assertEquals(flushes.n, 1)

  sleep(2)
  worker2:remove_expired_keys()
  self.key_index:remove_expired_keys()
  luaunit.assertEquals(flushes.n, 2)
  self.dict.flush_expired = nil
end

function TestKeyIndex:testFlushMarkerLastsTheInterval()
  local count = ngx.worker.count
  local ttls = {}
  for _, case in ipairs({{1, 60}, {4, 60}, {1, 0.0005}}) do
    local workers, interval = case[1], case[2]
    ngx.worker.count = function() return workers end
    local key_index = require("prometheus_keys").new(self.dict, "_ttl_", interval)
    luaunit.assertEquals(key_index:add("expiring", "eviction_err", 3600), nil)
    self.dict.safe_add = function(_, _, _, exptime)
      ttls[#ttls + 1] = exptime
      return true
    end
    key_index:remove_expired_keys()
    self.dict.safe_add = nil
  end
  ngx.worker.count = count
  luaunit.assertEquals(ttls, {60, 60, 0.001})
end

function TestKeyIndex:testFlushWhenTheMarkerDoesNotFit()
  luaunit.assertEquals(self.key_index:add("expiring", "eviction_err", 3600), nil)
  local flushes = count_flushes(self.dict)
  self.dict.safe_add = function() return nil, "no memory" end

  self.key_index:remove_expired_keys()
  self.key_index:remove_expired_keys()
  luaunit.assertEquals(flushes.n, 2)
  self.dict.safe_add = nil
  self.dict.flush_expired = nil
end

function TestKeyIndex:testExitingWorkerLeavesTheFlushToOthers()
  luaunit.assertEquals(self.key_index:add("expiring", "eviction_err", 3600), nil)
  local worker2 = require("prometheus_keys").new(self.dict, "_prefix_", 1)
  local flushes = count_flushes(self.dict)
  local exiting = ngx.worker.exiting
  ngx.worker.exiting = function() return true end
  self.key_index:remove_expired_keys()
  ngx.worker.exiting = exiting
  luaunit.assertEquals(flushes.n, 0)
  luaunit.assertNil(self.dict:get("_prefix_flush_expired"))

  worker2:remove_expired_keys()
  luaunit.assertEquals(flushes.n, 1)
  self.dict.flush_expired = nil
end

function TestKeyIndex:testFlushExpiredDisabledKeepsMetadataCleanup()
  local p = require("prometheus").init("metrics", {auto_flush_expired = false})
  luaunit.assertFalse(p.key_index.auto_flush_expired)

  local key_index = require("prometheus_keys").new(self.dict, "_noflush_", 1, false)
  local flushes = count_flushes(self.dict)
  luaunit.assertEquals(key_index:add("expiring", "eviction_err", 1), nil)
  sleep(2)
  key_index:remove_expired_keys()
  luaunit.assertEquals(flushes.n, 0)
  luaunit.assertNil(self.dict:get("_noflush_flush_expired"))
  luaunit.assertEquals(key_index:list(), {})
  luaunit.assertEquals(key_index:stats().active_series, 0)
  self.dict.flush_expired = nil
end

function TestKeyIndex:testFlushOnlyOnceEntriesCanExpire()
  local flushes = count_flushes(self.dict)
  luaunit.assertEquals(self.key_index:add("permanent", "eviction_err"), nil)
  self.key_index:remove_expired_keys()
  luaunit.assertEquals(flushes.n, 0)
  luaunit.assertNil(self.dict:get("_prefix_flush_expired"))

  local worker2 = require("prometheus_keys").new(self.dict, "_prefix_", 1)
  luaunit.assertEquals(worker2:add("expiring", "eviction_err", 1), nil)
  self.key_index:remove_expired_keys()
  luaunit.assertEquals(flushes.n, 1)
  self.dict.flush_expired = nil
end

function TestKeyIndex:testExpiredPositionsDoNotAccumulate()
  for i = 1, 3 do
    luaunit.assertEquals(self.key_index:add("churn_" .. i, "eviction_err", 1), nil)
    sleep(2)
    self.key_index:remove_expired_keys()
  end
  luaunit.assertEquals(self.key_index:stats().max_pos, 1)
  luaunit.assertEquals(self.key_index:stats().active_series, 0)
end

function TestKeyIndex:testRemoveExpiredKeysYieldsAndGuardsReentryAndErrors()
  local every = self.key_index.REMOVE_EXPIRED_KEYS_YIELD_EVERY
  local keys = {}
  for i = 1, every * 2 + 10 do
    keys[i] = "yield_" .. i
  end
  luaunit.assertEquals(self.key_index:add(keys, "eviction_err", 600), nil)

  local yields = 0
  local reentry_ran = false
  ngx.sleep = function()
    yields = yields + 1
    if not reentry_ran then
      reentry_ran = true
      local before = yields
      self.key_index:remove_expired_keys()
      luaunit.assertEquals(yields, before)
    end
  end
  self.key_index:remove_expired_keys()
  luaunit.assertEquals(yields, 2)

  -- Error during sleep releases self.removing guard so next call still runs
  ngx.sleep = function()
    error("API disabled in the current context")
  end
  self.key_index:remove_expired_keys()
  ngx.sleep = Nginx.sleep
  luaunit.assertEquals(#ngx.logs, 1)
  luaunit.assertStrContains(ngx.logs[1], "failed to remove expired keys")
  ngx.logs = nil

  -- Guard was released: subsequent call scans cleanly
  yields = 0
  ngx.sleep = function() yields = yields + 1 end
  self.key_index:remove_expired_keys()
  ngx.sleep = Nginx.sleep
  luaunit.assertEquals(yields, 2)
end

function TestKeyIndex:testRemoveExpiredKeysStopsWhenExiting()
  local every = self.key_index.REMOVE_EXPIRED_KEYS_YIELD_EVERY
  local keys = {}
  for i = 1, every * 2 + 10 do
    keys[i] = "exit_" .. i
  end
  luaunit.assertEquals(self.key_index:add(keys, "eviction_err", 600), nil)

  local yields = 0
  local orig_exiting = ngx.worker.exiting
  ngx.sleep = function() yields = yields + 1 end
  ngx.worker.exiting = function() return true end
  self.key_index:remove_expired_keys()
  ngx.worker.exiting = orig_exiting
  ngx.sleep = Nginx.sleep
  luaunit.assertEquals(yields, 1)
end

function TestPrometheus.testEmptyHistogramBucketsLoggingAndConcurrencyGuards()
  local d = setmetatable({}, SimpleDict)
  ngx.shared.empty_hist_dict = d
  local p = require("prometheus").init("empty_hist_dict")
  local peer = require("prometheus").init("empty_hist_dict")

  -- 1. Empty bucket array {} emits +Inf, _count, and _sum (locally and via peer meta)
  local h0 = p:histogram("inf_only_h", "Inf only", nil, {})
  local h0_lbl = p:histogram("inf_lbl_h", "Inf labeled", {"r"}, {})
  luaunit.assertNotNil(h0)
  luaunit.assertNotNil(h0_lbl)
  h0:observe(2.5)
  h0_lbl:observe(0.5, {"/a"})
  h0_lbl:observe(1.5, {"/a"})
  p._counter:sync()

  for _, inst in ipairs({p, peer}) do
    local s = parse_samples(inst)
    local bucket_lines = 0
    for name in pairs(s) do
      if name:match("^inf_only_h_bucket{") or name:match("^inf_lbl_h_bucket{") then
        bucket_lines = bucket_lines + 1
      end
    end
    luaunit.assertEquals(bucket_lines, 2)
    luaunit.assertEquals(s['inf_only_h_bucket{le="+Inf"}'], 1)
    luaunit.assertEquals(s["inf_only_h_count"], 1)
    luaunit.assertEquals(s["inf_only_h_sum"], 2.5)
    luaunit.assertEquals(s['inf_lbl_h_bucket{r="/a",le="+Inf"}'], 2)
    luaunit.assertEquals(s['inf_lbl_h_count{r="/a"}'], 2)
    luaunit.assertEquals(s['inf_lbl_h_sum{r="/a"}'], 2)
  end

  -- > 254 finite buckets and non-array tables are still rejected
  local b255 = {}
  for i = 1, 255 do
    b255[i] = i
  end
  luaunit.assertNil(p:histogram("too_many_b", "Too many", nil, b255))
  luaunit.assertNil(p:histogram("bad_map_b", "Bad map", nil, {foo = 1}))
  ngx.logs = nil

  -- 2. Forcible lock eviction alone increments error metric & fires on_full_callback;
  --    control counter eviction and OOM-skipped cleanup also log ERR
  local lock_ev_cbs = 0
  p.key_index.on_full_callback = function()
    lock_ev_cbs = lock_ev_cbs + 1
  end
  local err_before_ev = parse_samples(p)["nginx_metric_errors_total"] or 0
  local orig_add = d.add
  local orig_incr = d.incr
  local c_ev = p:counter("ev_log_c", "Evict log", {"k"}, 1)
  ngx.logs = nil
  d.add = function(sd, k, v, exp)
    local ok, err = orig_add(sd, k, v, exp)
    if k == "__ngx_prom__v2_idx_lock" and ok then
      return true, nil, true
    end
    return ok, err, false
  end
  c_ev:inc(1, {"lock_only_ev"})
  d.add = orig_add
  p.key_index.on_full_callback = nil
  p._counter:sync()
  luaunit.assertEquals(lock_ev_cbs, 1)
  luaunit.assertEquals(
    parse_samples(p)["nginx_metric_errors_total"], err_before_ev + 1)
  luaunit.assertStrContains(table.concat(ngx.logs or {}, "\n"),
    "acquiring index lock in shdict caused lru eviction")
  ngx.logs = nil

  d.incr = function(sd, k, v, init)
    local nv, err = orig_incr(sd, k, v, init)
    if k == "__ngx_prom__v2_active_series" then
      return nv, err, true
    end
    return nv, err, false
  end
  c_ev:inc(1, {"x"})
  d.incr = orig_incr
  local joined_logs = table.concat(ngx.logs or {}, "\n")
  luaunit.assertStrContains(joined_logs, "updating active_series counter in shdict caused lru eviction")
  ngx.logs = nil

  sleep(2)
  local skip_cbs = 0
  p.key_index.on_full_callback = function()
    skip_cbs = skip_cbs + 1
  end
  local err_before_skip = d:get("nginx_metric_errors_total") or 0
  d.add = function(sd, k, v, exp)
    if k == "__ngx_prom__v2_idx_lock" then
      return false, "no memory", false
    end
    return orig_add(sd, k, v, exp)
  end
  p.key_index:remove_expired_keys()
  d.add = orig_add
  p.key_index.on_full_callback = nil
  luaunit.assertStrContains(table.concat(ngx.logs or {}, "\n"),
    "skipping expired series cleanup batch")
  luaunit.assertEquals(skip_cbs, 1)
  luaunit.assertEquals(d:get("nginx_metric_errors_total"), err_before_skip + 1)
  ngx.logs = nil

  -- 3. Shape change keeps old M<metric> active if remove_metric fails under contention,
  --    defers log-phase observations without corrupting pre-cutoff slots, and wipes
  --    pre-cutoff series before flushing deferred observations in yieldable sync().
  local orig_shape_phase = ngx.get_phase
  local ds = setmetatable({}, SimpleDict)
  ngx.shared.shape_dict = ds
  local ps1 = require("prometheus").init("shape_dict")
  local hs1 = ps1:histogram("shape_h", "Shape", {"k"}, {1})
  hs1:observe(0.5, {"v"})
  ps1._counter:sync()

  local orig_ds_add = ds.add
  local lock_calls = 0
  ds.add = function(sd, k, v, exp)
    if k == "__ngx_prom__v2_idx_lock" then
      lock_calls = lock_calls + 1
      if lock_calls >= 2 then
        return false, "exists", false
      end
    end
    return orig_ds_add(sd, k, v, exp)
  end
  local ps2 = require("prometheus").init("shape_dict")
  local hs2 = ps2:histogram("shape_h", "Shape", {"k"}, {10})
  ds.add = orig_ds_add
  ngx.logs = nil
  -- Old descriptor {1} remains until cleanup succeeds on yieldable retry
  local meta_before = ps2.key_index:get_metric_meta("shape_h")
  luaunit.assertEquals(meta_before.le_suffixes[1], 'le="1"}')
  luaunit.assertFalse(hs2._meta_synced)

  -- In log_by_lua, hs2:observe defers without writing into old {1} slots or running remove_metric
  local old_shape_sid = ds:get(ps1.key_index.kp .. 'Dshape_h\0{k="v"}')
  luaunit.assertNotNil(old_shape_sid)
  local old_shape_sb = require("prometheus_resty_counter").encode_u48(old_shape_sid)
  ngx.get_phase = function() return "log" end
  hs2:observe(5, {"v"})
  ngx.get_phase = orig_shape_phase
  luaunit.assertEquals(ps2.key_index:get_metric_meta("shape_h").le_suffixes[1], 'le="1"}')
  luaunit.assertEquals(ds:get(ps1.key_index.kp .. "V" .. old_shape_sb .. string.char(0)), 0.5)
  luaunit.assertEquals(ds:get(ps1.key_index.kp .. "V" .. old_shape_sb .. string.char(1)), 1)
  luaunit.assertNil(ds:get(ps1.key_index.kp .. "V" .. old_shape_sb .. string.char(2)))
  luaunit.assertEquals(ps2._deferred_count, 1)

  -- Yieldable timer sync cleans pre-cutoff {1} series, publishes {10}, and flushes deferred 5
  ngx.get_phase = function() return "timer" end
  ps2._counter:sync()
  ngx.get_phase = orig_shape_phase
  luaunit.assertNil(ds:get(ps1.key_index.kp .. "S" .. old_shape_sb))
  local meta_after = ps2.key_index:get_metric_meta("shape_h")
  luaunit.assertEquals(meta_after.le_suffixes[1], 'le="10"}')
  luaunit.assertTrue(hs2._meta_synced)
  local post_sync_samples = parse_samples(ps2)
  luaunit.assertEquals(post_sync_samples['shape_h_bucket{k="v",le="10"}'], 1)
  luaunit.assertEquals(post_sync_samples['shape_h_count{k="v"}'], 1)
  luaunit.assertEquals(post_sync_samples['shape_h_sum{k="v"}'], 5)
  luaunit.assertEquals(post_sync_samples["nginx_metric_errors_total"], 0)

  -- 4. A v1 zone is rejected before touching unrelated keys or another owner's lock.
  local dv1 = setmetatable({}, SimpleDict)
  dv1:set("__ngx_prom__key_count", 1)
  dv1:set("__ngx_prom__v2_idx_lock", 777777, 5)
  dv1:set("unrelated", 42)
  ngx.shared.v1_race_dict = dv1
  luaunit.assertErrorMsgContains("v1 metrics", require("prometheus").init, "v1_race_dict")
  luaunit.assertEquals(dv1:get("__ngx_prom__v2_idx_lock"), 777777)
  luaunit.assertEquals(dv1:get("unrelated"), 42)

  -- 5. get_max_pos() is read-only and never clobbers a newer shared v2_max_pos
  d:delete("__ngx_prom__v2_max_pos")
  local mp_cached = p.key_index:get_max_pos()
  luaunit.assertTrue(mp_cached >= 1)
  luaunit.assertNil(d:get("__ngx_prom__v2_max_pos"))

  -- 6. OOM reclaim cursor fallback advances past >1024 permanent series without ERR spam
  local t_cur = 5000
  local dc = setmetatable({
    cap_bytes = 1048576,
    free_bytes = 1048576,
    now_fn = function() return t_cur end,
  }, SimpleDict)
  ngx.shared.oom_cur_dict = dc
  local orig_now = ngx.now
  ngx.now = function() return t_cur end
  local pc = require("prometheus").init("oom_cur_dict", {watermark_free_ratio = 0})
  local c_perm = pc:counter("perm_1k", "Perm", {"k"})
  local c_tail_exp = pc:counter("tail_exp", "Tail exp", {"k"}, 2)
  for i = 1, 1040 do
    c_perm:inc(1, {"p" .. i})
  end
  for i = 1, 10 do
    c_tail_exp:inc(1, {"e" .. i})
  end
  dc:delete("__ngx_prom__v2_reclaim_cur")
  t_cur = 5010 -- expire e1..e10 at pos 1041..1050
  ngx.logs = nil
  local orig_dc_safe_set = dc.safe_set
  local freed_any = false
  local orig_dc_del = dc.delete
  dc.delete = function(sd, k)
    if type(k) == "string" and k:sub(1, #pc.key_index.kp + 1) == pc.key_index.kp .. "S" then
      freed_any = true
    end
    return orig_dc_del(sd, k)
  end
  dc.safe_set = function(sd, k, v, exp)
    if not freed_any then
      return nil, "no memory", false
    end
    return orig_dc_safe_set(sd, k, v, exp)
  end
  -- First attempt scans pos 1..1024 (all permanent) and records local_reclaim_cursor=1024
  c_tail_exp:inc(1, {"fresh_after_1k"})
  luaunit.assertFalse(freed_any)
  t_cur = 5011 -- past 0.2s cooldown: second attempt scans 1025..1050 and reclaims e1..e10!
  c_tail_exp:inc(9, {"fresh_after_1k"})
  dc.safe_set = orig_dc_safe_set
  dc.delete = orig_dc_del
  pc._counter:sync()
  luaunit.assertTrue(freed_any)
  luaunit.assertEquals(parse_samples(pc)['tail_exp{k="fresh_after_1k"}'], 9)
  for _, line in ipairs(ngx.logs or {}) do
    luaunit.assertNotStrContains(line, "reclaim_cursor")
  end
  ngx.logs = nil

  -- 7. Expiring histogram reclaims and admits new series even when free_bytes == 0
  local dw = setmetatable({
    cap_bytes = 1048576,
    free_bytes = 1048576,
    now_fn = function() return t_cur end,
  }, SimpleDict)
  ngx.shared.wm_hist_dict = dw
  local pw = require("prometheus").init("wm_hist_dict", {watermark_free_ratio = 0.1})
  local hw = pw:histogram("wm_hist", "WM hist", {"k"}, {0.1, 1, 5}, 2)
  hw:observe(0.5, {"old1"})
  hw:observe(2.0, {"old2"})
  pw._counter:sync()
  t_cur = 5020 -- expire old1 and old2
  -- Simulate slab free_space() == 0 (all 4K pages partitioned into 128B slabs, slots reusable)
  dw.free_bytes = nil
  dw.free_space = function() return 0 end
  hw:observe(0.05, {"admitted_from_reclaim"})
  pw._counter:sync()
  luaunit.assertEquals(
    parse_samples(pw)['wm_hist_count{k="admitted_from_reclaim"}'], 1)

  -- 8. init_worker honors timeout_sec when ngx.update_time exists, while log stays <= 8 tries
  local di = setmetatable({}, SimpleDict)
  ngx.shared.init_wait_dict = di
  local orig_phase = ngx.get_phase
  ngx.update_time = function() end
  local init_lock_tries = 0
  local orig_di_add = di.add
  di.add = function(sd, k, v, exp)
    if k == "__ngx_prom__v2_idx_lock" then
      init_lock_tries = init_lock_tries + 1
      if init_lock_tries <= 20 then
        return false, "exists", false
      end
    end
    return orig_di_add(sd, k, v, exp)
  end
  ngx.logs = nil
  local pi = require("prometheus").init("init_wait_dict", {on_full = "overflow"})
  di.add = orig_di_add
  luaunit.assertTrue(init_lock_tries > 20)
  luaunit.assertEquals(#(ngx.logs or {}), 0)
  luaunit.assertEquals(di:get("nginx_metric_errors_total"), 0)

  -- Default acquire_lock(self) without timeout_sec in init_worker (e.g. ensure_overflow_entry)
  -- also waits > 8 contended tries when ngx.update_time is available
  local ov_lock_tries = 0
  -- Pre-publish the descriptor so only overflow series admission needs the lock.
  assert(pi.key_index:put_metric_meta("init_ov_c", 1, "Init ov", nil, false))
  di.add = function(sd, k, v, exp)
    if k == "__ngx_prom__v2_idx_lock" then
      ov_lock_tries = ov_lock_tries + 1
      if ov_lock_tries <= 12 then
        return false, "exists", false
      end
    end
    return orig_di_add(sd, k, v, exp)
  end
  local ci_ov = pi:counter("init_ov_c", "Init ov", {"k"})
  di.add = orig_di_add
  luaunit.assertTrue(ov_lock_tries > 12)
  luaunit.assertNotNil(ci_ov._overflow_entry)
  luaunit.assertEquals(#(ngx.logs or {}), 0)

  -- In log phase, lock acquisition strictly stops at 8 attempts even with ngx.update_time set
  local ci = pi:counter("log_lock_c", "Log lock", {"k"})
  ngx.get_phase = function() return "log" end
  local log_tries = 0
  di.add = function(sd, k, v, exp)
    if k == "__ngx_prom__v2_idx_lock" then
      log_tries = log_tries + 1
      return false, "exists", false
    end
    return orig_di_add(sd, k, v, exp)
  end
  ci:inc(1, {"v"})
  di.add = orig_di_add
  ngx.get_phase = orig_phase
  ngx.update_time = nil
  luaunit.assertEquals(log_tries, 8)
  ngx.logs = nil

  -- 9. P<pos> OOM never publishes uncommitted dkey; revival logs next_sid forcible eviction;
  --    and pre-added max_slot=0 series widens max_slot when observed as a histogram.
  local dp = setmetatable({
    now_fn = function() return t_cur end,
  }, SimpleDict)
  ngx.shared.pub_order_dict = dp
  local pp = require("prometheus").init("pub_order_dict")
  local cp = pp:counter("pub_c", "Pub order", {"k"}, 2)
  local saw_uncommitted_dkey = false
  local orig_dp_safe_set = dp.safe_set
  dp.safe_set = function(sd, k, v, exp)
    if type(k) == "string" and k:sub(1, #pp.key_index.kp + 1) == pp.key_index.kp .. "P" then
      if sd:get(pp.key_index.kp .. 'Dpub_c\0{k="a"}') ~= nil then
        saw_uncommitted_dkey = true
      end
      return nil, "no memory", false
    end
    return orig_dp_safe_set(sd, k, v, exp)
  end
  cp:inc(1, {"a"})
  dp.safe_set = orig_dp_safe_set
  luaunit.assertFalse(saw_uncommitted_dkey)
  luaunit.assertNil(dp:get(pp.key_index.kp .. 'Dpub_c\0{k="a"}'))
  ngx.logs = nil

  cp:inc(1, {"rev_ev"})
  pp._counter:sync()
  local rev_err_before = parse_samples(pp)["nginx_metric_errors_total"] or 0
  t_cur = 5030 -- expire rev_ev
  local rev_cbs = 0
  pp.key_index.on_full_callback = function()
    rev_cbs = rev_cbs + 1
  end
  dp.forcible_keys = {["__ngx_prom__v2_next_sid"] = true}
  cp:inc(2, {"rev_ev"})
  dp.forcible_keys = nil
  pp.key_index.on_full_callback = nil
  pp._counter:sync()
  luaunit.assertEquals(rev_cbs, 1)
  luaunit.assertEquals(
    parse_samples(pp)["nginx_metric_errors_total"], rev_err_before + 1)
  luaunit.assertEquals(parse_samples(pp)['pub_c{k="rev_ev"}'], 2)
  luaunit.assertStrContains(table.concat(ngx.logs or {}, "\n"),
    "updating next_sid in shdict caused lru eviction")
  ngx.logs = nil

  -- Missing/stale F<top> entry while below watermark must NOT fall through to max_pos growth
  local dw2 = setmetatable({cap_bytes = 1048576, free_bytes = 1048576}, SimpleDict)
  ngx.shared.stale_ft_dict = dw2
  local pw2 = require("prometheus").init("stale_ft_dict", {watermark_free_ratio = 0.1})
  local cw2 = pw2:counter("stale_ft_c", "Stale ft", {"k"})
  cw2:inc(1, {"first"})
  pw2._counter:sync()
  local mp_before = pw2:stats().max_pos
  dw2:set("__ngx_prom__v2_free_top", 1) -- F<1> is missing (evicted)
  dw2.free_bytes = 100 -- below 10% watermark
  cw2:inc(1, {"second_blocked"})
  pw2._counter:sync()
  luaunit.assertEquals(pw2:stats().max_pos, mp_before)
  luaunit.assertNil(parse_samples(pw2)['stale_ft_c{k="second_blocked"}'])
  ngx.logs = nil

  luaunit.assertNil(pp.key_index:add('widen_h{k="a"}', "eviction"))
  luaunit.assertStrContains(pp.key_index:add(123), "Invalid key type")
  luaunit.assertStrContains(pp.key_index:add({true}), "Invalid key type")
  luaunit.assertTrue((dp:get("__ngx_prom__v2_del_ver") or 0) >= 5000000)
  local widen_sid = dp:get(pp.key_index.kp .. 'Dwiden_h\0{k="a"}')
  luaunit.assertNotNil(widen_sid)
  local widen_sb = require("prometheus_resty_counter").encode_u48(widen_sid)
  local hw2 = pp:histogram("widen_h", "Widen", {"k"}, {1, 10})
  hw2:observe(5, {"a"})
  pp._counter:sync()
  luaunit.assertEquals(dp:get(pp.key_index.kp .. "V" .. widen_sb .. string.char(2)), 1)
  hw2:reset()
  for slot = 0, 3 do
    luaunit.assertNil(dp:get(pp.key_index.kp .. "V" .. widen_sb .. string.char(slot)))
  end

  -- Histogram deferral + cached expiring series (near-expiry & post-expiry) lock timeout in log phase
  local orig_end_phase = ngx.get_phase
  local t_def = 8000
  ngx.now = function() return t_def end
  local d_def = setmetatable({now_fn = function() return t_def end}, SimpleDict)
  ngx.shared.def_exp_dict = d_def
  local def_full_cbs = 0
  local p_def = require("prometheus").init("def_exp_dict", {
    on_full_callback = function() def_full_cbs = def_full_cbs + 1 end,
  })
  local c_def_exp = p_def:counter("def_exp_c", "Deferred expiring counter", {"k"}, 2)
  local h_def_exp = p_def:histogram("def_exp_h", "Deferred expiring hist", {"k"}, {1, 10}, 2)
  local g_def = p_def:gauge("def_lazy_g", "Lazy gauge OOM callback", {"k"})

  -- Cold histogram deferral under log-phase lock contention
  d_def:set("__ngx_prom__v2_idx_lock", 888888, 5)
  ngx.get_phase = function() return "log" end
  h_def_exp:observe(0.5, {"cold_h"})
  h_def_exp:observe(5.0, {"cold_h"})
  ngx.get_phase = orig_end_phase
  d_def:delete("__ngx_prom__v2_idx_lock")
  p_def._counter:sync()
  local def_s1 = parse_samples(p_def)
  luaunit.assertEquals(def_s1['def_exp_h_bucket{k="cold_h",le="1"}'], 1)
  luaunit.assertEquals(def_s1['def_exp_h_bucket{k="cold_h",le="10"}'], 2)
  luaunit.assertEquals(def_s1['def_exp_h_bucket{k="cold_h",le="+Inf"}'], 2)
  luaunit.assertEquals(def_s1['def_exp_h_count{k="cold_h"}'], 2)
  luaunit.assertEquals(def_s1['def_exp_h_sum{k="cold_h"}'], 5.5)
  luaunit.assertEquals(def_s1["nginx_metric_errors_total"], 0)

  -- Seed cached expiring series, buffer +5 unsynced, then hit near-expiry (ttl=0.02 <= 0.05)
  -- lock contention in log phase: buffered +5 MUST survive and +3 MUST be deferred!
  c_def_exp:inc(10, {"near"})
  c_def_exp:inc(4, {"expired_cached"})
  p_def._counter:sync()
  t_def = 8000.5
  c_def_exp:inc(5, {"near"})
  t_def = 8001.98
  d_def:set("__ngx_prom__v2_idx_lock", 888888, 5)
  ngx.get_phase = function() return "log" end
  c_def_exp:inc(3, {"near"})
  ngx.get_phase = orig_end_phase
  d_def:delete("__ngx_prom__v2_idx_lock")
  t_def = 8001.99
  p_def._counter:sync()
  local def_s2 = parse_samples(p_def)
  luaunit.assertEquals(def_s2['def_exp_c{k="near"}'], 18)
  luaunit.assertEquals(def_s2["nginx_metric_errors_total"], 0)

  -- Advance past expiry while "expired_cached" is still cached in worker lookup, hit log lock timeout
  t_def = 8005.0
  d_def:set("__ngx_prom__v2_idx_lock", 888888, 5)
  ngx.get_phase = function() return "log" end
  c_def_exp:inc(7, {"expired_cached"})
  ngx.get_phase = orig_end_phase
  d_def:delete("__ngx_prom__v2_idx_lock")
  p_def._counter:sync()
  local def_s3 = parse_samples(p_def)
  luaunit.assertEquals(def_s3['def_exp_c{k="expired_cached"}'], 7)
  luaunit.assertEquals(def_s3["nginx_metric_errors_total"], 0)

  -- Seed both series before faulting only the value writes.
  do
    g_def:set(4, {"slot"})
    c_def_exp:inc(2, {"slot"})
    p_def._counter:sync()
    local function value_key(name)
      local kp = p_def.key_index.kp
      local sid = assert(d_def:get(kp .. "D" .. name .. '\0{k="slot"}'))
      return kp .. "V" .. require("prometheus_resty_counter").encode_u48(sid) .. "\0"
    end
    local gv, cv = value_key(g_def.name), value_key(c_def_exp.name)
    local before = def_full_cbs
    function d_def:safe_set(k, ...)
      if k == gv then return nil, "no memory" end
      return SimpleDict.safe_set(self, k, ...)
    end
    function d_def:replace(k, ...)
      if k == gv then return false, "no memory", false end
      return SimpleDict.replace(self, k, ...)
    end
    g_def:set(8, {"slot"})
    d_def.replace = nil
    d_def.safe_set = nil
    luaunit.assertEquals(def_full_cbs, before + 1)
    luaunit.assertEquals(d_def:get(gv), 4)

    function d_def:incr(k, ...)
      if k == cv then return nil, "no memory" end
      return SimpleDict.incr(self, k, ...)
    end
    c_def_exp:inc(5, {"slot"})
    luaunit.assertEquals(def_full_cbs, before + 1)
    luaunit.assertFalse(p_def._counter:sync())
    d_def.incr = nil
    luaunit.assertEquals(def_full_cbs, before + 2)
    luaunit.assertEquals(d_def:get(cv), 2)
  end
  ngx.logs = nil

  -- Non-yieldable sync() leaves _deferred intact for yieldable timer sync(),
  -- and timer sync() heals _has_unsynced_meta for reload-shape-changed gauges
  local d_ny = setmetatable({now_fn = function() return t_def end}, SimpleDict)
  ngx.shared.ny_sync_dict = d_ny
  local p_ny1 = require("prometheus").init("ny_sync_dict")
  local h_ny1 = p_ny1:histogram("ny_morph", "Morph", {"k"}, {1})
  h_ny1:observe(0.5, {"old"})
  p_ny1._counter:sync()

  d_ny:set("__ngx_prom__v2_idx_lock", 777777, 5)
  local p_ny2 = require("prometheus").init("ny_sync_dict")
  local g_ny2 = p_ny2:gauge("ny_morph", "Morph gauge", {"k"})
  local c_ny2 = p_ny2:counter("ny_def_c", "Non-yield sync counter", {"k"})
  luaunit.assertFalse(g_ny2._meta_synced)
  ngx.get_phase = function() return "log" end
  c_ny2:inc(9, {"keep_deferred"})
  p_ny2._counter:sync() -- non-yieldable sync() must NOT drop _deferred!
  ngx.get_phase = orig_end_phase
  luaunit.assertEquals(p_ny2._deferred_count, 1)
  d_ny:delete("__ngx_prom__v2_idx_lock")
  ngx.get_phase = function() return "timer" end
  p_ny2._counter:sync() -- heals g_ny2._meta_synced AND flushes c_ny2!
  ngx.get_phase = function() return "log" end
  g_ny2:set(42, {"healed"})
  ngx.get_phase = orig_end_phase
  local ny_s = parse_samples(p_ny2)
  luaunit.assertTrue(g_ny2._meta_synced)
  luaunit.assertEquals(ny_s['ny_def_c{k="keep_deferred"}'], 9)
  luaunit.assertEquals(ny_s['ny_morph{k="healed"}'], 42)
  luaunit.assertEquals(ny_s["nginx_metric_errors_total"], 0)

  -- Lock OOM ("no memory") under on_full="overflow" fires on_full_callback and routes to __overflow__
  local d_ov_oom = setmetatable({now_fn = function() return t_def end}, SimpleDict)
  ngx.shared.ov_lock_oom_dict = d_ov_oom
  local ov_oom_cbs = 0
  local p_ov_oom = require("prometheus").init("ov_lock_oom_dict", {
    on_full = "overflow",
    on_full_callback = function() ov_oom_cbs = ov_oom_cbs + 1 end,
  })
  local c_ov_oom = p_ov_oom:counter("ov_lock_oom_c", "Overflow on lock OOM", {"k"})
  local orig_ov_add = d_ov_oom.add
  d_ov_oom.add = function(sd, k, v, exp)
    if k == "__ngx_prom__v2_idx_lock" then
      return false, "no memory", false
    end
    return orig_ov_add(sd, k, v, exp)
  end
  c_ov_oom:inc(6, {"blocked_by_lock_oom"})
  d_ov_oom.add = orig_ov_add
  p_ov_oom._counter:sync()
  local ov_s = parse_samples(p_ov_oom)
  luaunit.assertEquals(ov_oom_cbs, 1)
  luaunit.assertEquals(ov_s['ov_lock_oom_c{k="__overflow__"}'], 6)
  ngx.logs = nil

  -- 1. Concurrent coroutine sync() / metric_data() waits for in-flight _flushing_deferred
  --    while the queue stays live, and mid-flight del()/reset() never resurrects!
  local orig_co_sleep = ngx.sleep
  local d_co = setmetatable({now_fn = function() return t_def end}, SimpleDict)
  ngx.shared.co_sync_dict = d_co
  local p_co = require("prometheus").init("co_sync_dict", {sync_interval = 0.001})
  local c_co = p_co:counter("co_sync_c", "Coroutine sync serialization", {"k"})
  d_co:set("__ngx_prom__v2_idx_lock", 555555, 5)
  ngx.get_phase = function() return "log" end
  c_co:inc(11, {"co_item"})
  ngx.get_phase = function() return "timer" end
  ngx.sleep = function() coroutine.yield() end
  local co_a = coroutine.create(function() p_co._counter:sync() end)
  local co_b = coroutine.create(function() return parse_samples(p_co) end)
  luaunit.assertTrue(coroutine.resume(co_a))
  luaunit.assertEquals(coroutine.status(co_a), "suspended")
  luaunit.assertEquals(p_co._deferred_count, 1)
  luaunit.assertTrue(p_co._flushing_deferred)
  -- Coroutine B enters parse_samples -> sync() while the first sync waits on the lock, and MUST wait!
  luaunit.assertTrue(coroutine.resume(co_b))
  luaunit.assertEquals(coroutine.status(co_b), "suspended")
  d_co:delete("__ngx_prom__v2_idx_lock")
  luaunit.assertTrue(coroutine.resume(co_a))
  luaunit.assertEquals(coroutine.status(co_a), "dead")
  local ok_cob, co_samples = coroutine.resume(co_b)
  luaunit.assertTrue(ok_cob)
  luaunit.assertEquals(coroutine.status(co_b), "dead")
  luaunit.assertEquals(co_samples['co_sync_c{k="co_item"}'], 11)

  -- Mid-flight del() while co_del is yielded inside flush_deferred_inner must NOT resurrect series
  d_co:set("__ngx_prom__v2_idx_lock", 555555, 5)
  ngx.get_phase = function() return "log" end
  c_co:inc(19, {"vanish"})
  ngx.get_phase = function() return "timer" end
  local co_del = coroutine.create(function() p_co._counter:sync() end)
  luaunit.assertTrue(coroutine.resume(co_del))
  luaunit.assertEquals(coroutine.status(co_del), "suspended")
  ngx.get_phase = orig_end_phase -- non-yielding phase so del() finishes while co_del is suspended
  ngx.sleep = orig_co_sleep
  d_co:delete("__ngx_prom__v2_idx_lock")
  c_co:del({"vanish"})
  ngx.get_phase = function() return "timer" end
  luaunit.assertTrue(coroutine.resume(co_del))
  luaunit.assertEquals(coroutine.status(co_del), "dead")
  ngx.get_phase = orig_end_phase
  luaunit.assertNil(parse_samples(p_co)['co_sync_c{k="vanish"}'])

  -- Mid-flight reset() while co_rst is yielded inside flush_deferred_inner must NOT resurrect series
  d_co:set("__ngx_prom__v2_idx_lock", 555555, 5)
  ngx.get_phase = function() return "log" end
  c_co:inc(23, {"vanish_rst"})
  ngx.get_phase = function() return "timer" end
  ngx.sleep = function() coroutine.yield() end
  local co_rst = coroutine.create(function() p_co._counter:sync() end)
  luaunit.assertTrue(coroutine.resume(co_rst))
  luaunit.assertEquals(coroutine.status(co_rst), "suspended")
  ngx.get_phase = orig_end_phase
  ngx.sleep = orig_co_sleep
  d_co:delete("__ngx_prom__v2_idx_lock")
  c_co:reset()
  ngx.get_phase = function() return "timer" end
  luaunit.assertTrue(coroutine.resume(co_rst))
  luaunit.assertEquals(coroutine.status(co_rst), "dead")
  ngx.get_phase = orig_end_phase
  luaunit.assertNil(parse_samples(p_co)['co_sync_c{k="vanish_rst"}'])

  -- 2. Direct "__overflow__" observation while _meta_synced == false and exptime > 0 stays permanent
  local d_ov_meta = setmetatable({now_fn = function() return t_def end}, SimpleDict)
  ngx.shared.ov_meta_dict = d_ov_meta
  d_ov_meta:set("__ngx_prom__v2_idx_lock", 444444, 5)
  local p_ov_meta = require("prometheus").init("ov_meta_dict", {on_full = "overflow"})
  local c_ov_meta = p_ov_meta:counter("ov_meta_c", "Overflow unsynced meta", {"k"}, 2)
  luaunit.assertFalse(c_ov_meta._meta_synced)
  luaunit.assertNil(c_ov_meta._overflow_ckey)
  d_ov_meta:delete("__ngx_prom__v2_idx_lock")
  ngx.get_phase = function() return "content" end
  c_ov_meta:inc(5, {"__overflow__"})
  ngx.get_phase = orig_end_phase
  p_ov_meta._counter:sync()
  t_def = t_def + 10
  p_ov_meta.key_index:remove_expired_keys()
  luaunit.assertEquals(parse_samples(p_ov_meta)['ov_meta_c{k="__overflow__"}'], 5)

  -- 3. 65519..65532-byte metric_name (where mcnt_key > 65535B) is rejected cleanly without throwing
  local huge_mname = string.rep("m", 65520)
  luaunit.assertNil(p_co:counter(huge_mname, "Too long for mcnt_key"))
  luaunit.assertStrContains(table.concat(ngx.logs or {}, "\n"), "exceeds maximum length")
  luaunit.assertStrContains(
    p_co.key_index:add(huge_mname, "eviction"),
    "exceeds maximum 65535-byte shared_dict key length")
  ngx.logs = nil

  ngx.now = orig_now
end

function TestPrometheus:testCachedGaugeValueSlotRecreation()
  local g = self.p:gauge("cached_gauge", "g", {"route"})
  local d = self.dict
  g:set(1, {"a"})
  local key = g.lookup.a.vkey0
  d:delete(key)
  g:set(7, {"a"})
  luaunit.assertEquals(d:get(key), 7)
  d:delete(key)
  g:inc(-3, {"a"})
  luaunit.assertEquals(d:get(key), -3)
  g:inc(9, {"a"})
  luaunit.assertEquals(d:get(key), 6)
  g:set(11, {"a"})
  luaunit.assertEquals(d:get(key), 11)
end

function TestPrometheus:testCachedGaugeConditionalWriteRacesDelete()
  local peer = require("prometheus").init("metrics")
  local g = self.p:gauge("race_gauge", "g", {"route"})
  local remote = peer:gauge("race_gauge", "g", {"route"})
  local d = self.dict
  for _, method in ipairs({"replace", "incr"}) do
    g:set(1, {"a"})
    local key = g.lookup.a.vkey0
    g.lookup.a.check_at = 0
    local call = d[method]
    local fired = false
    d[method] = function(dict, k, ...)
      if k == key and not fired then
        fired = true
        remote:del({"a"})
        remote:set(42, {"a"})
      end
      return call(dict, k, ...)
    end
    if method == "replace" then
      g:set(7, {"a"})
    else
      g:inc(7, {"a"})
    end
    d[method] = nil
    luaunit.assertTrue(fired)
    luaunit.assertNil(d:get(key))
    luaunit.assertEquals(parse_samples(peer)['race_gauge{route="a"}'], 42)
    g:inc(1, {"a"})
    luaunit.assertEquals(parse_samples(peer)['race_gauge{route="a"}'], 43)
  end
end

-- Distinct dictionary names give each simulated worker its own counter buffers
-- and sync hook, while the shared dictionary itself stays identical.
local function new_peer(p, name, options)
  ngx.shared[name] = p.dict
  local peer = require("prometheus").init(name, options)
  luaunit.assertTrue(peer._counter.state ~= p._counter.state)
  return peer
end

local function blocked_log(p, fn)
  local phase, lock = ngx.get_phase, p.key_index.lock_key
  assert(p.dict:add(lock, "busy"))
  ngx.get_phase = function() return "log" end
  local ok, err = pcall(fn)
  ngx.get_phase = phase
  p.dict:delete(lock)
  assert(ok, err)
end

function TestPrometheus:testRemoteDeleteFiltersPendingByLabelAndFamily()
  local a = self.p
  local b = new_peer(a, "peer_delete")
  local ca, cb = a:counter("remote", nil, {"k"}), b:counter("remote", nil, {"k"})
  local x, y = {"x"}, {"y"}
  blocked_log(a, function()
    ca:inc(7, x)
    ca:inc(8, y)
  end)
  cb:inc(11, x)
  cb:del(x)
  cb:inc(3, x)
  b._counter:sync()
  local samples = parse_samples(a)
  luaunit.assertEquals(samples['remote{k="x"}'], 3)
  luaunit.assertEquals(samples['remote{k="y"}'], 8)

  blocked_log(a, function() ca:inc(7, {"reset"}) end)
  cb:reset()
  cb:inc(3, {"reset"})
  b._counter:sync()
  samples = parse_samples(a)
  luaunit.assertEquals(samples['remote{k="reset"}'], 3)
  luaunit.assertNil(samples['remote{k="y"}'])
end

function TestPrometheus:testRemoteDeleteAbsentAndRequeueBeforeReplay()
  local a, x = self.p, {"x"}
  local b = new_peer(a, "peer_absent")
  local ca, cb = a:counter("absent", nil, {"k"}), b:counter("absent", nil, {"k"})
  blocked_log(a, function() ca:inc(7, x) end)
  cb:del(x)
  blocked_log(a, function() ca:inc(3, x) end)
  luaunit.assertEquals(parse_samples(a)['absent{k="x"}'], 3)
  cb:del(x)
  blocked_log(a, function() ca:inc(11, x) end)
  cb:reset()
  luaunit.assertNil(parse_samples(a)['absent{k="x"}'])
  luaunit.assertEquals(a:stats().pending.bytes, 0)
end

function TestPrometheus:testRemoteDeleteWhileWaitingDoesNotRemoveReplacement()
  local a, d, x = self.p, self.dict, {"x"}
  local b = new_peer(a, "peer_wait")
  local ca, cb = a:counter("waiting", nil, {"k"}), b:counter("waiting", nil, {"k"})
  blocked_log(a, function() ca:inc(7, x) end)
  local phase, old_sleep = ngx.get_phase, ngx.sleep
  d:set(a.key_index.lock_key, "busy")
  ngx.get_phase = function() return "timer" end
  ngx.sleep = function()
    ngx.sleep = old_sleep
    d:delete(a.key_index.lock_key)
    cb:del(x)
    cb:inc(3, x)
    b._counter:sync()
  end
  a._counter:sync()
  ngx.get_phase, ngx.sleep = phase, old_sleep
  luaunit.assertEquals(parse_samples(a)['waiting{k="x"}'], 3)
end

function TestPrometheus:testMissingDeletionHistoryRejectsOldDeltas()
  local p, c = self.p, self.counter3
  blocked_log(p, function() c:inc(7, {"x"}) end)
  self.dict:delete(p.key_index.kp .. "J")
  blocked_log(p, function() c:inc(3, {"x"}) end)
  luaunit.assertEquals(parse_samples(p)['metric3{f3="x"}'], 3)
  local pending = p:stats().pending
  luaunit.assertEquals(pending.history_lost, 1)
  luaunit.assertEquals(pending.dropped, 1)
end

function TestPrometheus:testDeferredLayoutABA()
  local a = self.p
  local b = new_peer(a, "peer_layout")
  local c = new_peer(a, "peer_back")
  local h = a:histogram("layout_aba", nil, nil, {1})
  blocked_log(a, function() h:observe(7) end)
  b:histogram("layout_aba", nil, nil, {10})
  c:histogram("layout_aba", nil, nil, {1}):observe(3)
  c._counter:sync()
  luaunit.assertEquals(parse_samples(a).layout_aba_sum, 3)
end

function TestPrometheus:testPendingBatchBoundedAndIndependentFromCache()
  local p = new_peer(self.p, "peer_batch", {lookup_max_size = 0, deferred_max_entries = 65})
  local h, d = p:histogram("duration", nil, {"route"}, {1, 5}), self.dict
  local attempts = 0
  d.add = function(dict, key, ...)
    if key == p.key_index.lock_key then attempts = attempts + 1 end
    return SimpleDict.add(dict, key, ...)
  end
  blocked_log(p, function()
    h:observe(1, {"1"})
    local first = attempts
    for _ = 1, 999 do h:observe(4, {"1"}) end
    luaunit.assertEquals(attempts, first)
    for i = 2, 66 do h:observe(7, {tostring(i)}) end
  end)
  local stats = p:stats()
  luaunit.assertEquals(stats.pending.entries, 65)
  luaunit.assertEquals(stats.pending.dropped, 1)
  luaunit.assertTrue(stats.pending.bytes > 0)
  attempts = 0
  p._counter:sync()
  luaunit.assertEquals(attempts, 3)
  d.add = nil
  local rows = parse_samples(p)
  luaunit.assertEquals(rows['duration_bucket{route="1",le="1"}'], 1)
  luaunit.assertEquals(rows['duration_bucket{route="1",le="5"}'], 1000)
  luaunit.assertEquals(rows['duration_count{route="1"}'], 1000)
  luaunit.assertEquals(rows['duration_sum{route="1"}'], 3997)
  luaunit.assertEquals(rows['duration_sum{route="65"}'], 7)
  luaunit.assertNil(rows['duration_sum{route="66"}'])
  luaunit.assertEquals(p:stats().pending.bytes, 0)
end

function TestPrometheus:testPendingByteBudgetAndCacheOptions()
  local p = new_peer(self.p, "peer_cache", {
    lookup_max_size = 1, lookup_max_size_per_metric = {uncached = 0}, deferred_max_bytes = 500,
  })
  local c = p:counter("uncached", nil, {"k"})
  blocked_log(p, function()
    c:inc(1, {"a"})
    c:inc(2, {string.rep("x", 256)})
  end)
  luaunit.assertEquals(p:stats().pending.entries, 1)
  luaunit.assertEquals(p:stats().pending.dropped, 1)
  p._counter:sync()
  c:inc(3, {"a"})
  c:inc(4, {"a"})
  luaunit.assertEquals(c.lookup_size, 0)
  luaunit.assertEquals(parse_samples(p)['uncached{k="a"}'], 8)
  local cached = p:counter("cached", nil, {"k"})
  cached:inc(1, {"a"})
  cached:inc(2, {"a"})
  cached:inc(1, {"b"})
  local stats = p:stats().lookup.cached
  luaunit.assertEquals({stats.hits, stats.misses, stats.rotations}, {1, 2, 1})
  for _, opt in ipairs({{deferred_max_entries = -1}, {deferred_max_bytes = 0.1},
                       {lookup_max_size_per_metric = {a = -1}}}) do
    luaunit.assertError(require("prometheus").init, "metrics", opt)
  end
end

function TestPrometheus:testVerifiedDescriptorRepair()
  local p, d = self.p, self.dict
  local m, g = p.key_index.kp .. "Mmetric1", p.key_index.kp .. "Gmetric1"
  self.counter1:inc(5)
  p._counter:sync()
  local descriptor = d:get(m)
  d:delete(m)
  local phase = ngx.get_phase
  ngx.get_phase = function() return "timer" end
  p._counter:sync()
  ngx.get_phase = phase
  luaunit.assertEquals(d:get(m), descriptor)
  luaunit.assertEquals(parse_samples(p).metric1, 5)
  d:delete(m)
  d:delete(g)
  p.key_index:repair_descriptor(self.counter1)
  luaunit.assertNil(d:get(m))
end

function TestPrometheus:testRebuiltDictionaryIsolatesOutstandingSID()
  local d, a = self.dict, self.p
  self.counter1:inc(7)
  local old_sid = a:stats().next_sid
  d:flush_all()
  d:flush_expired(0)
  local b = require("prometheus").init("metrics")
  local g = b:gauge("reused_sid")
  luaunit.assertTrue(g:set(42))
  luaunit.assertEquals(b:stats().next_sid, old_sid)
  luaunit.assertTrue(a.key_index.kp ~= b.key_index.kp)
  a._counter:sync()
  luaunit.assertEquals(parse_samples(b).reused_sid, 42)
end

function TestPrometheus:testCheckedGaugePair()
  local g = self.gauge1
  local ok, err
  blocked_log(self.p, function() ok, err = g:inc(1) end)
  luaunit.assertNil(ok)
  luaunit.assertStrContains(err, "lock timeout")
  if ok then g:inc(-1) end
  luaunit.assertNil(parse_samples(self.p).gauge1)
  luaunit.assertTrue(g:inc(-1))
  luaunit.assertEquals(parse_samples(self.p).gauge1, -1)
end

function TestPrometheus:testPublishedPendingSkipsHeldLock()
  local p, d = self.p, self.dict
  local peer = new_peer(p, "peer_published")
  local other = peer:counter("metric3", "Metric 3", {"f3"})
  blocked_log(p, function() self.counter3:inc(7, {"x"}) end)
  other:inc(3, {"x"})
  peer._counter:sync()
  d:set(p.key_index.lock_key, "held")
  p._counter:sync()
  d:delete(p.key_index.lock_key)
  luaunit.assertEquals(p:stats().pending.retries, 0)
  luaunit.assertEquals(p:stats().pending.entries, 0)
  luaunit.assertEquals(parse_samples(peer)['metric3{f3="x"}'], 10)
end

function TestPrometheus:testJournalWrapFailsClosed()
  local p = self.p
  local b = new_peer(p, "peer_wrap")
  local other = b:counter("metric3", "Metric 3", {"f3"})
  blocked_log(p, function()
    self.counter3:inc(3, {"x"})
    self.counter3:inc(4, {"x"})
  end)
  for i = 1, 257 do other:del({tostring(i)}) end
  luaunit.assertNil(parse_samples(p)['metric3{f3="x"}'])
  local stats = p:stats().pending
  luaunit.assertEquals(stats.history_lost, 1)
  luaunit.assertEquals(stats.dropped_observations, 2)
end

function TestPrometheus:testDeferredOverflowAndTimeSlice()
  local p = new_peer(self.p, "peer_slice", {max_series_per_metric = 4, on_full = "overflow"})
  local c = p:counter("slice", nil, {"k"})
  blocked_log(p, function()
    for i = 1, 19 do c:inc(1, {tostring(i)}) end
  end)
  local phase, now, update = ngx.get_phase, ngx.now, ngx.update_time
  local t = now()
  ngx.now = function() return t end
  ngx.update_time = function() t = t + 0.003 end
  ngx.get_phase = function() return "timer" end
  p._counter:sync()
  ngx.get_phase, ngx.now, ngx.update_time = phase, now, update
  local samples = parse_samples(p)
  luaunit.assertEquals(samples['slice{k="__overflow__"}'], 16)
  luaunit.assertEquals(p:stats().pending.entries, 0)
  luaunit.assertEquals(p:stats().pending.dropped, 0)
end

function TestPrometheus:testPendingSurvivesDescriptorRepairDelay()
  local p, d = self.p, self.dict
  blocked_log(p, function() self.counter1:inc(5) end)
  d:delete(p.key_index.kp .. "Mmetric1")
  p._counter:sync()
  luaunit.assertEquals(p:stats().pending.entries, 1)
  local phase = ngx.get_phase
  ngx.get_phase = function() return "timer" end
  p._counter:sync()
  ngx.get_phase = phase
  luaunit.assertEquals(parse_samples(p).metric1, 5)
  luaunit.assertEquals(p:stats().pending.entries, 0)
end

function TestPrometheus:testWarmCacheHitZeroShdictReadsAndSingleGaugeWrite()
  local orig_now, orig_sleep = ngx.now, ngx.sleep
  local t = 1765680000.2
  ngx.now = function() return t end
  local p = new_peer(self.p, "peer_hot_reads", {
    sync_interval = 0.05,
    max_series_per_metric = 2,
    on_full = "overflow",
  })
  local peer = new_peer(self.p, "peer_hot_remote")
  local d = self.dict
  local c = p:counter("hot_c", "Hot counter", {"k"})
  local h = p:histogram("hot_h", "Hot hist", {"k"}, {1, 10})
  local g = p:gauge("hot_g", "Hot gauge", {"k"})
  local rc = peer:counter("hot_c", "Hot counter", {"k"})
  local rg = peer:gauge("hot_g", "Hot gauge", {"k"})

  -- Warm up ordinary series and overflow entries in the worker lookup cache.
  c:inc(1, {"a"})
  c:inc(1, {"__overflow__"})
  h:observe(0.5, {"a"})
  g:set(10, {"a"})
  g:set(20, {"__overflow__"})
  p._counter:sync()

  local counts = {get = 0, replace = 0, incr = 0, set = 0, safe_set = 0, add = 0, safe_add = 0}
  local orig = {}
  local in_dict = false
  for op in pairs(counts) do
    orig[op] = d[op]
    d[op] = function(dict, ...)
      if in_dict then
        return orig[op](dict, ...)
      end
      counts[op] = counts[op] + 1
      in_dict = true
      local r1, r2, r3 = orig[op](dict, ...)
      in_dict = false
      return r1, r2, r3
    end
  end
  local function reset_counts()
    for op in pairs(counts) do counts[op] = 0 end
  end

  -- Same-millisecond (dt = 0) and sub-window hits at Unix epoch timestamps
  -- must perform 0 shdict reads (no float64 ULP false-positive skew trigger).
  for _, dt in ipairs({0, 0.01}) do
    t = t + dt
    for _ = 1, 50 do
      c:inc(1, {"a"})
      c:inc(1, {"__overflow__"})
      h:observe(2.5, {"a"})
    end
  end
  luaunit.assertEquals(counts, {
    get = 0, replace = 0, incr = 0, set = 0, safe_set = 0, add = 0, safe_add = 0,
  })

  reset_counts()
  for i = 1, 100 do
    luaunit.assertTrue(g:set(i, {"a"}))
    luaunit.assertTrue(g:inc(1, {"a"}))
    luaunit.assertTrue(g:inc(1, {"__overflow__"}))
  end
  luaunit.assertEquals(counts.get, 0)
  luaunit.assertEquals(counts.replace, 100)
  luaunit.assertEquals(counts.incr, 200)
  luaunit.assertEquals(counts.set + counts.safe_set + counts.add + counts.safe_add, 0)

  for op, fn in pairs(orig) do
    d[op] = fn
  end
  p._counter:sync()
  local s = parse_samples(peer)
  luaunit.assertEquals(s['hot_c{k="a"}'], 101)
  luaunit.assertEquals(s['hot_c{k="__overflow__"}'], 101)
  luaunit.assertEquals(s['hot_h_count{k="a"}'], 101)
  luaunit.assertEquals(s['hot_g{k="a"}'], 101)
  luaunit.assertEquals(s['hot_g{k="__overflow__"}'], 120)

  -- Immediate (0 ms) post-delete gauge write on an unverified cache hit must
  -- invalidate and recreate cleanly without returning "Gauge series was removed".
  rg:del({"a"})
  luaunit.assertTrue(g:set(99, {"a"}))
  luaunit.assertEquals(parse_samples(peer)['hot_g{k="a"}'], 99)

  -- counter:del() post-bump sleep advances past peer workers' del_ver window.
  ngx.sleep = function(sec) t = t + sec end
  rc:del({"a"})
  ngx.sleep = orig_sleep
  c:inc(13, {"a"})
  p._counter:sync()
  luaunit.assertEquals(parse_samples(peer)['hot_c{k="a"}'], 13)

  -- counter:sync() refreshes del_ver immediately even without advancing ngx.now().
  rc:del({"a"})
  p._counter:sync()
  c:inc(9, {"a"})
  p._counter:sync()
  luaunit.assertEquals(parse_samples(peer)['hot_c{k="a"}'], 9)

  -- Backward wall-clock NTP jump re-checks del_ver immediately instead of stalling.
  rg:del({"a"})
  rc:del({"a"})
  t = t - 5
  luaunit.assertTrue(g:set(77, {"a"}))
  c:inc(4, {"a"})
  p._counter:sync()
  s = parse_samples(peer)
  luaunit.assertEquals(s['hot_g{k="a"}'], 77)
  luaunit.assertEquals(s['hot_c{k="a"}'], 4)
  ngx.now, ngx.sleep = orig_now, orig_sleep
end

function TestPrometheus:testNamespaceEvictionSelfHealsWhileFlushAllRetires()
  local p, d = self.p, self.dict
  local store = p.key_index
  local kp = store.kp
  self.counter1:inc(5)
  self.gauge1:set(12)
  p._counter:sync()

  -- 1. Single-key eviction of v2_namespace self-heals on sync and does not retire.
  d:delete(store.namespace_key)
  self.counter1:inc(3)
  luaunit.assertTrue(p._counter:sync())
  luaunit.assertNil(p._counter.state.retired)
  luaunit.assertEquals(d:get(store.namespace_key), kp)
  luaunit.assertEquals(parse_samples(p).metric1, 8)

  -- 2. Eviction under no_memory keeps the worker alive and heals once space returns.
  d:delete(store.namespace_key)
  d.no_memory = true
  self.counter1:inc(2)
  luaunit.assertTrue(p._counter:sync())
  luaunit.assertNil(p._counter.state.retired)
  luaunit.assertNil(d:get(store.namespace_key))
  d.no_memory = false
  luaunit.assertTrue(p._counter:sync())
  luaunit.assertEquals(d:get(store.namespace_key), kp)
  luaunit.assertEquals(parse_samples(p).metric1, 10)

  -- 3. Evicting v2_namespace, v2_namespace_checkpoint, and <kp>N together still
  -- recovers the existing namespace for both active workers and newly started peers.
  d:delete(store.namespace_key)
  d:delete(store.namespace_checkpoint_key)
  d:delete(kp .. "N")
  local reloaded = new_peer(p, "peer_ns_reloaded")
  luaunit.assertEquals(reloaded.key_index.kp, kp)
  luaunit.assertEquals(d:get(store.namespace_key), kp)
  luaunit.assertEquals(d:get(store.namespace_checkpoint_key), kp)
  local rc = reloaded:counter("ns_recovered_c", "Recovered counter", {"k"})
  rc:inc(6, {"ok"})
  reloaded._counter:sync()
  local s = parse_samples(p)
  luaunit.assertEquals(s.metric1, 10)
  luaunit.assertEquals(s.gauge1, 12)
  luaunit.assertEquals(s['ns_recovered_c{k="ok"}'], 6)

  -- 4. Concurrent cold-start race where peer finishes schema_ver=2 right after
  -- initial namespace_key miss must attach cleanly rather than throwing.
  local race_d = setmetatable({}, SimpleDict)
  local get_orig = race_d.get
  local first_ns_miss = true
  race_d.get = function(dict, k)
    if first_ns_miss and k == "race_v2_namespace" then
      first_ns_miss = false
      require("prometheus_keys").new(race_d, "race_")
      return nil
    end
    return get_orig(dict, k)
  end
  local raced_store = require("prometheus_keys").new(race_d, "race_")
  race_d.get = nil
  luaunit.assertEquals(raced_store.kp, race_d:get("race_v2_namespace"))

  -- 5. A -> B -> A descriptor ABA (both max_pos == 0 and max_pos > 0 with an
  -- intermediate observation on already-queued {"x"}, plus <kp>M eviction while
  -- <kp>G survives) rejects stale deferred deltas, and unnamespaced 2.x
  -- development dictionaries are rejected intact without mutation.
  for _, seed in ipairs({false, true}) do
    local aba_d = setmetatable({}, SimpleDict)
    ngx.shared.aba_w1 = aba_d
    ngx.shared.aba_w2 = aba_d
    local w1 = require("prometheus").init("aba_w1")
    local w2 = require("prometheus").init("aba_w2")
    if seed then
      w2:counter("aba_seed"):inc(1)
      w2._counter:sync()
    end
    local aba_c1
    blocked_log(w1, function()
      aba_c1 = w1:histogram("aba_m", nil, {"k"}, {1})
      aba_c1:observe(0.5, {"x"})
    end)
    w2:histogram("aba_m", nil, {"k"}, {10})
    if seed then
      w2.registry.aba_m:observe(2, {"live"})
      w2._counter:sync()
    end
    blocked_log(w1, function()
      aba_c1:observe(0.5, {"x"})
    end)
    luaunit.assertNotNil(aba_c1._pending_meta.retired)
    local w3 = new_peer(w2, "aba_w3")
    w3:histogram("aba_m", nil, {"k"}, {1})
    w1._counter:sync()
    luaunit.assertNil(parse_samples(w3)['aba_m_count{k="x"}'])
  end

  local ev_d = setmetatable({}, SimpleDict)
  ngx.shared.ev_w1, ngx.shared.ev_w2 = ev_d, ev_d
  local ev_w1 = require("prometheus").init("ev_w1")
  local ev_w2 = require("prometheus").init("ev_w2")
  local ev_c1
  blocked_log(ev_w1, function()
    ev_c1 = ev_w1:histogram("ev_m", nil, {"k"}, {1})
    ev_c1:observe(0.5, {"x"})
  end)
  ev_w2:histogram("ev_m", nil, {"k"}, {10}):observe(2, {"live"})
  ev_w2._counter:sync()
  ev_d:delete(ev_w2.key_index.kp .. "Mev_m")
  ev_w1._counter:sync()
  luaunit.assertNotNil(ev_c1._pending_meta.retired)
  local phase_ev = ngx.get_phase
  ngx.get_phase = function() return "timer" end
  ev_w2._counter:sync()
  ngx.get_phase = phase_ev
  local ev_samples = parse_samples(ev_w2)
  luaunit.assertEquals(ev_samples['ev_m_bucket{k="live",le="10"}'], 1)
  luaunit.assertNil(ev_samples['ev_m_count{k="x"}'])

  local unns_d = setmetatable({}, SimpleDict)
  unns_d:set("__ngx_prom__schema_ver", 2)
  unns_d:set("__ngx_prom__v2_next_sid", 1)
  unns_d:set('\255Dhttp_reqs\0{Status="200"}', 1)
  unns_d:set("\255P\0\0\0\0\0\1", 1)
  ngx.shared.unns_metrics = unns_d
  luaunit.assertErrorMsgContains("missing metrics namespace", function()
    require("prometheus").init("unns_metrics")
  end)
  luaunit.assertNil(unns_d:get("__ngx_prom__v2_namespace"))
  luaunit.assertNil(unns_d:get("__ngx_prom__v2_namespace_checkpoint"))

  -- 5b. Non-destructive help-only reload preserves queued log_by_lua observations,
  -- and (+Inf) + (-Inf) gauge / overflowed histogram _sum normalize Inf & NaN.
  local help_w1 = new_peer(self.p, "help_w1")
  local help_w2 = new_peer(self.p, "help_w2")
  local hc1 = help_w1:counter("help_only_c", "Old help", {"k"})
  blocked_log(help_w1, function() hc1:inc(7, {"queued"}) end)
  help_w2:counter("help_only_c", "Updated help", {"k"})
  help_w1._counter:sync()
  luaunit.assertEquals(parse_samples(help_w2)['help_only_c{k="queued"}'], 7)
  local inf_g = help_w2:gauge("nan_inf_g", "NaN inf gauge")
  luaunit.assertTrue(inf_g:set(math.huge))
  luaunit.assertTrue(inf_g:inc(-math.huge))
  local inf_h = help_w2:histogram("inf_sum_h", "Inf sum hist", nil, {1})
  inf_h:observe(1e308)
  inf_h:observe(1e308)
  help_w2._counter:sync()
  local inf_out = table.concat(help_w2:metric_data())
  luaunit.assertStrContains(inf_out, "\nnan_inf_g NaN\n")
  luaunit.assertStrContains(inf_out, "\ninf_sum_h_sum +Inf\n")

  -- 6. Full flush_all() (without flush_expired) wipes all surviving evidence,
  -- prevents uncached/log-phase writes from leaking error_metric_name or <kp>J,
  -- retires across presync_hooks yields, and short-circuits later sync() ticks.
  blocked_log(p, function() self.counter3:inc(1, {"pre_flush_q"}) end)
  d:flush_all()
  self.counter3:inc(1, {"uncached_after_flush"})
  local phase_saved = ngx.get_phase
  ngx.get_phase = function() return "log" end
  self.counter3:inc(1, {"pre_flush_q"})
  ngx.get_phase = phase_saved
  luaunit.assertNil(d:get(kp .. "J"))
  luaunit.assertNil(d:get(p.error_metric_name))
  self.counter1:inc(99)
  luaunit.assertFalse(p._counter:sync())
  luaunit.assertTrue(p._counter.state.retired)
  luaunit.assertTrue(store.retired)
  luaunit.assertNil(d:get(store.namespace_key))

  local get_keys_calls = 0
  local orig_get_keys = d.get_keys
  d.get_keys = function(dict, ...)
    get_keys_calls = get_keys_calls + 1
    return orig_get_keys(dict, ...)
  end
  luaunit.assertFalse(p._counter:sync())
  d.get_keys = nil
  luaunit.assertEquals(get_keys_calls, 0)

  -- Draining log_by_lua write on retired worker must not poison a rebuilt dict.
  local rebuilt = new_peer(p, "peer_ns_rebuilt")
  luaunit.assertNotEquals(rebuilt.key_index.kp, kp)
  local rbc = rebuilt:counter("rebuilt_c", nil, {"k"})
  rbc:inc(4, {"ok"})
  rebuilt._counter:sync()
  ngx.get_phase = function() return "log" end
  self.counter3:inc(1, {"draining"})
  ngx.get_phase = phase_saved
  luaunit.assertEquals(d:get(rebuilt.error_metric_name), 0)
  d:delete(rebuilt.key_index.namespace_key)
  d:delete(rebuilt.key_index.namespace_checkpoint_key)
  local attached = new_peer(rebuilt, "peer_ns_attached")
  luaunit.assertEquals(attached.key_index.kp, rebuilt.key_index.kp)

  -- Mid-sync yield across flush_all() + rebuild drops post-hook string increments
  -- and does not leak retired retry errors into the rebuilt error_metric_name.
  local yd = setmetatable({}, SimpleDict)
  ngx.shared.yield_old = yd
  ngx.shared.yield_new = yd
  local y_old = require("prometheus").init("yield_old")
  local yc = y_old:counter("yield_c", nil, {"k"})
  blocked_log(y_old, function() yc:inc(5, {"q"}) end)
  yd:set(y_old.key_index.lock_key, "held", 5)
  local old_sleep = ngx.sleep
  ngx.get_phase = function() return "timer" end
  ngx.sleep = function()
    ngx.sleep = old_sleep
    yd:flush_all()
    ngx.get_phase = function() return "init_worker" end
    require("prometheus").init("yield_new")
    ngx.get_phase = function() return "timer" end
    y_old.registry[y_old.error_metric_name]:inc(77)
    y_old._counter:incr("stale_str_key", 77)
  end
  luaunit.assertFalse(y_old._counter:sync())
  ngx.get_phase, ngx.sleep = phase_saved, old_sleep
  luaunit.assertTrue(y_old._counter.state.retired)
  luaunit.assertNil(yd:get("stale_str_key"))
  luaunit.assertEquals(yd:get(y_old.error_metric_name), 0)
  ngx.logs = nil
end

os.exit(luaunit.run())
