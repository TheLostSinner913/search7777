-- monitor_json_v2 查询优化索引
-- 适用接口：
-- 1. GET /monitor/v2/latest
-- 2. GET /monitor/v2/history
--
-- 如果线上已存在同名索引，请不要重复执行对应 ALTER。

ALTER TABLE monitor_json_v2
  ADD INDEX idx_latest_time (search_time, id);

ALTER TABLE monitor_json_v2
  ADD INDEX idx_history_route_time (pol_code, pod_code, cntr_type, etd_date, search_time, id);

ALTER TABLE monitor_json_v2
  ADD INDEX idx_history_route_item_time (pol_code, pod_code, cntr_type, etd_date, item_key(191), search_time, id);
