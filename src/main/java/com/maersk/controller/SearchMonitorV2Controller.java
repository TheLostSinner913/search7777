package com.maersk.controller;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.MonitorJsonV2;
import com.maersk.service.impl.MonitorJsonV2ServiceImpl;
import com.maersk.service.impl.SearchResultMonitorService;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Slf4j
@RestController
@RequestMapping("/monitor/v2")
public class SearchMonitorV2Controller {

    private static final DateTimeFormatter DATE_TIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final int DEFAULT_LIMIT = 200;
    private static final int MAX_LIMIT = 1000;
    private static final String DASHBOARD_HASH_KEY = "maersk:monitor:v2:dashboard";
    private static final Set<String> VALUABLE_EVENT_TYPES = new HashSet<>(
            Arrays.asList("SUCCESS_APPEARED", "PRICE_CHANGED", "SUCCESS_REMOVED"));
    private static final Set<String> PRICE_HISTORY_EVENT_TYPES = new HashSet<>(
            Arrays.asList("SUCCESS_APPEARED", "PRICE_CHANGED"));

    @Autowired
    private MonitorJsonV2ServiceImpl monitorJsonV2Service;

    @Autowired
    @Qualifier("redisTemplate4")
    private RedisTemplate<Object, Object> redisTemplate4;

    @GetMapping("/coverage")
    public ResponseEntity<?> queryCoverage(@RequestParam(required = false) String polCode,
                                           @RequestParam(required = false) String podCode,
                                           @RequestParam(required = false) String cntrType,
                                           @RequestParam(required = false) String status,
                                           @RequestParam(required = false, defaultValue = "30") Integer freshMinutes,
                                           @RequestParam(required = false, defaultValue = "5000") Integer limit) {
        int queryLimit = normalizeCoverageLimit(limit);
        int freshnessWindow = normalizeFreshMinutes(freshMinutes);
        LocalDateTime freshnessDeadline = LocalDateTime.now().minusMinutes(freshnessWindow);
        Map<Object, Object> entries = redisTemplate4.opsForHash().entries(DASHBOARD_HASH_KEY);
        List<CoverageBucket> buckets = entries.values().stream()
                .map(this::parseCoverageBucket)
                .filter(bucket -> bucket != null)
                .filter(bucket -> isFreshBucket(bucket, freshnessDeadline))
                .filter(bucket -> matches(bucket.getPolCode(), polCode))
                .filter(bucket -> matches(bucket.getPodCode(), podCode))
                .filter(bucket -> matches(bucket.getCntrType(), cntrType))
                .filter(bucket -> matches(bucket.getStatus(), status))
                .sorted(Comparator.comparing(CoverageBucket::getPolCode, Comparator.nullsLast(String::compareTo))
                        .thenComparing(CoverageBucket::getPodCode, Comparator.nullsLast(String::compareTo))
                        .thenComparing(CoverageBucket::getCntrType, Comparator.nullsLast(String::compareTo))
                        .thenComparing(CoverageBucket::getEtdDate, Comparator.nullsLast(String::compareTo)))
                .limit(queryLimit)
                .collect(Collectors.toList());

        CoverageResponse response = CoverageResponse.success();
        response.setLimit(queryLimit);
        response.setFreshMinutes(freshnessWindow);
        response.setFreshDeadlineTime(formatTime(freshnessDeadline));
        response.setTotalBucket(entries.size());
        response.setMatchedBucket(buckets.size());
        response.setSuccessBucket((int) buckets.stream().filter(bucket -> "SUCCESS".equals(bucket.getStatus())).count());
        response.setNotAllowedBucket((int) buckets.stream().filter(bucket -> "NOT_ALLOWED".equals(bucket.getStatus())).count());
        response.setBuckets(buckets);
        response.setRoutes(buildCoverageRoutes(buckets));
        response.setMatchedRoute(response.getRoutes().size());

        log.info("查询搜索覆盖范围成功，新鲜度分钟:{}, 匹配bucket数量:{}, 路线数量:{}",
                freshnessWindow, response.getMatchedBucket(), response.getMatchedRoute());
        return ResponseEntity.ok(response);
    }

    @GetMapping("/latest")
    public ResponseEntity<?> queryLatest(@RequestParam(required = false, defaultValue = "50") Integer limit,
                                         @RequestParam(required = false, defaultValue = "false") Boolean includeSnapshots) {
        int queryLimit = normalizeLatestLimit(limit);
        List<MonitorJsonV2> events = monitorJsonV2Service.list(Wrappers.<MonitorJsonV2>lambdaQuery()
                .select(latestSelectColumns(Boolean.TRUE.equals(includeSnapshots)))
                .in(MonitorJsonV2::getEventType, VALUABLE_EVENT_TYPES)
                .orderByDesc(MonitorJsonV2::getSearchTime)
                .orderByDesc(MonitorJsonV2::getId)
                .last("LIMIT " + queryLimit));

        LatestResponse response = LatestResponse.success();
        response.setLimit(queryLimit);
        response.setTotal(events.size());
        response.setEvents(events.stream()
                .map(event -> toHistoryEvent(event, Boolean.TRUE.equals(includeSnapshots)))
                .collect(Collectors.toList()));

        log.info("查询最新监控有价值事件成功，返回事件数量:{}", response.getTotal());
        return ResponseEntity.ok(response);
    }

    @GetMapping("/history")
    public ResponseEntity<?> queryHistory(@RequestParam String polCode,
                                          @RequestParam String podCode,
                                          @RequestParam String cntrType,
                                          @RequestParam String etdDate,
                                          @RequestParam(required = false) String itemKey,
                                          @RequestParam(required = false) String eventType,
                                          @RequestParam(required = false)
                                          @DateTimeFormat(pattern = "yyyy-MM-dd HH:mm:ss") LocalDateTime startTime,
                                          @RequestParam(required = false)
                                          @DateTimeFormat(pattern = "yyyy-MM-dd HH:mm:ss") LocalDateTime endTime,
                                          @RequestParam(required = false, defaultValue = "200") Integer limit) {
        String validateMessage = validateRequiredParams(polCode, podCode, cntrType, etdDate);
        if (validateMessage != null) {
            log.info("查询监控历史失败，参数错误:{}", validateMessage);
            return ResponseEntity.badRequest().body(PriceHistoryResponse.error(validateMessage));
        }
        if (startTime != null && endTime != null && startTime.isAfter(endTime)) {
            log.info("查询监控历史失败，开始时间晚于结束时间，polCode:{}, podCode:{}, cntrType:{}, etdDate:{}",
                    polCode, podCode, cntrType, etdDate);
            return ResponseEntity.badRequest().body(PriceHistoryResponse.error("startTime不能晚于endTime"));
        }
        if (hasText(eventType) && !PRICE_HISTORY_EVENT_TYPES.contains(eventType.trim())) {
            log.info("查询价格历史失败，事件类型不是价格事件，eventType:{}", eventType);
            return ResponseEntity.badRequest().body(PriceHistoryResponse.error("eventType只支持SUCCESS_APPEARED、PRICE_CHANGED"));
        }

        int queryLimit = normalizeLimit(limit);
        List<MonitorJsonV2> events = monitorJsonV2Service.list(Wrappers.<MonitorJsonV2>lambdaQuery()
                .select(MonitorJsonV2::getItemKey, MonitorJsonV2::getVesselRouteKey, MonitorJsonV2::getRouteCode,
                        MonitorJsonV2::getSearchTime, MonitorJsonV2::getNewPrice)
                .eq(MonitorJsonV2::getPolCode, polCode.trim())
                .eq(MonitorJsonV2::getPodCode, podCode.trim())
                .eq(MonitorJsonV2::getCntrType, cntrType.trim())
                .eq(MonitorJsonV2::getEtdDate, etdDate.trim())
                .eq(hasText(itemKey), MonitorJsonV2::getItemKey, trimToNull(itemKey))
                .eq(hasText(eventType), MonitorJsonV2::getEventType, trimToNull(eventType))
                .in(!hasText(eventType), MonitorJsonV2::getEventType, PRICE_HISTORY_EVENT_TYPES)
                .isNotNull(MonitorJsonV2::getNewPrice)
                .ge(startTime != null, MonitorJsonV2::getSearchTime, startTime)
                .le(endTime != null, MonitorJsonV2::getSearchTime, endTime)
                .orderByAsc(MonitorJsonV2::getSearchTime)
                .orderByAsc(MonitorJsonV2::getId)
                .last("LIMIT " + queryLimit));

        PriceHistoryResponse response = PriceHistoryResponse.success(polCode.trim(), podCode.trim(), cntrType.trim(), etdDate.trim());
        response.setLimit(queryLimit);
        response.setTotal(events.size());
        response.setSeries(buildPriceSeries(events));

        log.info("查询价格历史成功，bucketKey:{}, 返回价格点数量:{}", response.getBucketKey(), response.getTotal());
        return ResponseEntity.ok(response);
    }

    private String validateRequiredParams(String polCode, String podCode, String cntrType, String etdDate) {
        if (!hasText(polCode)) {
            return "polCode不能为空";
        }
        if (!hasText(podCode)) {
            return "podCode不能为空";
        }
        if (!hasText(cntrType)) {
            return "cntrType不能为空";
        }
        if (!hasText(etdDate)) {
            return "etdDate不能为空";
        }
        if (etdDate.trim().length() != 10) {
            return "etdDate格式应为yyyy-MM-dd";
        }
        return null;
    }

    private int normalizeLimit(Integer limit) {
        if (limit == null || limit <= 0) {
            return DEFAULT_LIMIT;
        }
        return Math.min(limit, MAX_LIMIT);
    }

    private int normalizeLatestLimit(Integer limit) {
        if (limit == null || limit <= 0) {
            return 50;
        }
        return Math.min(limit, 200);
    }

    private int normalizeCoverageLimit(Integer limit) {
        if (limit == null || limit <= 0) {
            return 5000;
        }
        return Math.min(limit, 20000);
    }

    private int normalizeFreshMinutes(Integer freshMinutes) {
        if (freshMinutes == null || freshMinutes <= 0) {
            return 30;
        }
        return Math.min(freshMinutes, 1440);
    }

    @SafeVarargs
    private final com.baomidou.mybatisplus.core.toolkit.support.SFunction<MonitorJsonV2, ?>[] latestSelectColumns(boolean includeSnapshots,
                                                                                                                  com.baomidou.mybatisplus.core.toolkit.support.SFunction<MonitorJsonV2, ?>... extraColumns) {
        List<com.baomidou.mybatisplus.core.toolkit.support.SFunction<MonitorJsonV2, ?>> columns = new ArrayList<>(Arrays.asList(
                MonitorJsonV2::getId,
                MonitorJsonV2::getUid,
                MonitorJsonV2::getBucketKey,
                MonitorJsonV2::getItemKey,
                MonitorJsonV2::getEventType,
                MonitorJsonV2::getPolCode,
                MonitorJsonV2::getPodCode,
                MonitorJsonV2::getPolMode,
                MonitorJsonV2::getPodMode,
                MonitorJsonV2::getPol,
                MonitorJsonV2::getPod,
                MonitorJsonV2::getCntrType,
                MonitorJsonV2::getEtdDate,
                MonitorJsonV2::getOldStatus,
                MonitorJsonV2::getNewStatus,
                MonitorJsonV2::getOldMsg,
                MonitorJsonV2::getNewMsg,
                MonitorJsonV2::getOldMsgText,
                MonitorJsonV2::getNewMsgText,
                MonitorJsonV2::getOldPrice,
                MonitorJsonV2::getNewPrice,
                MonitorJsonV2::getVesselRouteKey,
                MonitorJsonV2::getOldVesselRouteKey,
                MonitorJsonV2::getNewVesselRouteKey,
                MonitorJsonV2::getRouteCode,
                MonitorJsonV2::getNotAllowedCountBefore,
                MonitorJsonV2::getNotAllowedCountAfter,
                MonitorJsonV2::getInferred,
                MonitorJsonV2::getPushed,
                MonitorJsonV2::getConsumeTime,
                MonitorJsonV2::getSearchTime,
                MonitorJsonV2::getCreateTime
        ));
        columns.addAll(Arrays.asList(extraColumns));
        if (includeSnapshots) {
            columns.add(MonitorJsonV2::getSnapshotBeforeJson);
            columns.add(MonitorJsonV2::getSnapshotAfterJson);
        }
        return columns.toArray(new com.baomidou.mybatisplus.core.toolkit.support.SFunction[0]);
    }

    private boolean isFreshBucket(CoverageBucket bucket, LocalDateTime freshnessDeadline) {
        if (!hasText(bucket.getLastUpdateTime())) {
            return false;
        }
        try {
            LocalDateTime lastUpdateTime = LocalDateTime.parse(bucket.getLastUpdateTime(), DATE_TIME_FORMATTER);
            return !lastUpdateTime.isBefore(freshnessDeadline);
        } catch (Exception e) {
            log.info("搜索覆盖范围时间解析失败，已跳过，bucketKey:{}, lastUpdateTime:{}",
                    bucket.getBucketKey(), bucket.getLastUpdateTime());
            return false;
        }
    }

    private CoverageBucket parseCoverageBucket(Object value) {
        if (value == null) {
            return null;
        }
        try {
            SearchResultMonitorService.DashboardSnapshot snapshot =
                    JSON.parseObject(value.toString(), SearchResultMonitorService.DashboardSnapshot.class);
            CoverageBucket bucket = new CoverageBucket();
            bucket.setBucketKey(snapshot.getBucketKey());
            bucket.setUid(snapshot.getUid());
            bucket.setPolCode(snapshot.getPolCode());
            bucket.setPodCode(snapshot.getPodCode());
            bucket.setPolMode(snapshot.getPolMode());
            bucket.setPodMode(snapshot.getPodMode());
            bucket.setPol(snapshot.getPol());
            bucket.setPod(snapshot.getPod());
            bucket.setCntrType(snapshot.getCntrType());
            bucket.setEtdDate(snapshot.getEtdDate());
            bucket.setStatus(snapshot.getStatus());
            bucket.setSuccessCount(snapshot.getSuccessCount());
            bucket.setNotAllowedCount(snapshot.getNotAllowedCount());
            bucket.setNotAllowedMsgCounts(snapshot.getNotAllowedMsgCounts());
            bucket.setMinPrice(snapshot.getMinPrice());
            bucket.setMaxPrice(snapshot.getMaxPrice());
            bucket.setSuccessItems(snapshot.getSuccessItems());
            bucket.setLastUpdateTime(snapshot.getLastUpdateTime());
            return bucket;
        } catch (Exception e) {
            log.info("解析搜索覆盖范围Redis数据失败，已跳过，value:{}", value);
            return null;
        }
    }

    private List<CoverageRoute> buildCoverageRoutes(List<CoverageBucket> buckets) {
        Map<String, CoverageRoute> routeMap = new LinkedHashMap<>();
        for (CoverageBucket bucket : buckets) {
            String routeKey = bucket.getPolCode() + "|" + bucket.getPodCode() + "|" + bucket.getCntrType();
            CoverageRoute route = routeMap.computeIfAbsent(routeKey, key -> {
                CoverageRoute newRoute = new CoverageRoute();
                newRoute.setRouteKey(routeKey);
                newRoute.setPolCode(bucket.getPolCode());
                newRoute.setPodCode(bucket.getPodCode());
                newRoute.setPol(bucket.getPol());
                newRoute.setPod(bucket.getPod());
                newRoute.setCntrType(bucket.getCntrType());
                newRoute.setEtdDates(new ArrayList<>());
                newRoute.setBuckets(new ArrayList<>());
                return newRoute;
            });
            route.getEtdDates().add(bucket.getEtdDate());
            route.getBuckets().add(bucket);
        }
        return new ArrayList<>(routeMap.values());
    }

    private HistoryEvent toHistoryEvent(MonitorJsonV2 event, boolean includeSnapshots) {
        HistoryEvent historyEvent = new HistoryEvent();
        historyEvent.setEventId(event.getId());
        historyEvent.setUid(event.getUid());
        historyEvent.setBucketKey(event.getBucketKey());
        historyEvent.setItemKey(event.getItemKey());
        historyEvent.setEventType(event.getEventType());
        historyEvent.setEventTime(formatTime(event.getSearchTime()));
        historyEvent.setCreateTime(formatTime(event.getCreateTime()));
        historyEvent.setOldStatus(event.getOldStatus());
        historyEvent.setNewStatus(event.getNewStatus());
        historyEvent.setOldMsg(event.getOldMsg());
        historyEvent.setNewMsg(event.getNewMsg());
        historyEvent.setOldMsgText(event.getOldMsgText());
        historyEvent.setNewMsgText(event.getNewMsgText());
        historyEvent.setOldPrice(event.getOldPrice());
        historyEvent.setNewPrice(event.getNewPrice());
        historyEvent.setVesselRouteKey(event.getVesselRouteKey());
        historyEvent.setOldVesselRouteKey(event.getOldVesselRouteKey());
        historyEvent.setNewVesselRouteKey(event.getNewVesselRouteKey());
        historyEvent.setRouteCode(event.getRouteCode());
        historyEvent.setNotAllowedCountBefore(event.getNotAllowedCountBefore());
        historyEvent.setNotAllowedCountAfter(event.getNotAllowedCountAfter());
        historyEvent.setInferred(event.getInferred());
        historyEvent.setPushed(event.getPushed());
        historyEvent.setConsumeTime(event.getConsumeTime());
        historyEvent.setRawDetailJson(event.getRawDetailJson());
        if (includeSnapshots) {
            historyEvent.setSnapshotBeforeJson(event.getSnapshotBeforeJson());
            historyEvent.setSnapshotAfterJson(event.getSnapshotAfterJson());
        }
        return historyEvent;
    }

    private List<HistorySeries> buildSeries(List<HistoryEvent> events) {
        Map<String, List<HistoryEvent>> grouped = new LinkedHashMap<>();
        for (HistoryEvent event : events) {
            String key = hasText(event.getItemKey()) ? event.getItemKey() : "UNKNOWN";
            grouped.computeIfAbsent(key, value -> new ArrayList<>()).add(event);
        }

        List<HistorySeries> series = new ArrayList<>();
        for (Map.Entry<String, List<HistoryEvent>> entry : grouped.entrySet()) {
            HistorySeries itemSeries = new HistorySeries();
            itemSeries.setItemKey(entry.getKey());
            List<HistoryPoint> points = new ArrayList<>();
            for (HistoryEvent event : entry.getValue()) {
                HistoryPoint point = new HistoryPoint();
                point.setEventId(event.getEventId());
                point.setEventType(event.getEventType());
                point.setEventTime(event.getEventTime());
                point.setStatus(resolveStatus(event));
                point.setPrice(resolvePrice(event));
                point.setMsg(resolveMsg(event));
                point.setMsgText(resolveMsgText(event));
                point.setVesselRouteKey(event.getVesselRouteKey());
                point.setRouteCode(event.getRouteCode());
                points.add(point);
            }
            itemSeries.setPoints(points);
            series.add(itemSeries);
        }
        return series;
    }

    private List<PriceSeries> buildPriceSeries(List<MonitorJsonV2> events) {
        Map<String, List<MonitorJsonV2>> grouped = new LinkedHashMap<>();
        for (MonitorJsonV2 event : events) {
            String key = hasText(event.getItemKey()) ? event.getItemKey() : "UNKNOWN";
            grouped.computeIfAbsent(key, value -> new ArrayList<>()).add(event);
        }

        List<PriceSeries> series = new ArrayList<>();
        for (Map.Entry<String, List<MonitorJsonV2>> entry : grouped.entrySet()) {
            PriceSeries priceSeries = new PriceSeries();
            priceSeries.setItemKey(entry.getKey());
            MonitorJsonV2 firstEvent = entry.getValue().get(0);
            priceSeries.setVesselRouteKey(firstEvent.getVesselRouteKey());
            priceSeries.setRouteCode(firstEvent.getRouteCode());
            List<PricePoint> points = new ArrayList<>();
            for (MonitorJsonV2 event : entry.getValue()) {
                PricePoint point = new PricePoint();
                point.setEventTime(formatTime(event.getSearchTime()));
                point.setPrice(event.getNewPrice());
                points.add(point);
            }
            priceSeries.setPoints(points);
            series.add(priceSeries);
        }
        return series;
    }

    private String resolveStatus(HistoryEvent event) {
        return hasText(event.getNewStatus()) ? event.getNewStatus() : event.getOldStatus();
    }

    private Integer resolvePrice(HistoryEvent event) {
        if ("SUCCESS_REMOVED".equals(event.getEventType())) {
            return null;
        }
        return event.getNewPrice() != null ? event.getNewPrice() : event.getOldPrice();
    }

    private Integer resolveMsg(HistoryEvent event) {
        return event.getNewMsg() != null ? event.getNewMsg() : event.getOldMsg();
    }

    private String resolveMsgText(HistoryEvent event) {
        return hasText(event.getNewMsgText()) ? event.getNewMsgText() : event.getOldMsgText();
    }

    private String formatTime(LocalDateTime time) {
        return time == null ? null : DATE_TIME_FORMATTER.format(time);
    }

    private boolean hasText(String value) {
        return value != null && !value.trim().isEmpty();
    }

    private String trimToNull(String value) {
        return hasText(value) ? value.trim() : null;
    }

    private boolean matches(String actual, String expected) {
        return !hasText(expected) || (actual != null && actual.equals(expected.trim()));
    }

    @Data
    public static class CoverageResponse {
        private Boolean success;
        private String message;
        private Integer limit;
        private Integer freshMinutes;
        private String freshDeadlineTime;
        private Integer totalBucket;
        private Integer matchedBucket;
        private Integer matchedRoute;
        private Integer successBucket;
        private Integer notAllowedBucket;
        private List<CoverageRoute> routes;
        private List<CoverageBucket> buckets;

        public static CoverageResponse success() {
            CoverageResponse response = new CoverageResponse();
            response.setSuccess(true);
            response.setMessage("查询成功");
            response.setRoutes(new ArrayList<>());
            response.setBuckets(new ArrayList<>());
            return response;
        }
    }

    @Data
    public static class CoverageRoute {
        private String routeKey;
        private String polCode;
        private String podCode;
        private String pol;
        private String pod;
        private String cntrType;
        private List<String> etdDates;
        private List<CoverageBucket> buckets;
    }

    @Data
    public static class CoverageBucket {
        private String bucketKey;
        private String uid;
        private String polCode;
        private String podCode;
        private String polMode;
        private String podMode;
        private String pol;
        private String pod;
        private String cntrType;
        private String etdDate;
        private String status;
        private Integer successCount;
        private Integer notAllowedCount;
        private Map<String, Integer> notAllowedMsgCounts;
        private Integer minPrice;
        private Integer maxPrice;
        private List<SearchResultMonitorService.DashboardSuccessItem> successItems;
        private String lastUpdateTime;
    }

    @Data
    public static class HistoryResponse {
        private Boolean success;
        private String message;
        private String bucketKey;
        private String polCode;
        private String podCode;
        private String cntrType;
        private String etdDate;
        private Integer limit;
        private Integer total;
        private List<HistoryEvent> events;
        private List<HistorySeries> series;

        public static HistoryResponse success(String polCode, String podCode, String cntrType, String etdDate) {
            HistoryResponse response = new HistoryResponse();
            response.setSuccess(true);
            response.setMessage("查询成功");
            response.setPolCode(polCode);
            response.setPodCode(podCode);
            response.setCntrType(cntrType);
            response.setEtdDate(etdDate);
            response.setBucketKey(polCode + "|" + podCode + "|" + cntrType + "|" + etdDate);
            response.setEvents(new ArrayList<>());
            response.setSeries(new ArrayList<>());
            return response;
        }

        public static HistoryResponse error(String message) {
            HistoryResponse response = new HistoryResponse();
            response.setSuccess(false);
            response.setMessage(message);
            response.setEvents(new ArrayList<>());
            response.setSeries(new ArrayList<>());
            response.setTotal(0);
            return response;
        }
    }

    @Data
    public static class PriceHistoryResponse {
        private Boolean success;
        private String message;
        private String bucketKey;
        private String polCode;
        private String podCode;
        private String cntrType;
        private String etdDate;
        private Integer limit;
        private Integer total;
        private List<PriceSeries> series;

        public static PriceHistoryResponse success(String polCode, String podCode, String cntrType, String etdDate) {
            PriceHistoryResponse response = new PriceHistoryResponse();
            response.setSuccess(true);
            response.setMessage("查询成功");
            response.setPolCode(polCode);
            response.setPodCode(podCode);
            response.setCntrType(cntrType);
            response.setEtdDate(etdDate);
            response.setBucketKey(polCode + "|" + podCode + "|" + cntrType + "|" + etdDate);
            response.setSeries(new ArrayList<>());
            return response;
        }

        public static PriceHistoryResponse error(String message) {
            PriceHistoryResponse response = new PriceHistoryResponse();
            response.setSuccess(false);
            response.setMessage(message);
            response.setSeries(new ArrayList<>());
            response.setTotal(0);
            return response;
        }
    }

    @Data
    public static class PriceSeries {
        private String itemKey;
        private String vesselRouteKey;
        private String routeCode;
        private List<PricePoint> points;
    }

    @Data
    public static class PricePoint {
        private String eventTime;
        private Integer price;
    }

    @Data
    public static class LatestResponse {
        private Boolean success;
        private String message;
        private Integer limit;
        private Integer total;
        private List<HistoryEvent> events;

        public static LatestResponse success() {
            LatestResponse response = new LatestResponse();
            response.setSuccess(true);
            response.setMessage("查询成功");
            response.setEvents(new ArrayList<>());
            response.setTotal(0);
            return response;
        }
    }

    @Data
    public static class HistoryEvent {
        private Long eventId;
        private String uid;
        private String bucketKey;
        private String itemKey;
        private String eventType;
        private String eventTime;
        private String createTime;
        private String oldStatus;
        private String newStatus;
        private Integer oldMsg;
        private Integer newMsg;
        private String oldMsgText;
        private String newMsgText;
        private Integer oldPrice;
        private Integer newPrice;
        private String vesselRouteKey;
        private String oldVesselRouteKey;
        private String newVesselRouteKey;
        private String routeCode;
        private Integer notAllowedCountBefore;
        private Integer notAllowedCountAfter;
        private Boolean inferred;
        private Boolean pushed;
        private Long consumeTime;
        private String rawDetailJson;
        private String snapshotBeforeJson;
        private String snapshotAfterJson;
    }

    @Data
    public static class HistorySeries {
        private String itemKey;
        private List<HistoryPoint> points;
    }

    @Data
    public static class HistoryPoint {
        private Long eventId;
        private String eventType;
        private String eventTime;
        private String status;
        private Integer price;
        private Integer msg;
        private String msgText;
        private String vesselRouteKey;
        private String routeCode;
    }
}
