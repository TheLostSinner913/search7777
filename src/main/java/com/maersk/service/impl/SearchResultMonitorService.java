package com.maersk.service.impl;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.maersk.domain.MaerskPriceDetails;
import com.maersk.domain.MaerskSearchMonitorPushMessage;
import com.maersk.domain.MonitorJsonV2;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
@Service
public class SearchResultMonitorService {

    private static final String STATUS_SUCCESS = "SUCCESS";
    private static final String STATUS_NOT_ALLOWED = "NOT_ALLOWED";
    private static final String PUSH_TYPE = "MAERSK_SEARCH_MONITOR_EVENT";
    private static final String PUSH_EXCHANGE = "delayedExchange";
    private static final String PUSH_ROUTING_KEY = "wsMonitorV2";
    private static final String DASHBOARD_HASH_KEY = "maersk:monitor:v2:dashboard";
    private static final String DASHBOARD_UPDATED_ZSET_KEY = "maersk:monitor:v2:dashboard:updated";
    private static final long DASHBOARD_EXPIRE_DAYS = 1L;
    private static final DateTimeFormatter DATE_TIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    @Autowired
    @Qualifier("redisTemplate3")
    private RedisTemplate<Object, Object> redisTemplate3;

    @Autowired
    @Qualifier("redisTemplate4")
    private RedisTemplate<Object, Object> redisTemplate4;

    @Autowired
    @Qualifier("rabbitTemplate2")
    private RabbitTemplate rabbitTemplate2;

    @Autowired
    private MonitorJsonV2ServiceImpl monitorJsonV2Service;

    public void handleMessage(String message) {
        LocalDateTime searchTime = LocalDateTime.now();
        JSONObject root = JSON.parseObject(message);
        Long consumeTime = root.getLong("consumeTime");
        recordReceiveStats(consumeTime);

        SearchMessage searchMessage = parseSearchMessage(root);
        List<MaerskPriceDetails> details = parseDetails(root);
        if (details.isEmpty()) {
            log.info("搜索结果为空，本次不生成监控事件，uid:{}", searchMessage.getUid());
            return;
        }

        Map<String, List<MaerskPriceDetails>> groupedDetails = groupByEtdDate(details);
        List<MonitorJsonV2> allEvents = new ArrayList<>();
        List<SnapshotUpdate> snapshotUpdates = new ArrayList<>();

        for (Map.Entry<String, List<MaerskPriceDetails>> entry : groupedDetails.entrySet()) {
            String redisKey = buildSnapshotRedisKey(searchMessage, entry.getKey());
            SearchBucketSnapshot oldSnapshot = loadSnapshot(redisKey);
            SearchBucketSnapshot newSnapshot = buildSnapshot(searchMessage, entry.getKey(), entry.getValue(), searchTime, oldSnapshot);
            List<MonitorJsonV2> events = diffSnapshots(oldSnapshot, newSnapshot, searchMessage, searchTime, consumeTime);

            String oldSnapshotJson = oldSnapshot == null ? null : JSON.toJSONString(oldSnapshot);
            String newSnapshotJson = JSON.toJSONString(newSnapshot);
            snapshotUpdates.add(new SnapshotUpdate(redisKey, newSnapshotJson, newSnapshot));
            for (MonitorJsonV2 event : events) {
                event.setSnapshotBeforeJson(oldSnapshotJson);
                event.setSnapshotAfterJson(newSnapshotJson);
                allEvents.add(event);
            }
        }

        if (allEvents.isEmpty()) {
            updateSnapshots(snapshotUpdates);
            log.info("本次搜索没有有价值变化，uid:{}", searchMessage.getUid());
            return;
        }

        monitorJsonV2Service.saveBatch(allEvents);
        log.info("搜索监控事件已写入数据库，uid:{}, 事件数量:{}", searchMessage.getUid(), allEvents.size());

        for (MonitorJsonV2 event : allEvents) {
            sendPushMessage(buildPushMessage(event));
            event.setPushed(true);
        }
        monitorJsonV2Service.updateBatchById(allEvents);
        log.info("搜索监控事件已推送到MQ，uid:{}, routingKey:{}", searchMessage.getUid(), PUSH_ROUTING_KEY);
        updateSnapshots(snapshotUpdates);
    }

    public void recordParseError() {
        String today = LocalDate.now().toString();
        redisTemplate3.opsForValue().increment(today + ":monitorSearchParseError", 1L);
    }

    private void recordReceiveStats(Long consumeTime) {
        String today = LocalDate.now().toString();
        String totalKey = today + ":monitorSearchReceive";
        String totalConsumeKey = today + ":monitorSearchConsume";
        String avgConsumeKey = today + ":monitorSearchAvgConsume";

        redisTemplate3.opsForValue().increment(totalKey, 1L);
        if (consumeTime != null) {
            redisTemplate3.opsForValue().increment(totalConsumeKey, consumeTime);
        }

        Long total = Optional.ofNullable((Number) redisTemplate3.opsForValue().get(totalKey))
                .map(Number::longValue).orElse(null);
        Long totalConsume = Optional.ofNullable((Number) redisTemplate3.opsForValue().get(totalConsumeKey))
                .map(Number::longValue).orElse(null);
        if (total != null && total > 0 && totalConsume != null) {
            redisTemplate3.opsForValue().set(avgConsumeKey, totalConsume / total);
        }
        log.info("搜索监控统计已更新，接收总数key:{}, 本次耗时:{}", totalKey, consumeTime);
    }

    private SearchMessage parseSearchMessage(JSONObject root) {
        SearchMessage searchMessage = new SearchMessage();
        searchMessage.setUid(root.getString("uid"));
        searchMessage.setPol(root.getString("pol"));
        searchMessage.setPod(root.getString("pod"));
        searchMessage.setConsumeTime(root.getLong("consumeTime"));

        String uid = searchMessage.getUid();
        if (uid == null || uid.trim().isEmpty()) {
            throw new IllegalArgumentException("搜索结果消息缺少uid");
        }

        String[] uidParts = uid.split("_");
        if (uidParts.length < 5) {
            throw new IllegalArgumentException("搜索结果uid格式错误，无法解析起运港、目的港、箱型，uid:" + uid);
        }
        searchMessage.setPolCode(uidParts[0]);
        searchMessage.setPolMode(uidParts[1]);
        searchMessage.setPodCode(uidParts[2]);
        searchMessage.setPodMode(uidParts[3]);
        searchMessage.setCntrType(uidParts[4]);
        return searchMessage;
    }

    private List<MaerskPriceDetails> parseDetails(JSONObject root) {
        Object result = root.get("result");
        if (result == null) {
            return Collections.emptyList();
        }

        String resultJson;
        if (result instanceof JSONArray) {
            resultJson = ((JSONArray) result).toJSONString();
        } else if (result instanceof String) {
            resultJson = (String) result;
        } else {
            resultJson = JSON.toJSONString(result);
        }
        return JSON.parseArray(resultJson, MaerskPriceDetails.class);
    }

    private Map<String, List<MaerskPriceDetails>> groupByEtdDate(List<MaerskPriceDetails> details) {
        Map<String, List<MaerskPriceDetails>> grouped = new LinkedHashMap<>();
        for (MaerskPriceDetails detail : details) {
            String etdDate = extractEtdDate(detail);
            if (etdDate == null) {
                log.info("搜索明细缺少fromLocationDate，已跳过，status:{}", detail.getStatus());
                continue;
            }
            grouped.computeIfAbsent(etdDate, key -> new ArrayList<>()).add(detail);
        }
        return grouped;
    }

    private SearchBucketSnapshot buildSnapshot(SearchMessage searchMessage, String etdDate,
                                               List<MaerskPriceDetails> details, LocalDateTime searchTime,
                                               SearchBucketSnapshot oldSnapshot) {
        SearchBucketSnapshot snapshot = new SearchBucketSnapshot();
        snapshot.setUid(searchMessage.getUid());
        snapshot.setBucketKey(buildBucketKey(searchMessage, etdDate));
        snapshot.setPolCode(searchMessage.getPolCode());
        snapshot.setPodCode(searchMessage.getPodCode());
        snapshot.setPolMode(searchMessage.getPolMode());
        snapshot.setPodMode(searchMessage.getPodMode());
        snapshot.setPol(searchMessage.getPol());
        snapshot.setPod(searchMessage.getPod());
        snapshot.setCntrType(searchMessage.getCntrType());
        snapshot.setEtdDate(etdDate);
        snapshot.setLastSearchTime(DATE_TIME_FORMATTER.format(searchTime));
        snapshot.setSuccessItems(new LinkedHashMap<>());
        snapshot.setNotAllowedItems(new LinkedHashMap<>());

        for (MaerskPriceDetails detail : details) {
            if (STATUS_SUCCESS.equals(detail.getStatus())) {
                SuccessSnapshotItem item = buildSuccessItem(detail);
                inheritFirstPrice(item, oldSnapshot, searchTime);
                snapshot.getSuccessItems().put(item.getItemKey(), item);
            } else if (STATUS_NOT_ALLOWED.equals(detail.getStatus())) {
                Integer msg = detail.getMsg() == null ? 0 : detail.getMsg();
                String msgKey = String.valueOf(msg);
                NotAllowedSnapshotItem item = snapshot.getNotAllowedItems()
                        .computeIfAbsent(msgKey, key -> buildNotAllowedItem(msg));
                item.setCount(item.getCount() + 1);
            }
        }

        return snapshot;
    }

    private void inheritFirstPrice(SuccessSnapshotItem item, SearchBucketSnapshot oldSnapshot, LocalDateTime searchTime) {
        SuccessSnapshotItem oldItem = oldSnapshot == null || oldSnapshot.getSuccessItems() == null
                ? null : oldSnapshot.getSuccessItems().get(item.getItemKey());
        if (oldItem != null && oldItem.getFirstPrice() != null) {
            item.setFirstPrice(oldItem.getFirstPrice());
            item.setFirstSeenTime(oldItem.getFirstSeenTime());
            return;
        }
        item.setFirstPrice(item.getPrice());
        item.setFirstSeenTime(DATE_TIME_FORMATTER.format(searchTime));
    }

    private List<MonitorJsonV2> diffSnapshots(SearchBucketSnapshot oldSnapshot, SearchBucketSnapshot newSnapshot,
                                              SearchMessage searchMessage, LocalDateTime searchTime, Long consumeTime) {
        List<MonitorJsonV2> events = new ArrayList<>();
        if (oldSnapshot == null) {
            for (SuccessSnapshotItem newItem : newSnapshot.getSuccessItems().values()) {
                MonitorJsonV2 event = createBaseEvent(searchMessage, newSnapshot, newItem.getItemKey(), "SUCCESS_APPEARED", searchTime, consumeTime);
                event.setOldStatus(null);
                event.setNewStatus(STATUS_SUCCESS);
                event.setNewPrice(newItem.getPrice());
                event.setVesselRouteKey(newItem.getVesselRouteKey());
                event.setNewVesselRouteKey(newItem.getVesselRouteKey());
                event.setRouteCode(newItem.getRouteCode());
                event.setRawDetailJson(newItem.getRawDetailJson());
                events.add(event);
            }
            return events;
        }

        for (SuccessSnapshotItem newItem : newSnapshot.getSuccessItems().values()) {
            SuccessSnapshotItem oldItem = oldSnapshot.getSuccessItems().get(newItem.getItemKey());
            if (oldItem == null) {
                MonitorJsonV2 event = createBaseEvent(searchMessage, newSnapshot, newItem.getItemKey(), "SUCCESS_APPEARED", searchTime, consumeTime);
                NotAllowedSnapshotItem oldNotAllowed = pickMainNotAllowed(oldSnapshot);
                event.setOldStatus(oldSnapshot.getSuccessItems().isEmpty() ? STATUS_NOT_ALLOWED : null);
                event.setNewStatus(STATUS_SUCCESS);
                if (oldNotAllowed != null) {
                    event.setOldMsg(oldNotAllowed.getMsg());
                    event.setOldMsgText(oldNotAllowed.getMsgText());
                    event.setNotAllowedCountBefore(oldNotAllowed.getCount());
                }
                event.setNewPrice(newItem.getPrice());
                event.setVesselRouteKey(newItem.getVesselRouteKey());
                event.setNewVesselRouteKey(newItem.getVesselRouteKey());
                event.setRouteCode(newItem.getRouteCode());
                event.setRawDetailJson(newItem.getRawDetailJson());
                events.add(event);
            } else if (!Objects.equals(oldItem.getPrice(), newItem.getPrice())) {
                MonitorJsonV2 event = createBaseEvent(searchMessage, newSnapshot, newItem.getItemKey(), "PRICE_CHANGED", searchTime, consumeTime);
                event.setOldStatus(STATUS_SUCCESS);
                event.setNewStatus(STATUS_SUCCESS);
                event.setOldPrice(oldItem.getPrice());
                event.setNewPrice(newItem.getPrice());
                event.setVesselRouteKey(newItem.getVesselRouteKey());
                event.setOldVesselRouteKey(oldItem.getVesselRouteKey());
                event.setNewVesselRouteKey(newItem.getVesselRouteKey());
                event.setRouteCode(newItem.getRouteCode());
                event.setRawDetailJson(newItem.getRawDetailJson());
                events.add(event);
            }
        }

        List<SuccessSnapshotItem> removedItems = oldSnapshot.getSuccessItems().values().stream()
                .filter(oldItem -> !newSnapshot.getSuccessItems().containsKey(oldItem.getItemKey()))
                .collect(Collectors.toList());
        boolean inferred = removedItems.size() > 1 || newSnapshot.getNotAllowedItems().size() != 1;
        NotAllowedSnapshotItem newNotAllowed = pickMainNotAllowed(newSnapshot);
        for (SuccessSnapshotItem oldItem : removedItems) {
            MonitorJsonV2 event = createBaseEvent(searchMessage, newSnapshot, oldItem.getItemKey(), "SUCCESS_REMOVED", searchTime, consumeTime);
            event.setOldStatus(STATUS_SUCCESS);
            event.setNewStatus(newNotAllowed == null ? STATUS_NOT_ALLOWED : STATUS_NOT_ALLOWED);
            event.setOldPrice(oldItem.getPrice());
            event.setVesselRouteKey(oldItem.getVesselRouteKey());
            event.setOldVesselRouteKey(oldItem.getVesselRouteKey());
            event.setRouteCode(oldItem.getRouteCode());
            event.setInferred(inferred);
            if (newNotAllowed != null) {
                event.setNewMsg(newNotAllowed.getMsg());
                event.setNewMsgText(newNotAllowed.getMsgText());
                event.setNotAllowedCountAfter(newNotAllowed.getCount());
            }
            events.add(event);
        }

        return events;
    }

    private MonitorJsonV2 createBaseEvent(SearchMessage searchMessage, SearchBucketSnapshot snapshot, String itemKey,
                                          String eventType, LocalDateTime searchTime, Long consumeTime) {
        MonitorJsonV2 event = new MonitorJsonV2();
        event.setUid(searchMessage.getUid());
        event.setCarrier("MAERSK");
        event.setBucketKey(snapshot.getBucketKey());
        event.setItemKey(itemKey);
        event.setEventType(eventType);
        event.setPolCode(searchMessage.getPolCode());
        event.setPodCode(searchMessage.getPodCode());
        event.setPolMode(searchMessage.getPolMode());
        event.setPodMode(searchMessage.getPodMode());
        event.setPol(searchMessage.getPol());
        event.setPod(searchMessage.getPod());
        event.setCntrType(searchMessage.getCntrType());
        event.setEtdDate(snapshot.getEtdDate());
        event.setInferred(false);
        event.setPushed(false);
        event.setConsumeTime(consumeTime);
        event.setSearchTime(searchTime);
        event.setCreateTime(LocalDateTime.now());
        return event;
    }

    private MaerskSearchMonitorPushMessage buildPushMessage(MonitorJsonV2 event) {
        MaerskSearchMonitorPushMessage message = new MaerskSearchMonitorPushMessage();
        message.setEventId(event.getId());
        message.setType(PUSH_TYPE);
        message.setUid(event.getUid());
        message.setBucketKey(event.getBucketKey());
        message.setItemKey(event.getItemKey());
        message.setEventType(event.getEventType());
        message.setMessage(buildDisplayMessage(event));
        message.setPolCode(event.getPolCode());
        message.setPodCode(event.getPodCode());
        message.setPolMode(event.getPolMode());
        message.setPodMode(event.getPodMode());
        message.setPol(event.getPol());
        message.setPod(event.getPod());
        message.setCntrType(event.getCntrType());
        message.setEtdDate(event.getEtdDate());
        message.setOldStatus(event.getOldStatus());
        message.setNewStatus(event.getNewStatus());
        message.setOldMsg(event.getOldMsg());
        message.setNewMsg(event.getNewMsg());
        message.setOldMsgText(event.getOldMsgText());
        message.setNewMsgText(event.getNewMsgText());
        message.setOldPrice(event.getOldPrice());
        message.setNewPrice(event.getNewPrice());
        message.setVesselRouteKey(event.getVesselRouteKey());
        message.setRouteCode(event.getRouteCode());
        message.setNotAllowedCountBefore(event.getNotAllowedCountBefore());
        message.setNotAllowedCountAfter(event.getNotAllowedCountAfter());
        message.setInferred(event.getInferred());
        message.setEventTime(event.getSearchTime() == null ? null : DATE_TIME_FORMATTER.format(event.getSearchTime()));
        return message;
    }

    private String buildDisplayMessage(MonitorJsonV2 event) {
        String route = nullToEmpty(event.getPolCode()) + "->" + nullToEmpty(event.getPodCode());
        String base = route + " 箱型:" + nullToEmpty(event.getCntrType()) + " ETD:" + nullToEmpty(event.getEtdDate());
        String vessel = event.getVesselRouteKey() == null || event.getVesselRouteKey().trim().isEmpty()
                ? "" : " 船期:" + event.getVesselRouteKey();
        if ("PRICE_CHANGED".equals(event.getEventType())) {
            return base + vessel + " 价格变化:" + event.getOldPrice() + "->" + event.getNewPrice();
        }
        if ("SUCCESS_APPEARED".equals(event.getEventType())) {
            return base + vessel + " 出现可订价格:" + event.getNewPrice();
        }
        if ("SUCCESS_REMOVED".equals(event.getEventType())) {
            return base + vessel + " 可订价格消失，原因:" + nullToEmpty(event.getNewMsgText());
        }
        if ("MSG_CHANGED".equals(event.getEventType())) {
            return base + " 不可订原因变化:" + nullToEmpty(event.getOldMsgText()) + "->" + nullToEmpty(event.getNewMsgText());
        }
        return base + " 监控事件:" + event.getEventType();
    }

    private void sendPushMessage(MaerskSearchMonitorPushMessage pushMessage) {
        rabbitTemplate2.convertAndSend(PUSH_EXCHANGE, PUSH_ROUTING_KEY, JSON.toJSONString(pushMessage), new MessagePostProcessor() {
            @Override
            public Message postProcessMessage(Message message) throws AmqpException {
                message.getMessageProperties().setDelay(0);
                return message;
            }
        });
    }

    private void updateSnapshots(List<SnapshotUpdate> snapshotUpdates) {
        for (SnapshotUpdate snapshotUpdate : snapshotUpdates) {
            redisTemplate4.opsForValue().set(snapshotUpdate.getRedisKey(), snapshotUpdate.getSnapshotJson(), 7, TimeUnit.DAYS);
            SearchBucketSnapshot snapshot = snapshotUpdate.getSnapshot();
            updateDashboardSnapshot(snapshot);
            log.info("搜索监控快照已更新，key:{}, SUCCESS数量:{}, NOT_ALLOWED类型数量:{}",
                    snapshotUpdate.getRedisKey(), snapshot.getSuccessItems().size(), snapshot.getNotAllowedItems().size());
        }
    }

    private void updateDashboardSnapshot(SearchBucketSnapshot snapshot) {
        DashboardSnapshot dashboardSnapshot = buildDashboardSnapshot(snapshot);
        redisTemplate4.opsForHash().put(DASHBOARD_HASH_KEY, snapshot.getBucketKey(), JSON.toJSONString(dashboardSnapshot));
        redisTemplate4.opsForZSet().add(DASHBOARD_UPDATED_ZSET_KEY, snapshot.getBucketKey(), System.currentTimeMillis());
        redisTemplate4.expire(DASHBOARD_HASH_KEY, DASHBOARD_EXPIRE_DAYS, TimeUnit.DAYS);
        redisTemplate4.expire(DASHBOARD_UPDATED_ZSET_KEY, DASHBOARD_EXPIRE_DAYS, TimeUnit.DAYS);
        log.info("搜索监控看板Redis已更新，bucketKey:{}, 状态:{}, 最低价:{}",
                dashboardSnapshot.getBucketKey(), dashboardSnapshot.getStatus(), dashboardSnapshot.getMinPrice());
    }

    private DashboardSnapshot buildDashboardSnapshot(SearchBucketSnapshot snapshot) {
        DashboardSnapshot dashboardSnapshot = new DashboardSnapshot();
        dashboardSnapshot.setBucketKey(snapshot.getBucketKey());
        dashboardSnapshot.setUid(snapshot.getUid());
        dashboardSnapshot.setPolCode(snapshot.getPolCode());
        dashboardSnapshot.setPodCode(snapshot.getPodCode());
        dashboardSnapshot.setPolMode(snapshot.getPolMode());
        dashboardSnapshot.setPodMode(snapshot.getPodMode());
        dashboardSnapshot.setPol(snapshot.getPol());
        dashboardSnapshot.setPod(snapshot.getPod());
        dashboardSnapshot.setCntrType(snapshot.getCntrType());
        dashboardSnapshot.setEtdDate(snapshot.getEtdDate());
        dashboardSnapshot.setLastUpdateTime(snapshot.getLastSearchTime());

        List<DashboardSuccessItem> successItems = snapshot.getSuccessItems().values().stream()
                .map(item -> {
                    DashboardSuccessItem successItem = new DashboardSuccessItem();
                    successItem.setItemKey(item.getItemKey());
                    successItem.setPrice(item.getPrice());
                    successItem.setFirstPrice(item.getFirstPrice());
                    successItem.setFirstSeenTime(item.getFirstSeenTime());
                    successItem.setVesselRouteKey(item.getVesselRouteKey());
                    successItem.setRouteCode(item.getRouteCode());
                    return successItem;
                })
                .sorted(Comparator.comparing(DashboardSuccessItem::getPrice, Comparator.nullsLast(Integer::compareTo)))
                .collect(Collectors.toList());
        dashboardSnapshot.setSuccessItems(successItems);
        dashboardSnapshot.setSuccessCount(successItems.size());

        Map<String, Integer> notAllowedMsgCounts = new LinkedHashMap<>();
        int notAllowedCount = 0;
        for (NotAllowedSnapshotItem item : snapshot.getNotAllowedItems().values()) {
            String msgKey = String.valueOf(item.getMsg());
            notAllowedMsgCounts.put(msgKey, item.getCount());
            notAllowedCount += item.getCount();
        }
        dashboardSnapshot.setNotAllowedMsgCounts(notAllowedMsgCounts);
        dashboardSnapshot.setNotAllowedCount(notAllowedCount);

        List<Integer> prices = successItems.stream()
                .map(DashboardSuccessItem::getPrice)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
        dashboardSnapshot.setMinPrice(prices.stream().min(Integer::compareTo).orElse(null));
        dashboardSnapshot.setMaxPrice(prices.stream().max(Integer::compareTo).orElse(null));
        dashboardSnapshot.setStatus(successItems.isEmpty() ? STATUS_NOT_ALLOWED : STATUS_SUCCESS);
        return dashboardSnapshot;
    }

    private SearchBucketSnapshot loadSnapshot(String redisKey) {
        Object value = redisTemplate4.opsForValue().get(redisKey);
        if (value == null) {
            return null;
        }
        return JSON.parseObject(value.toString(), SearchBucketSnapshot.class);
    }

    private String buildSnapshotRedisKey(SearchBucketSnapshot snapshot) {
        return "maersk:monitor:snapshot:" + snapshot.getPolCode() + ":" + snapshot.getPodCode()
                + ":" + snapshot.getCntrType() + ":" + snapshot.getEtdDate();
    }

    private String buildSnapshotRedisKey(SearchMessage searchMessage, String etdDate) {
        return "maersk:monitor:snapshot:" + searchMessage.getPolCode() + ":" + searchMessage.getPodCode()
                + ":" + searchMessage.getCntrType() + ":" + etdDate;
    }

    private String buildBucketKey(SearchMessage searchMessage, String etdDate) {
        return searchMessage.getPolCode() + "|" + searchMessage.getPodCode() + "|"
                + searchMessage.getCntrType() + "|" + etdDate;
    }

    private SuccessSnapshotItem buildSuccessItem(MaerskPriceDetails detail) {
        SuccessSnapshotItem item = new SuccessSnapshotItem();
        String vesselRouteKey = extractVesselInfo(detail);
        String routeCode = detail.getShipInfo() == null ? null : detail.getShipInfo().getRouteCode();
        String routeFingerprint = buildRouteFingerprint(detail);
        String itemKey = "SUCCESS:" + md5(vesselRouteKey + "|" + routeCode + "|" + routeFingerprint);
        item.setItemKey(itemKey);
        item.setPrice(calculatePrice(detail.getPriceInfo()));
        item.setVesselRouteKey(vesselRouteKey);
        item.setRouteCode(routeCode);
        item.setRouteFingerprint(routeFingerprint);
        item.setRawDetailJson(JSON.toJSONString(detail));
        return item;
    }

    private NotAllowedSnapshotItem buildNotAllowedItem(Integer msg) {
        NotAllowedSnapshotItem item = new NotAllowedSnapshotItem();
        item.setMsg(msg);
        item.setMsgText(msgText(msg));
        item.setCount(0);
        return item;
    }

    private String extractEtdDate(MaerskPriceDetails detail) {
        if (detail == null || detail.getShipInfo() == null || detail.getShipInfo().getFromLocationDate() == null) {
            return null;
        }
        String fromLocationDate = detail.getShipInfo().getFromLocationDate().trim();
        if (fromLocationDate.isEmpty()) {
            return null;
        }
        return fromLocationDate.length() >= 10 ? fromLocationDate.substring(0, 10) : fromLocationDate;
    }

    private String extractVesselInfo(MaerskPriceDetails detail) {
        Set<String> vesselSet = new LinkedHashSet<>();
        if (detail.getShipInfo() == null) {
            return "";
        }
        List<MaerskPriceDetails.ShipInfo.RouteScheduleInfo> routeScheduleInfo = detail.getShipInfo().getRouteScheduleInfo();
        if (routeScheduleInfo != null) {
            for (MaerskPriceDetails.ShipInfo.RouteScheduleInfo routeInfo : routeScheduleInfo) {
                if (routeInfo == null) {
                    continue;
                }
                if ("MVS".equals(routeInfo.getMode()) || "FEO".equals(routeInfo.getMode()) || "FEF".equals(routeInfo.getMode())) {
                    addVessel(vesselSet, routeInfo.getVesselName(), routeInfo.getVoyageNumber());
                }
            }
        }
        if (vesselSet.isEmpty()) {
            addVessel(vesselSet, detail.getShipInfo().getVesselName(), detail.getShipInfo().getVoyageNumber());
        }
        return String.join("/", vesselSet);
    }

    private void addVessel(Set<String> vesselSet, String vesselName, String voyageNumber) {
        if (vesselName != null && !vesselName.trim().isEmpty()
                && voyageNumber != null && !voyageNumber.trim().isEmpty()) {
            vesselSet.add(vesselName.trim() + "_" + voyageNumber.trim());
        }
    }

    private String buildRouteFingerprint(MaerskPriceDetails detail) {
        if (detail.getShipInfo() == null || detail.getShipInfo().getRouteScheduleInfo() == null) {
            return "";
        }
        return detail.getShipInfo().getRouteScheduleInfo().stream()
                .filter(Objects::nonNull)
                .map(route -> String.join("|",
                        nullToEmpty(route.getMode()),
                        nullToEmpty(route.getVesselName()),
                        nullToEmpty(route.getVoyageNumber()),
                        nullToEmpty(route.getFromLocationDate()),
                        nullToEmpty(route.getFromLocationSiteName()),
                        nullToEmpty(route.getToLocation()),
                        nullToEmpty(route.getToLocationSiteName())))
                .collect(Collectors.joining("||"));
    }

    private Integer calculatePrice(List<MaerskPriceDetails.PriceInfo> priceInfo) {
        if (priceInfo == null || priceInfo.isEmpty()) {
            return 0;
        }
        double totalFee = priceInfo.stream()
                .filter(price -> "Paid with Freight".equalsIgnoreCase(price.getRatetype()))
                .mapToDouble(freight -> {
                    try {
                        double amount = Double.parseDouble(freight.getAmountusd());
                        if ("Container".equalsIgnoreCase(freight.getMeasuringMethod())) {
                            try {
                                int qty = Integer.parseInt(freight.getQty());
                                if (qty > 0) {
                                    amount = amount / qty;
                                }
                            } catch (NumberFormatException e) {
                                log.info("搜索监控价格计算时数量转换失败，qty:{}", freight.getQty());
                            }
                        }
                        return amount;
                    } catch (NumberFormatException e) {
                        log.info("搜索监控价格计算时金额转换失败，amountusd:{}", freight.getAmountusd());
                        return 0.0;
                    }
                })
                .sum();
        return (int) Math.ceil(totalFee);
    }

    private NotAllowedSnapshotItem pickMainNotAllowed(SearchBucketSnapshot snapshot) {
        if (snapshot == null || snapshot.getNotAllowedItems() == null || snapshot.getNotAllowedItems().isEmpty()) {
            return null;
        }
        return snapshot.getNotAllowedItems().values().stream()
                .max(Comparator.comparing(NotAllowedSnapshotItem::getCount))
                .orElse(null);
    }

    private String msgText(Integer msg) {
        if (msg == null) {
            return "未知";
        }
        switch (msg) {
            case 1001:
                return "spot售罄";
            case 1002:
                return "整船售罄";
            case 1003:
                return "未开舱";
            case 1004:
                return "其他情况";
            default:
                return "未知";
        }
    }

    private String md5(String text) {
        try {
            MessageDigest digest = MessageDigest.getInstance("MD5");
            byte[] bytes = digest.digest(text.getBytes(StandardCharsets.UTF_8));
            StringBuilder builder = new StringBuilder();
            for (byte b : bytes) {
                builder.append(String.format("%02x", b));
            }
            return builder.toString();
        } catch (Exception e) {
            return String.valueOf(text.hashCode());
        }
    }

    private String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    @Data
    private static class SearchMessage {
        private String uid;
        private String polCode;
        private String polMode;
        private String podCode;
        private String podMode;
        private String cntrType;
        private String pol;
        private String pod;
        private Long consumeTime;
    }

    @Data
    private static class SnapshotUpdate {
        private final String redisKey;
        private final String snapshotJson;
        private final SearchBucketSnapshot snapshot;
    }

    @Data
    public static class SearchBucketSnapshot {
        private String uid;
        private String bucketKey;
        private String polCode;
        private String podCode;
        private String polMode;
        private String podMode;
        private String pol;
        private String pod;
        private String cntrType;
        private String etdDate;
        private Map<String, SuccessSnapshotItem> successItems;
        private Map<String, NotAllowedSnapshotItem> notAllowedItems;
        private String lastSearchTime;
    }

    @Data
    public static class SuccessSnapshotItem {
        private String itemKey;
        private Integer price;
        private Integer firstPrice;
        private String firstSeenTime;
        private String vesselRouteKey;
        private String routeCode;
        private String routeFingerprint;
        private String rawDetailJson;
    }

    @Data
    public static class NotAllowedSnapshotItem {
        private Integer msg;
        private String msgText;
        private Integer count;
    }

    @Data
    public static class DashboardSnapshot {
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
        private List<DashboardSuccessItem> successItems;
        private String lastUpdateTime;
    }

    @Data
    public static class DashboardSuccessItem {
        private String itemKey;
        private Integer price;
        private Integer firstPrice;
        private String firstSeenTime;
        private String vesselRouteKey;
        private String routeCode;
    }
}
