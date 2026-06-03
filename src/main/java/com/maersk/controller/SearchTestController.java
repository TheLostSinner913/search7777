package com.maersk.controller;

import com.alibaba.fastjson.JSON;
import com.maersk.domain.MaerskPriceDetails;
import com.maersk.domain.MonitorJson;
import com.maersk.domain.test;
import com.maersk.service.impl.MonitorJsonServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@RestController
@Slf4j
public class SearchTestController {
    @Autowired
    @Qualifier("redisTemplate4")
    private RedisTemplate<Object, Object> redisTemplate4;
    @Autowired
    private MonitorJsonServiceImpl monitorJsonService;
    @PostMapping("/test")
    public void testReceive(@RequestBody test receiveSearchResult){
        String uid = receiveSearchResult.getUid();
        String polCode = uid.split("_")[0];
        String polMode = uid.split("_")[1];
        String podCode = uid.split("_")[2];
        String podMode = uid.split("_")[3];
        String cntrType = uid.split("_")[4];
        String page = uid.split("_")[5];
        String pol = receiveSearchResult.getPol();
        String pod = receiveSearchResult.getPod();
        List<MaerskPriceDetails> maerskPriceDetails = receiveSearchResult.getResult();

        List<MonitorJson> updateMonitorJsonList = new ArrayList<>();

        // 按ETD分组处理数据
        Map<String, List<MaerskPriceDetails>> dateGroupedData = groupDataByDate(maerskPriceDetails);

        for (Map.Entry<String, List<MaerskPriceDetails>> entry : dateGroupedData.entrySet()) {
            String etdDate = entry.getKey();
            List<MaerskPriceDetails> dayDataList = entry.getValue();
            String redisKey = pol + "_" + pod + "_" + cntrType + "_" + page + ":" + etdDate;

            // 统一处理该日期的所有数据
            processDateData(redisKey, dayDataList, polCode, podCode, polMode, podMode, 
                           cntrType, etdDate, updateMonitorJsonList);
        }

        // 处理已消失的船期
        processRemovedVessels(maerskPriceDetails, pol, pod, cntrType, page, polCode, podCode,
                polMode, podMode, updateMonitorJsonList);

        // 批量保存更新记录到数据库
        if (!updateMonitorJsonList.isEmpty()) {
            monitorJsonService.saveBatch(updateMonitorJsonList);
            log.info("uid:{}, 批量更新价格数据库成功，共 {} 条记录", uid, updateMonitorJsonList.size());
        } else {
            log.info("uid:{}, 此次搜索无价格变动", uid);
        }
    }
    /**
     * 按日期分组数据
     */
    private Map<String, List<MaerskPriceDetails>> groupDataByDate(List<MaerskPriceDetails> maerskPriceDetails) {
        Map<String, List<MaerskPriceDetails>> dateGroups = new LinkedHashMap<>();

        for (MaerskPriceDetails detail : maerskPriceDetails) {
            if (detail.getShipInfo() != null && detail.getShipInfo().getFromLocationDate() != null) {
                String fromLocationDate = detail.getShipInfo().getFromLocationDate();
                String etdDate = fromLocationDate.split(" ")[0]; // 只保留年月日

                dateGroups.computeIfAbsent(etdDate, k -> new ArrayList<>()).add(detail);
            }
        }

        return dateGroups;
    }

    /**
     * 统一处理某个日期的所有数据
     */
    private void processDateData(String redisKey, List<MaerskPriceDetails> dayDataList,
                               String polCode, String podCode, String polMode, String podMode,
                               String cntrType, String etdDate, List<MonitorJson> updateMonitorJsonList) {

        // 获取当前Redis数据
        Map<Object, Object> currentData = redisTemplate4.opsForHash().entries(redisKey);
        
        // 统计数据量
        int notAllowedCount = (int) dayDataList.stream()
                .filter(d -> "NOT_ALLOWED".equals(d.getStatus()))
                .count();
        
        int successCount = (int) dayDataList.stream()
                .filter(d -> "SUCCESS".equals(d.getStatus()))
                .count();
        
        int totalDataCount = notAllowedCount + successCount;
        
        // 收集SUCCESS数据的船期信息和价格
        Map<String, Integer> successVesselMap = new HashMap<>();
        for (MaerskPriceDetails detail : dayDataList) {
            if ("SUCCESS".equals(detail.getStatus())) {
                String vesselInfo = extractVesselInfo(detail);
                if (vesselInfo != null && !vesselInfo.trim().isEmpty()) {
                    Integer price = calculatePrice(detail.getPriceInfo());
                    successVesselMap.put(vesselInfo, price);
                }
            }
        }
        
        // 如果Redis为空，首次创建
        if (currentData.isEmpty()) {
            createInitialData(redisKey, totalDataCount, successVesselMap, polCode, podCode,
                             polMode, podMode, cntrType, etdDate, updateMonitorJsonList);
        } else {
            // Redis有数据，进行更新
            updateExistingData(redisKey, currentData, successVesselMap, notAllowedCount,
                              polCode, podCode, polMode, podMode, cntrType, etdDate, updateMonitorJsonList);
        }
        
        // 设置Redis过期时间
        redisTemplate4.expire(redisKey, 24, TimeUnit.HOURS);
    }

    /**
     * 首次创建数据
     */
    private void createInitialData(String redisKey, int totalDataCount, Map<String, Integer> successVesselMap,
                                  String polCode, String podCode, String polMode, String podMode,
                                  String cntrType, String etdDate, List<MonitorJson> updateMonitorJsonList) {
        
        int processedCount = 0;
        
        // 先处理SUCCESS数据
        for (Map.Entry<String, Integer> entry : successVesselMap.entrySet()) {
            String vesselInfo = entry.getKey();
            Integer price = entry.getValue();
            
            redisTemplate4.opsForHash().put(redisKey, vesselInfo, price.toString());
            createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                              etdDate, vesselInfo, price, true, redisKey); // 首次创建，firstMoney=true
            
            log.info("首次创建：新增船期: {}, 船期: {}, 价格: {}", redisKey, vesselInfo, price);
            processedCount++;
        }
        
        // 剩余位置用"无"记录填充
        for (int i = processedCount + 1; i <= totalDataCount; i++) {
            String emptyKey = "无" + i;
            redisTemplate4.opsForHash().put(redisKey, emptyKey, "0");
            createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                              etdDate, "无", 0, true, redisKey); // 首次创建，firstMoney=true
            
            log.info("首次创建：新增无船期: {}, key: {}", redisKey, emptyKey);
        }
    }

    /**
     * 更新现有数据
     */
    private void updateExistingData(String redisKey, Map<Object, Object> currentData,
                                   Map<String, Integer> successVesselMap, int notAllowedCount,
                                   String polCode, String podCode, String polMode, String podMode,
                                   String cntrType, String etdDate, List<MonitorJson> updateMonitorJsonList) {
        
        // 1. 处理SUCCESS数据
        for (Map.Entry<String, Integer> entry : successVesselMap.entrySet()) {
            String vesselInfo = entry.getKey();
            Integer newPrice = entry.getValue();
            String currentPriceStr = (String) currentData.get(vesselInfo);
            
            if (currentPriceStr != null) {
                // 船期已存在，检查价格变化
                Integer currentPrice = Integer.parseInt(currentPriceStr);
                if (!currentPrice.equals(newPrice)) {
                    redisTemplate4.opsForHash().put(redisKey, vesselInfo, newPrice.toString());
                    createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                                      etdDate, vesselInfo, newPrice, false, redisKey); // 价格更新，firstMoney=false
                    log.info("更新船期价格: {}, 船期: {}, 旧价格: {}, 新价格: {}", 
                            redisKey, vesselInfo, currentPrice, newPrice);
                }
            } else {
                // 新船期，找可替换的记录
                Optional<Map.Entry<Object, Object>> replaceable = currentData.entrySet().stream()
                        .filter(e -> {
                            String key = e.getKey().toString();
                            String value = e.getValue().toString();
                            return key.startsWith("无") || "0".equals(value);
                        })
                        .findFirst();
                        
                if (replaceable.isPresent()) {
                    String oldKey = replaceable.get().getKey().toString();
                    redisTemplate4.opsForHash().delete(redisKey, oldKey);
                    redisTemplate4.opsForHash().put(redisKey, vesselInfo, newPrice.toString());
                    createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                                      etdDate, vesselInfo, newPrice, true, redisKey); // 新船期，firstMoney=true
                    log.info("新增船期替换: {}, 旧记录: {}, 新船期: {}, 价格: {}", 
                            redisKey, oldKey, vesselInfo, newPrice);
                }
            }
        }
        
        // 2. 处理NOT_ALLOWED：将不在SUCCESS中的非"无"记录价格置0
        for (Map.Entry<Object, Object> entry : currentData.entrySet()) {
            String vesselInfo = entry.getKey().toString();
            String currentPrice = entry.getValue().toString();
            
            if (!vesselInfo.startsWith("无") 
                && !successVesselMap.containsKey(vesselInfo)
                && !"0".equals(currentPrice)) {
                
                redisTemplate4.opsForHash().put(redisKey, vesselInfo, "0");
                createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                                  etdDate, vesselInfo, 0, false, redisKey); // 价格置0，firstMoney=false
                log.info("船期价格置0: {}, 船期: {}, 旧价格: {}", redisKey, vesselInfo, currentPrice);
            }
        }
    }

    /**
     * 修改createMonitorRecord方法，直接使用isFirstTime参数
     */
    private void createMonitorRecord(List<MonitorJson> updateList, String polCode, String podCode,
                                    String polMode, String podMode, String cntrType, String etdDate,
                                    String vesselInfo, Integer price, boolean isFirstTime, String redisKey) {

        MonitorJson monitorJson = new MonitorJson();
        monitorJson.setPolCode(polCode);
        monitorJson.setPodCode(podCode);
        monitorJson.setPolMode(polMode);
        monitorJson.setPodMode(podMode);
        monitorJson.setCntrType(cntrType);
        monitorJson.setEtd(etdDate);
        monitorJson.setCarrier("MAERSK");
        monitorJson.setBaseOceanFeeAndCharges(price);
        monitorJson.setCreateTime(LocalDateTime.now());

        // 修改vessel字段设置逻辑：只要不是"无"记录就设置vessel信息
        if (!"无".equals(vesselInfo) && vesselInfo != null && !vesselInfo.trim().isEmpty()) {
            // 设置船期信息 - 只要有实际的船期信息就设置，不管是首次还是更新
            if (vesselInfo.contains("/")) {
                String[] vesselParts = vesselInfo.split("/");
                monitorJson.setVesselVovage(vesselParts.length > 0 ? vesselParts[0] : null);
                monitorJson.setVesselTwo(vesselParts.length > 1 ? vesselParts[1] : null);
                monitorJson.setVesselThree(vesselParts.length > 2 ? vesselParts[2] : null);
            } else {
                monitorJson.setVesselVovage(vesselInfo);
            }
        }
        // 如果是"无"记录，vessel字段保持null

        // firstMoney的判断保持不变：只有价格>0的首次记录才设为true
        monitorJson.setFirstMoney(isFirstTime && price != null && price > 0);

        updateList.add(monitorJson);
    }

    /**
     * 提取船期信息 - 获取所有MVS模式的船名_航次，用"/"连接
     */
    private String extractVesselInfo(MaerskPriceDetails detail) {
        List<String> vesselList = new ArrayList<>();

        if (detail.getShipInfo() == null || detail.getShipInfo().getRouteScheduleInfo() == null) {
            return "";
        }

        for (MaerskPriceDetails.ShipInfo.RouteScheduleInfo routeInfo : detail.getShipInfo().getRouteScheduleInfo()) {
            if (routeInfo == null) {
                continue;
            }

            // 只处理MVS模式的路段
            if ("MVS".equals(routeInfo.getMode())) {
                String vesselName = routeInfo.getVesselName();
                String voyageNumber = routeInfo.getVoyageNumber();

                if (vesselName != null && !vesselName.trim().isEmpty() &&
                        voyageNumber != null && !voyageNumber.trim().isEmpty()) {

                    // 去掉船名前后空格
                    String cleanVesselName = vesselName.trim();
                    String cleanVoyageNumber = voyageNumber.trim();
                    String vesselInfo = cleanVesselName + "_" + cleanVoyageNumber;
                    vesselList.add(vesselInfo);
                }
            }
        }

        return String.join("/", vesselList);
    }

    /**
     * 计算价格 - 提取"Paid with Freight"类型的价格
     */
    private Integer calculatePrice(List<MaerskPriceDetails.PriceInfo> priceInfo) {
        if (priceInfo == null || priceInfo.isEmpty()) {
            return 0;
        }

        double totalFee = priceInfo.stream()
                .filter(price -> "Paid with Freight".equalsIgnoreCase(price.getRatetype()))
                .mapToDouble(freight -> {
                    try {
                        return Double.parseDouble(freight.getAmountusd());
                    } catch (NumberFormatException e) {
                        log.warn("价格转换失败: {}", freight.getAmountusd());
                        return 0.0;
                    }
                })
                .sum();

        return (int) Math.ceil(totalFee);
    }

    /**
     * 处理已消失的船期
     */
    private void processRemovedVessels(List<MaerskPriceDetails> newDetails, String pol, String pod,
                                       String cntrType, String page, String polCode, String podCode,
                                       String polMode, String podMode, List<MonitorJson> updateMonitorJsonList) {

        // 收集所有新数据的船期信息
        Set<String> newVesselInfos = newDetails.stream()
                .filter(d -> "SUCCESS".equals(d.getStatus()))
                .map(this::extractVesselInfo)
                .filter(v -> v != null && !v.isEmpty())
                .collect(Collectors.toSet());

        String pattern = pol + "_" + pod + "_" + cntrType + "_" + page + ":*";
        Set<Object> redisKeys = redisTemplate4.keys(pattern);

        if (redisKeys != null) {
            for (Object key : redisKeys) {
                String redisKey = key.toString();
                String etdDate = redisKey.substring(redisKey.lastIndexOf(":") + 1);
                Map<Object, Object> currentData = redisTemplate4.opsForHash().entries(redisKey);

                // 检查每个现有船期
                for (Map.Entry<Object, Object> entry : currentData.entrySet()) {
                    String vesselInfo = entry.getKey().toString();
                    String currentPrice = entry.getValue().toString();

                    // 只处理非"无"类型且在新数据中不存在且价格不为0的船期
                    if (!vesselInfo.startsWith("无")
                            && !newVesselInfos.contains(vesselInfo)
                            && !"0".equals(currentPrice)) {

                        redisTemplate4.opsForHash().put(redisKey, vesselInfo, "0");
                        createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode,
                                cntrType, etdDate, vesselInfo, 0, false, redisKey);
                        log.info("船期消失，价格置0: {}, 船期: {}, 旧价格: {}",
                                redisKey, vesselInfo, currentPrice);
                    }
                }
            }
        }
    }
}
