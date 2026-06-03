package com.maersk.controller;


import com.alibaba.fastjson.JSONObject;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.*;
import com.maersk.powerJob.PowerJobUtils;
import com.maersk.service.impl.*;
import com.maersk.utils.MyUtils;
import lombok.extern.slf4j.Slf4j;
import org.quartz.*;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import tech.powerjob.client.PowerJobClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;
import tech.powerjob.common.response.ResultDTO;

import javax.annotation.PostConstruct;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@RestController
@Slf4j
public class MyTestController {
    @Autowired
    private RestTemplate restTemplate;

    @Value("${powerjob.worker.server-address}")
    private String serverAddress;

    @Value("${powerjob.worker.app-name}")
    private String appName;

    private PowerJobClient powerJobClient;

    @Autowired
    private JobInfoServiceImpl jobInfoService;
    @Autowired
    private VesselMaerskPolParamServiceImpl vesselMaerskPolParamService;
    @Autowired
    private VesselMaerskPodParamServiceImpl vesselMaerskPodParamService;
    @Autowired
    private Scheduler scheduler;
    @Autowired
    private MaerskOrderDetails2ServiceImpl maerskOrderDetails2Service;
    @Autowired
    @Qualifier("redisTemplate4")
    private RedisTemplate<Object, Object> redisTemplate4;
    @Autowired
    private MonitorJsonServiceImpl monitorJsonService;

    @PostConstruct
    public void init() {
        powerJobClient = new PowerJobClient(Collections.singletonList(serverAddress),appName,"123456");
    }
    private final String adminAddresses = "http://43.157.29.126:8080/xxl-job-admin";

    @GetMapping("/disableJob")
    public Object disableJob() {
        ResultDTO<Void> result = powerJobClient.disableJob(1L);
        return result;
    }
    @GetMapping("/enableJob")
    public Object enableJob() {
        ResultDTO<Void> result = powerJobClient.enableJob(1L);
        return result;
    }



    @GetMapping("/searchLoginJob")
    public Object searchLoginJob(){
        log.info("loginJob method called");
        Map<String,Object>hm=new HashMap<>();
        String basicCommand="cd /root/scripts/jihe-crawler-node/ && node src/crawler/msk/keep_login2.js  --account={username} --password={password} --id={id} --type=search";
        hm.put("basicCommand", basicCommand);
        hm.put("teamId", 74);
        String params = JSONObject.toJSONString(hm);
/*        boolean job = PowerJobUtils.createJob("查询账号登录_74", "74", params, 1L, "6600000", "com.maersk.powerJob.SearchLoginProcessor", null, 0);
        return job;*/
        return null;
    }


    @PostMapping("/addSearchJob")
    public Object addSearchJob(@RequestBody AddSearchJobDTO addSearchJobDTO) {
        Integer week = addSearchJobDTO.getWeek();
        String polMSK = addSearchJobDTO.getPolMSK();
        VesselMaerskPolParam polOne = vesselMaerskPolParamService.getOne(Wrappers.<VesselMaerskPolParam>lambdaQuery()
                .eq(VesselMaerskPolParam::getPolNameEn, polMSK));
        String polCode=polOne.getPolCode();
        String podMSK = addSearchJobDTO.getPodMSK();
        String podCode = vesselMaerskPodParamService.getCode(podMSK);
        String cntrType = addSearchJobDTO.getCntrType();
        String cntrTypeMSK = MyUtils.mapCntrTypeByMSK(cntrType);
        String basicCommand = "cd /root/scripts/jihe-crawler-node && node src/crawler/msk/maersk_query.js --account={account} --password={password} --cargoWeight={cargoWeight} --departure={pol} --destination={pod} --containerType={cntrType} --isNOR=false --maerskServiceMode=CY --id={id} --type=msk --pageSize=1 --day=2024-07-23 --Akamai1={akamai1} --weekOffset={week}";
        Map<String, Object> hm = new HashMap<>();
        basicCommand=basicCommand.replace("{pol}","'"+polMSK+"'").replace("{pod}","'"+podMSK+"'").replace("{cntrType}","'"+cntrTypeMSK+"'").replace("{week}", week.toString());
        hm.put("command", basicCommand);
        hm.put("id",polCode+"_CY_"+podCode+"_CY_"+cntrType+"_"+week);
        String jobParams = JSONObject.toJSONString(hm);
        JobInfo jobWithNamePresent = PowerJobUtils.isJobWithNamePresent("74_" + polCode + "_CY_" + podCode + "_CY_" + cntrType + "_" + week, "74");
        if (jobWithNamePresent!=null){
            return "Job already exists with name: " + jobWithNamePresent.getJobName();
        }else {
            boolean jobSpecify = PowerJobUtils.createJobSpecify("74_" + polCode + "_CY_" + podCode + "_CY_" + cntrType + "_" + week, "74", jobParams, 1L, "3000", "com.maersk.powerJob.SearchProcessor", 0);
            return jobSpecify;
        }
    }
    @PostMapping("/addApiSearchJob")
    public Object addApiSearchJob(@RequestBody AddSearchJobDTO addSearchJobDTO) {
        Integer week = addSearchJobDTO.getWeek();
        String polMSK = addSearchJobDTO.getPolMSK();
        VesselMaerskPolParam polOne = vesselMaerskPolParamService.getOne(Wrappers.<VesselMaerskPolParam>lambdaQuery()
                .eq(VesselMaerskPolParam::getPolNameEn, polMSK));
        String polCode=polOne.getPolCode();
        String podMSK = addSearchJobDTO.getPodMSK();
        String podCode = vesselMaerskPodParamService.getCode(podMSK);
        String cntrType = addSearchJobDTO.getCntrType();
        String cntrTypeMSK = MyUtils.mapCntrTypeByMSK(cntrType);
        String basicCommand = "cd /root/scripts/jihe-crawler-node && node src/crawler/msk/maersk_query.js --account={account} --password={password} --cargoWeight={cargoWeight} --departure={pol} --destination={pod} --containerType={cntrType} --isNOR=false --maerskServiceMode=CY --id={id} --type=msk --pageSize=1 --day=2024-07-23 --quantity={quantity} --weekOffset={week}";
        Map<String, Object> hm = new HashMap<>();
        basicCommand=basicCommand.replace("{pol}","'"+polMSK+"'").replace("{pod}","'"+podMSK+"'").replace("{cntrType}","'"+cntrTypeMSK+"'").replace("{week}", week.toString().replace("{quantity}", addSearchJobDTO.getQuantity().toString()));
        hm.put("command", basicCommand);
        hm.put("id",polCode+"_CY_"+podCode+"_CY_"+cntrType+"_"+week);
        String jobParams = JSONObject.toJSONString(hm);
        JobInfo jobWithNamePresent = PowerJobUtils.isJobWithNamePresent("API_" + polCode + "_CY_" + podCode + "_CY_" + cntrType + "_" + week+"_"+addSearchJobDTO.getQuantity(), "API");
        if (jobWithNamePresent!=null){
            return "Job already exists with name: " + jobWithNamePresent.getJobName();
        }else {
            boolean jobSpecify = PowerJobUtils.createJobSpecify("API_" + polCode + "_CY_" + podCode + "_CY_" + cntrType + "_" + week+"_"+addSearchJobDTO.getQuantity(), "API", jobParams, 1L, "3000", "com.maersk.powerJob.SearchProcessor", 0);
            return jobSpecify;
        }
    }


    @PostMapping("/test2")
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
        String basicKey = pol + "_" + pod + "_" + cntrType + "_" + page + ":";
        List<MaerskPriceDetails> maerskPriceDetails = receiveSearchResult.getResult();

        List<MonitorJson> updateMonitorJsonList = new ArrayList<>();

        // 按日期分组处理数据
        Map<String, List<MaerskPriceDetails>> dateGroupedData = groupDataByDate(maerskPriceDetails);

        for (Map.Entry<String, List<MaerskPriceDetails>> entry : dateGroupedData.entrySet()) {
            String etdDate = entry.getKey();
            List<MaerskPriceDetails> dayDataList = entry.getValue();
            String redisKey = basicKey + etdDate;

            log.info("处理日期: {}, 数据条数: {}", etdDate, dayDataList.size());

            // 处理当天的所有数据
            processDateData(redisKey, dayDataList, etdDate, polCode, podCode, polMode, podMode, cntrType, updateMonitorJsonList);
        }

        // 批量保存更新记录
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
     * 处理某个日期的所有数据 - 复杂更新逻辑
     */
    private void processDateData(String redisKey, List<MaerskPriceDetails> dayDataList, String etdDate,
                               String polCode, String podCode, String polMode, String podMode, String cntrType,
                               List<MonitorJson> updateMonitorJsonList) {

        // 获取当前Redis中的数据
        Map<Object, Object> currentRedisData = redisTemplate4.opsForHash().entries(redisKey);
        Map<String, String> updatedHashData = new HashMap<>();

        // 将当前Redis数据转换为易于处理的格式
        Map<String, String> currentPriceMap = new HashMap<>();  // HashKey -> 价格的映射
        List<String> emptyKeys = new ArrayList<>(); // 存储"无"类型的key

        // 解析当前Redis数据
        for (Map.Entry<Object, Object> entry : currentRedisData.entrySet()) {
            String hashKey = entry.getKey().toString();
            String hashValue = entry.getValue().toString();
            currentPriceMap.put(hashKey, hashValue);

            if (hashKey.startsWith("无")) {
                emptyKeys.add(hashKey);
            }
        }

        // 收集新数据中的SUCCESS船期信息
        List<VesselPriceInfo> newSuccessVessels = new ArrayList<>();
        int notAllowedCount = 0;

        for (MaerskPriceDetails detail : dayDataList) {
            if ("SUCCESS".equals(detail.getStatus())) {
                String vesselInfo = extractVesselInfo(detail);
                Integer price = calculatePrice(detail.getPriceInfo());
                // 每条SUCCESS数据作为一个整体记录
                newSuccessVessels.add(new VesselPriceInfo(vesselInfo, price));
            } else if ("NOT_ALLOWED".equals(detail.getStatus())) {
                notAllowedCount++;
            }
        }

        // 先复制所有现有数据到更新Map中
        for (Map.Entry<Object, Object> entry : currentRedisData.entrySet()) {
            updatedHashData.put(entry.getKey().toString(), entry.getValue().toString());
        }

        // 处理SUCCESS数据
        for (VesselPriceInfo vesselPrice : newSuccessVessels) {
            String vesselInfo = vesselPrice.getVesselInfo();
            Integer newPrice = vesselPrice.getPrice();

            // 如果船期信息为空，跳过处理
            if (vesselInfo == null || vesselInfo.trim().isEmpty()) {
                continue;
            }

            // 检查是否有完全匹配的现有船期（key直接就是船期信息）
            if (currentPriceMap.containsKey(vesselInfo) && !vesselInfo.startsWith("无")) {
                String oldPrice = currentPriceMap.get(vesselInfo);
                if (!newPrice.toString().equals(oldPrice)) {
                    // 更新现有船期的价格
                    updatedHashData.put(vesselInfo, newPrice.toString());
                    createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                                      etdDate, vesselInfo, newPrice, true, redisKey);
                    log.info("更新现有船期价格: {}, 船期: {}, 旧价格: {}, 新价格: {}", redisKey, vesselInfo, oldPrice, newPrice);
                }
            } else {
                // 没有匹配的现有船期，尝试使用"无"类型的key
                if (!emptyKeys.isEmpty()) {
                    String emptyKey = emptyKeys.remove(0); // 使用第一个"无"key
                    String oldValue = updatedHashData.get(emptyKey);
                    // 删除原来的"无"key，添加新的船期key
                    updatedHashData.remove(emptyKey);
                    updatedHashData.put(vesselInfo, newPrice.toString());
                    createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                                      etdDate, vesselInfo, newPrice, true, redisKey);
                    log.info("无 -> 有船期更新: {}, 删除key: {}, 新增key: {}, 价格: {}", redisKey, emptyKey, vesselInfo, newPrice);
                } else {
                    // 新增记录
                    updatedHashData.put(vesselInfo, newPrice.toString());
                    createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                                      etdDate, vesselInfo, newPrice, true, redisKey);
                    log.info("新增船期: {}, key: {}, 价格: {}", redisKey, vesselInfo, newPrice);
                }
            }
        }

        // 找出消失的船期，将其价格置为0
        Set<String> newVesselInfoSet = newSuccessVessels.stream()
            .map(VesselPriceInfo::getVesselInfo)
            .filter(vesselInfo -> vesselInfo != null && !vesselInfo.isEmpty())
            .collect(Collectors.toSet());

        for (Map.Entry<String, String> entry : currentPriceMap.entrySet()) {
            String hashKey = entry.getKey();
            String oldPrice = entry.getValue();

            // 只处理非"无"类型的船期key
            if (!hashKey.startsWith("无") && !newVesselInfoSet.contains(hashKey)) {
                // 这个船期在新数据中消失了，将价格置为0
                if (!"0".equals(oldPrice)) {
                    updatedHashData.put(hashKey, "0");
                    createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                                      etdDate, hashKey, 0, true, redisKey);
                    log.info("船期消失，价格置0: {}, 船期: {}, 旧价格: {}", redisKey, hashKey, oldPrice);
                }
            }
        }

        // 处理NOT_ALLOWED数据 - 根据总数据量调整记录数量
        int totalDataCount = newSuccessVessels.size() + notAllowedCount; // 新数据总量
        int currentTotalCount = updatedHashData.size(); // 当前记录总量

        if (totalDataCount > currentTotalCount) {
            // 需要新增记录，优先新增"无"类型
            int needToAdd = totalDataCount - currentTotalCount;
            for (int i = 0; i < needToAdd; i++) {
                String newEmptyKey = "无" + (emptyKeys.size() + i + 1);
                // 确保key不重复
                int counter = emptyKeys.size() + i + 1;
                while (updatedHashData.containsKey(newEmptyKey)) {
                    counter++;
                    newEmptyKey = "无" + counter;
                }
                updatedHashData.put(newEmptyKey, "0");
                createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                                  etdDate, "无", 0, false, redisKey);
                log.info("新增NOT_ALLOWED记录: {}, key: {}", redisKey, newEmptyKey);
            }
        } else if (totalDataCount < currentTotalCount) {
            // 需要删除多余记录，优先删除"无"类型
            int needToRemove = currentTotalCount - totalDataCount;
            int removedCount = 0;

            // 先删除"无"类型的key
            for (String emptyKey : emptyKeys) {
                if (removedCount >= needToRemove) break;
                updatedHashData.remove(emptyKey);
                log.info("删除多余的NOT_ALLOWED记录: {}, key: {}", redisKey, emptyKey);
                removedCount++;
            }
        }

        log.info("数据总量调整完成: {}, 目标: {}, 实际: {}", redisKey, totalDataCount, updatedHashData.size());

        // 更新Redis
        if (!updatedHashData.isEmpty()) {
            try {
                // 清空现有数据
                if (!currentRedisData.isEmpty()) {
                    redisTemplate4.delete(redisKey);
                }
                // 批量写入更新后的数据
                redisTemplate4.opsForHash().putAll(redisKey, updatedHashData);
                redisTemplate4.expire(redisKey, 24, TimeUnit.HOURS);
                log.info("Redis更新完成: {}, 数据条数: {}", redisKey, updatedHashData.size());
            } catch (Exception e) {
                log.error("Redis操作异常: {}", e.getMessage(), e);
            }
        }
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
     * 创建监控记录
     */
    private void createMonitorRecord(List<MonitorJson> updateList, String polCode, String podCode,
                                   String polMode, String podMode, String cntrType, String etdDate,
                                   String vesselInfo, Integer price, boolean isSuccess, String redisKey) {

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

        if (isSuccess && !"无".equals(vesselInfo)) {
            // 设置船期信息 - 现在vesselInfo是单个船名_航次
            monitorJson.setVesselVovage(vesselInfo.split("/").length > 0 ? vesselInfo.split("/")[0] : null);
            monitorJson.setVesselTwo(vesselInfo.split("/").length > 1 ? vesselInfo.split("/")[1] : null);
            monitorJson.setVesselThree(vesselInfo.split("/").length > 2 ? vesselInfo.split("/")[2] : null);
        }

        // 判断是否为首次记录
        monitorJson.setFirstMoney(isFirstTimePrice(redisKey, vesselInfo, price));

        updateList.add(monitorJson);
    }

        /**
     * 判断是否为首次价格记录 - 基于Redis判断
     */
    private boolean isFirstTimePrice(String redisKey, String vesselInfo, Integer price) {
        try {
            // 价格为0的数据直接返回false
            if (price == null || price == 0) {
                return false;
            }

            // 检查Redis中是否存在该key
            if (!redisTemplate4.hasKey(redisKey)) {
                return true; // Redis中没有该key，首次价格
            }

            // 获取Hash中的数据
            Map<Object, Object> hashData = redisTemplate4.opsForHash().entries(redisKey);
            if (hashData == null || hashData.isEmpty()) {
                return true; // Hash为空，首次价格
            }

            // 检查是否有匹配的船期信息
            if (vesselInfo != null && !vesselInfo.equals("无")) {
                Object existingPrice = hashData.get(vesselInfo);
                if (existingPrice != null) {
                    // 只要key存在（无论价格是什么），都不是首次价格
                    return false;
                }
            }

            return true; // 其他情况视为首次价格
        } catch (Exception e) {
            log.warn("判断首次价格时Redis查询异常: {}", e.getMessage());
            return true; // 异常情况视为首次价格
        }
    }

    /**
     * 船期价格信息包装类
     */
    private static class VesselPriceInfo {
        private String vesselInfo;
        private Integer price;

        public VesselPriceInfo(String vesselInfo, Integer price) {
            this.vesselInfo = vesselInfo;
            this.price = price;
        }

        public String getVesselInfo() {
            return vesselInfo;
        }

        public Integer getPrice() {
            return price;
        }
    }
}
