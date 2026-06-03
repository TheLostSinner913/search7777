package com.maersk.rabbitMQ;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.maersk.domain.*;
import com.maersk.powerJob.PowerJobUtils;
import com.maersk.service.impl.*;
import com.maersk.utils.MyUtils;
import com.maersk.utils.WeeklySearchService;
import lombok.extern.slf4j.Slf4j;
import org.quartz.*;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.mail.MailProperties;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.stereotype.Component;
import org.thymeleaf.context.Context;

import javax.mail.MessagingException;
import javax.mail.internet.MimeMessage;
import java.io.IOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Slf4j
@Component
public class SearchListener {
    @Autowired
    private Scheduler scheduler;
    @Autowired
    private VesselMaerskPolParamServiceImpl vesselMaerskPolParamService;
    @Autowired
    private VesselMaerskPodParamServiceImpl vesselMaerskPodParamService;
    @Autowired
    private MaerskMonitorSpeedAccountsServiceImpl maerskMonitorSpeedAccountsService;
    @Autowired
    @Qualifier("redisTemplate3")
    private RedisTemplate<Object, Object> redisTemplate3;
    @Autowired
    @Qualifier("redisTemplate4")
    private RedisTemplate<Object, Object> redisTemplate4;
    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;
    @Autowired
    private MaerskCrawlerResultServiceImpl maerskCrawlerResultService;
    @Autowired
    private WeeklySearchService weeklySearchService;
    @Autowired
    private JobInfoServiceImpl jobInfoService;
    @Autowired
    private MonitorJsonServiceImpl monitorJsonService;

    @Autowired
    private JavaMailSender mailSender;
    @Autowired
    private MailProperties mailProperties;

    private static final Map<String, List<String>> emailMap = new HashMap<>();

    static {
        emailMap.put("CNTNG", Arrays.asList("zhangws@qdgenson.com", "an.kang@spotallkinds.com"));
        emailMap.put("CNTAO", Arrays.asList("liyan@qdgenson.com", "an.kang@spotallkinds.com"));
        emailMap.put("CNNGB", Arrays.asList("willwang@qdgenson.com", "xueyan@nb-hj.com", "an.kang@spotallkinds.com"));
        emailMap.put("CNSHA", Arrays.asList("1767922465@qq.com", "an.kang@spotallkinds.com"));
        emailMap.put("CNYTN", Arrays.asList("xin.liu@qdgenson.com", "an.kang@spotallkinds.com"));
    }

    // 使用一个线程池来异步处理耗时任务，线程数根据业务负载自行调整
    private final ExecutorService executorService = Executors.newFixedThreadPool(40);

    private final String totalContractReceiveKey = ":totalContractReceive";
    private final String totalContractSuccessKey = ":totalContractSuccess";

    @RabbitListener(queues = "maerskSpeedQueue")
    public void speedSearch(String message) throws SchedulerException {
        List<MonitorParams> monitorParamsList = JSON.parseArray(message, MonitorParams.class);
        for (MonitorParams monitorParams : monitorParamsList) {
            Integer userId = monitorParams.getUserId();
            Integer frequency = monitorParams.getFrequency();
            if (frequency != 500) {
                frequency = frequency * 1000;
            }
            String carrier = monitorParams.getCarrier();
            String cntrTypeByQuanji = monitorParams.getCntrType();
            String maerskServiceMode = monitorParams.getMaerskServiceMode();
            String polCoded = monitorParams.getPol();
            String podCoded = monitorParams.getPod();
            podCoded = MyUtils.inlandPointMappingByPod(podCoded);
            Integer mode = monitorParams.getMode();
            String etd = monitorParams.getEtd();
            etd = etd.split(" ")[0];
            Integer maxCount = monitorParams.getMaxCount();
            Integer changeAccountCount = monitorParams.getChangeAccountCount();
            String vesselName = monitorParams.getVesselName();
            String jobName = userId + "_" + polCoded + "_" + podCoded + "_" + cntrTypeByQuanji + "_" + maerskServiceMode
                    + "_" + vesselName;
            String jobGroup = "Speed1";
            boolean jobWithNamePresent = MyUtils.isJobWithNamePresent(scheduler, jobName, jobGroup);
            if (mode == 1) {
                if (jobWithNamePresent) {
                    log.info("定时任务已经存在{}", jobName);
                    // 判断频率是否一致
                    boolean jobWithFrequencyPresent = MyUtils.isJobWithFrequencyPresent(scheduler, jobName, jobGroup,
                            String.valueOf(frequency));
                    if (jobWithFrequencyPresent) {
                        log.info("定时任务已经存在,且频率一致{}", jobName);
                        return;
                    } else {
                        // 删除
                        JobKey jobKey = JobKey.jobKey(jobName, jobGroup);
                        scheduler.deleteJob(jobKey);
                        // 新增
                        log.info("新增任务(修改频率):{}", frequency);
                        createJobDetails(carrier, cntrTypeByQuanji, polCoded, podCoded, maerskServiceMode, userId,
                                frequency, vesselName, maxCount, changeAccountCount, etd, jobGroup);
                    }
                } else {
                    log.info("定时任务不存在,新增任务{}", jobName);
                    createJobDetails(carrier, cntrTypeByQuanji, polCoded, podCoded, maerskServiceMode, userId,
                            frequency, vesselName, maxCount, changeAccountCount, etd, jobGroup);
                    log.info("定时任务添加成功{}", monitorParams.getPol() + "_" + monitorParams.getPod() + "_"
                            + monitorParams.getCntrType() + "_" + maerskServiceMode + "_" + vesselName);
                }
            } else if (mode == 0) {
                if (jobWithNamePresent) {
                    log.info("删除任务");
                    JobKey jobKey = JobKey.jobKey(jobName, jobGroup);
                    scheduler.deleteJob(jobKey);
                }
            }
        }
    }

    private void createJobDetails(String carrier, String cntrTypeByQuanji, String polCoded, String podCoded,
            String maerskServiceMode, Integer userId, Integer frequency, String vesselName, Integer maxCount,
            Integer changeAccountCount, String etd, String jobGroup) throws SchedulerException {
        JobDataMap jobDataMap = new JobDataMap();
        if ("MAERSK".equals(carrier)) {
            String cntrType = MyUtils.mapCntrTypeByMSK(cntrTypeByQuanji);
            String pol = vesselMaerskPolParamService.getPol(polCoded);
            String pod = vesselMaerskPodParamService.getPod(podCoded);
            // String command = "cd /root/scripts/jihe-crawler-node && node cli.js
            // --account={account} --password={password} --cargoWeight=18000 --departure='"
            // + pol + "' --destination='" + pod + "' --containerType='" + cntrType + "'
            // --isNOR=false --maerskServiceMode={CY} --id={id} --type=msk --pageSize=1
            // --day={day}";
            String command = "cd /root/scripts/jihe-crawler-node && node src/crawler/msk/maersk_query.js --account={account} --password={password} --cargoWeight=18000 --departure='"
                    + pol + "' --destination='" + pod + "' --containerType='" + cntrType
                    + "' --isNOR=false --maerskServiceMode={CY} --id={id} --type=msk --pageSize=1 --day={day} --Akamai1={akamai1} --weekOffset={weekOffset}";
            command = command.replace("{CY}", maerskServiceMode);
            command = command.replace("{day}", etd);
            // String redisFlag = userId + "_" + polCoded + "_" + podCoded + "_" +
            // cntrTypeByQuanji + "_" + maerskServiceMode + "_" + vesselName;
            Integer weekOffSet = weeklySearchService.testWeeklyOfSearch(command, vesselName);
            if (weekOffSet == null) {
                log.warn("缺少week参数,调起失败");
                return;
            }
            command = command.replace("{weekOffset}", weekOffSet.toString());
            jobDataMap.put("maxCount", maxCount); // 单账号24 小时最大调用次数
            jobDataMap.put("changeAccountCount", changeAccountCount); // 到达最大调用次数后切换账号
            jobDataMap.put("userId", userId);
            jobDataMap.put("carrier", carrier);
            jobDataMap.put("command", command);
            jobDataMap.put("pol", polCoded); // 五子码
            jobDataMap.put("pod", podCoded); // 五子码
            jobDataMap.put("cntrType", cntrTypeByQuanji); // 这里存储全集的命名方式 便于和历史查询记录关联
            jobDataMap.put("mode", maerskServiceMode);
            jobDataMap.put("pol_pod_cntrType_mode",
                    polCoded + "_" + podCoded + "_" + cntrTypeByQuanji + "_" + maerskServiceMode + "_" + vesselName);
            jobDataMap.put("redis_pol", pol);
            jobDataMap.put("redis_pod", pod); // maersk命名方式用于存入redis 直接用于下单判断
            jobDataMap.put("redis_cntrType", cntrType);
            jobDataMap.put("vesselName", vesselName);
            JobDetail jobDetail = JobBuilder.newJob(MaerskMonitorMQJob3.class)
                    .withIdentity(userId + "_" + polCoded + "_" + podCoded + "_" + cntrTypeByQuanji + "_"
                            + maerskServiceMode + "_" + vesselName, jobGroup)
                    .usingJobData(jobDataMap)
                    .requestRecovery(true)
                    .build();
            // 用户自定义频率 1-999 s
            SimpleTrigger speedTrigger = TriggerBuilder.newTrigger()
                    .withIdentity(userId + "_" + polCoded + "_" + podCoded + "_" + cntrTypeByQuanji + "_"
                            + maerskServiceMode + "_" + vesselName, jobGroup)
                    .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                            .withIntervalInMilliseconds(frequency)
                            .repeatForever())
                    .build();
            // 调度任务 为定时任务绑定个触发器
            scheduler.scheduleJob(jobDetail, speedTrigger);
        }
    }

    // @RabbitListener(queues = "coriIdQueue")
    public void coridProduct(String message) throws SchedulerException {
        log.info("接收到预制corid消息:{}", message);
        String teamId = message.split("_")[0];
        String orderId = message.split("_")[1];
        String addOrDel = message.split("_")[2];
        JobInfo jobWithNamePresent = PowerJobUtils.isJobWithNamePresent("CoriId_" + teamId + "_" + orderId,
                String.valueOf(teamId));
        if (addOrDel.equals("2") && jobWithNamePresent != null) {
            boolean disable = PowerJobUtils.disableJob(jobWithNamePresent.getId());
            boolean del = PowerJobUtils.deleteJob(jobWithNamePresent.getId());
            jobInfoService.removeById(jobWithNamePresent.getId());
            log.info("删除corid定时任务：{}", orderId);
            log.info("corid订单自动删除任务:{},删除:{}", disable, del);
        }
        if (addOrDel.equals("1") && jobWithNamePresent == null) {
            Map<String, Object> hm = new HashMap<>();
            hm.put("orderId", orderId);
            String params = JSONObject.toJSONString(hm);
            boolean maersk2Corid = PowerJobUtils.createCoriIdJob("CoriId_" + teamId + "_" + orderId, teamId, params, 6L,
                    "com.maersk.powerJob.CoriIdProcessor", 0);
            if (maersk2Corid) {
                log.info("新增coriId定时任务：{}", message);
            } else {
                log.info("新增coriId定时任务失败：{}", message);
            }
        }

    }

    // @RabbitListener(queues = "releaseCoriQueue")
    public void releaseCori(String message) throws IOException, InterruptedException {
        executorService.submit(() -> {
            Integer id = null;
            try {
                log.info("接收到释放cori消息:{}", message);
                LocalDate today = LocalDate.now();
                String todayTotalRelease = today + ":totalReleaseInvoke";
                ReleaseCorid releaseCorid = JSON.parseObject(message, ReleaseCorid.class);
                String command = "cd /root/scripts/jihe-crawler-node && node src/crawler/msk/release.js --id={id} --uid={uid} --account=\"{account}\" --corid=\"{corid}\"";
                id = releaseCorid.getId();
                String account = releaseCorid.getAccount();
                String corid = releaseCorid.getCorid();
                String uid = releaseCorid.getUid();
                command = command.replace("{id}", String.valueOf(id)).replace("{account}", "\"" + account + "\"")
                        .replace("{corid}", "\"" + corid + "\"").replace("{uid}", uid);
                log.info("releaseCorid命令:{}", command);
                redisTemplate3.opsForValue().increment(todayTotalRelease);
                ProcessBuilder processBuilder = new ProcessBuilder("bash", "-c", command);
                Process process = processBuilder.start();
                // 设置超时时间为25秒
                boolean finished = process.waitFor(40, TimeUnit.SECONDS);
                if (!finished) {
                    log.info("{}: Release脚本执行超时失败", id);
                    process.destroy(); // 超时则杀掉进程
                    // 这里可以记录超时失败，或更新数据库状态等
                } else {
                    log.info("Release脚本执行完毕 {}: {}", id, account);
                }
            } catch (Exception e) {
                log.error("执行Release脚本时发生异常, id: {}", id, e);
                // 这里可以做异常处理或记录异常日志
            }
        });
    }

    // V2搜索监控已由 SearchResultMonitorListener 接管 receiveSearchResultQueue。
    // @RabbitListener(queues = "receiveSearchResultQueue")
    public void receiveSearchResult2(String message) {
        executorService.submit(() -> {
            try {
                //log.info("接收查询结果:{}", message);
                ReceiveSearchResult receiveSearchResult = JSON.parseObject(message, ReceiveSearchResult.class);
                String uid = receiveSearchResult.getUid();
                String[] uidParts = uid.split("_");
                String polCode = uidParts[0];
                String polMode = uidParts[1];
                String podCode = uidParts[2];
                String podMode = uidParts[3];
                String cntrType = uidParts[4];
                String pol = receiveSearchResult.getPol();
                String pod = receiveSearchResult.getPod();

                // 处理性能统计
                processPerformanceStats(receiveSearchResult.getConsumeTime());

                // 解析价格数据
                List<MaerskPriceDetails> priceDetails = JSON.parseArray(receiveSearchResult.getResult(),
                        MaerskPriceDetails.class);
                List<MonitorJson> updateMonitorJsonList = new ArrayList<>();

                // 按ETD分组处理数据
                Map<String, List<MaerskPriceDetails>> dateGroupedData = groupDataByDate(priceDetails);

                for (Map.Entry<String, List<MaerskPriceDetails>> entry : dateGroupedData.entrySet()) {
                    String etdDate = entry.getKey();
                    List<MaerskPriceDetails> dayDataList = entry.getValue();
                    String redisKey = pol + "_" + pod + "_" + cntrType + ":" + etdDate;

                    // 统一处理该日期的所有数据
                    processDateData(redisKey, dayDataList, polCode, podCode, polMode, podMode,
                            cntrType, etdDate, updateMonitorJsonList, pol, pod);
                }

                // 处理已消失的船期 - 只处理当前查询涉及的日期
                processRemovedVesselsForDates(priceDetails, pol, pod, cntrType, polCode, podCode,
                        polMode, podMode, updateMonitorJsonList, dateGroupedData.keySet());

                // 批量保存更新记录到数据库
                if (!updateMonitorJsonList.isEmpty()) {
                    monitorJsonService.saveBatch(updateMonitorJsonList);
                    log.info("uid:{}, 批量更新价格数据库成功，共 {} 条记录", uid, updateMonitorJsonList.size());
                } else {
                    //log.info("uid:{}, 此次搜索无价格变动", uid);
                }

            } catch (Exception e) {
                log.error("处理查询结果时发生异常: {}", e.getMessage(), e);
            }
        });
    }

    /**
     * 处理性能统计数据
     */
    private void processPerformanceStats(Long consumeTime) {
        LocalDate today = LocalDate.now();
        String todayTotalKey = today + ":totalSearchReceive";
        String todayTotalConsumeKey = today + ":totalSearchConsume";
        String todayAVGConsumeKey = today + ":avgSearchConsume";

        // 累加返回次数和耗时
        redisTemplate3.opsForValue().increment(todayTotalKey, 1L);
        redisTemplate3.opsForValue().increment(todayTotalConsumeKey, consumeTime);

        // 计算平均耗时
        Long total = Optional.ofNullable((Number) redisTemplate3.opsForValue().get(todayTotalKey))
                .map(Number::longValue).orElse(null);
        Long totalConsume = Optional.ofNullable((Number) redisTemplate3.opsForValue().get(todayTotalConsumeKey))
                .map(Number::longValue).orElse(null);

        if (total != null && totalConsume != null) {
            Long avgConsume = totalConsume / total;
            redisTemplate3.opsForValue().set(todayAVGConsumeKey, avgConsume);
        }
    }

    // @RabbitListener(queues = "contractSearchQueue")
    public void receiveContractSearchResult(String message) {
        log.info("接收到合约查询消息:{}", message);
        LocalDate today = LocalDate.now();
        String totalContractReceive = today + totalContractReceiveKey;
        String totalContractSuccess = today + totalContractSuccessKey;
        ContractResult contractResult = JSON.parseObject(message, ContractResult.class);
        redisTemplate3.opsForValue().increment(totalContractReceive, 1L);
        String id = contractResult.getId();
        String contractNumber = id.split("_")[0];
        String polCode = id.split("_")[1];
        String podCode = id.split("_")[2];
        String cntrType = id.split("_")[3];
        List<DataResult> dataList = contractResult.getData();
        if (dataList != null) {
            redisTemplate3.opsForValue().increment(totalContractSuccess, 1L);
            processAndStoreData(dataList, contractNumber, polCode, podCode, cntrType);
        }
    }

    public void processAndStoreData(List<DataResult> dataList, String contractNumber, String polCode, String podCode,
            String cntrType) {
        String redisKey = "ContractBooking:" + contractNumber + "_" + polCode + "_" + podCode + "_" + cntrType;
        String monitorJsonKey = contractNumber + "_" + polCode + "_" + podCode + "_" + cntrType;

        // 筛选符合条件的据
        List<DataResult> filteredData = dataList.stream()
                .filter(data -> "AVAILABLE".equals(data.getAvailabilityStatus()) &&
                        data.getContractNumber() != null &&
                        data.getOriginDepartureDatetime() != null)
                .sorted(Comparator.comparing(data -> LocalDateTime.parse(data.getOriginDepartureDatetime(),
                        DateTimeFormatter.ISO_DATE_TIME)))
                .collect(Collectors.toList());

        // 准备 MonitorJson 列表
        List<MonitorJson> monitorJsonList = new ArrayList<>();

        for (DataResult data : filteredData) {
            String originDepartureDatetime = data.getOriginDepartureDatetime().split("T")[0]; // 保留日期部分
            String routeScheduleIdSuffix = data.getRouteScheduleId()
                    .substring(data.getRouteScheduleId().lastIndexOf("_") - 1);
            String redisFullKey = redisKey + ":" + originDepartureDatetime;

            // 打印 Redis Key
            log.info("检查 Redis Key 是否存在: {}", redisFullKey);

            // 判断 Redis 中是否存在
            Boolean exists = redisTemplate3.hasKey(redisFullKey);
            if (Boolean.TRUE.equals(exists)) {
                log.info("合约下单:{}已经存在,不重复添加", monitorJsonKey);
                continue;
            }

            // 使用分布式锁避免并发问题
            synchronized (this) {
                exists = redisTemplate3.hasKey(redisFullKey);
                if (Boolean.TRUE.equals(exists)) {
                    log.info("合约下单:{}已经存在(加锁后检查),不重复添加", monitorJsonKey);
                    continue;
                }

                // 存储到 Redis
                redisTemplate3.opsForValue().set(redisFullKey, routeScheduleIdSuffix);
                redisTemplate3.expire(redisFullKey, 2, TimeUnit.MINUTES); // 延长过期时间
                log.info("新增 Redis Key: {}, Value: {}", redisFullKey, routeScheduleIdSuffix);

                // 添加到 MonitorJson 列表
                MonitorJson monitorJson = new MonitorJson();
                monitorJson.setVesselVovage(null);
                monitorJson.setEtd(originDepartureDatetime);
                monitorJson.setPodCode(podCode);
                monitorJson.setPolCode(polCode);
                monitorJson.setPolMode("CY");
                monitorJson.setPodMode("CY");
                monitorJson.setCntrType(cntrType);
                monitorJson.setCarrier("MAERSK");
                monitorJson.setBaseOceanFeeAndCharges(1); // 价格为1代表开仓
                monitorJson.setCreateTime(LocalDateTime.now());
                monitorJson.setPriceOwner(contractNumber);
                monitorJsonList.add(monitorJson);
            }
        }
        monitorJsonService.saveBatch(monitorJsonList);
    }

    private String generateRedisKey(String pol, String pod, String etd) {
        return String.format("%s:%s:%s", pol, pod, etd);
    }

    private void sendEmail(List<String> emails, String title) throws MessagingException {
        for (String email : emails) {
            MimeMessage message = mailSender.createMimeMessage();
            // 使用true表示需要创建一个multipart message
            MimeMessageHelper helper = new MimeMessageHelper(message, true);
            helper.setFrom(mailProperties.getUsername());
            helper.setTo(email);
            // helper.setSubject("CNTNG_THLCH_20GP(2024-06-07):$436");
            helper.setSubject(title);
            // 使用Thymeleaf渲染邮件内容
            Context context = new Context();
            helper.setText(context.toString()); // 第二个参数表示html格式
            mailSender.send(message);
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
            String cntrType, String etdDate, List<MonitorJson> updateMonitorJsonList, String pol, String pod) {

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
                    log.info("DEBUG - 提取船期信息: {}, 计算价格: {}, ETD: {}",
                            vesselInfo, price, etdDate);
                    successVesselMap.put(vesselInfo, price);
                }
            }
        }

        // 如果Redis为空，首次创建
        if (currentData.isEmpty()) {
            createInitialData(redisKey, totalDataCount, successVesselMap, polCode, podCode,
                    polMode, podMode, cntrType, etdDate, updateMonitorJsonList, pol, pod);
        } else {
            // Redis有数据，进行更新
            updateExistingData(redisKey, currentData, successVesselMap, notAllowedCount,
                    polCode, podCode, polMode, podMode, cntrType, etdDate, updateMonitorJsonList, pol, pod);
        }

        // 设置Redis过期时间
        redisTemplate4.expire(redisKey, 3, TimeUnit.MINUTES);
    }

    /**
     * 首次创建数据
     */
    private void createInitialData(String redisKey, int totalDataCount, Map<String, Integer> successVesselMap,
            String polCode, String podCode, String polMode, String podMode,
            String cntrType, String etdDate, List<MonitorJson> updateMonitorJsonList, String pol, String pod) {

        int processedCount = 0;

        // 先处理SUCCESS数据
        for (Map.Entry<String, Integer> entry : successVesselMap.entrySet()) {
            String vesselInfo = entry.getKey();
            Integer price = entry.getValue();

            // 首次创建时，当前价格和最低价格相同：格式为 "当前价格_最低价格"
            String priceWithLowest = price + "_" + price;
            redisTemplate4.opsForHash().put(redisKey, vesselInfo, priceWithLowest);
            createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                    etdDate, vesselInfo, price, true, redisKey, pol, pod); // 首次创建，firstMoney=true

            log.info("首次创建：新增船期: {}, 船期: {}, 价格: {} (格式: 当前_最低)", redisKey, vesselInfo, priceWithLowest);
            processedCount++;
        }

        // 剩余位置用"无"记录填充
        for (int i = processedCount + 1; i <= totalDataCount; i++) {
            String emptyKey = "无" + i;
            // 对于"无"记录，也使用新格式：0_0
            redisTemplate4.opsForHash().put(redisKey, emptyKey, "0_0");
            createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                    etdDate, "无", 0, true, redisKey, pol, pod); // 首次创建，firstMoney=true

            log.info("首次创建：新增无船期: {}, key: {}, 价格: 0_0", redisKey, emptyKey);
        }
    }

    /**
     * 更新现有数据
     */
    private void updateExistingData(String redisKey, Map<Object, Object> currentData,
            Map<String, Integer> successVesselMap, int notAllowedCount,
            String polCode, String podCode, String polMode, String podMode,
            String cntrType, String etdDate, List<MonitorJson> updateMonitorJsonList, String pol, String pod) {

        // 1. 处理SUCCESS数据
        for (Map.Entry<String, Integer> entry : successVesselMap.entrySet()) {
            String vesselInfo = entry.getKey();
            Integer newPrice = entry.getValue();
            String currentPriceStr = (String) currentData.get(vesselInfo);

            if (currentPriceStr != null) {
                // 船期已存在，检查价格变化
                // 解析当前价格格式：当前价格_最低价格
                String[] priceParts = parsePriceFormat(currentPriceStr);
                Integer currentPrice = Integer.parseInt(priceParts[0]);
                Integer lowestPrice = Integer.parseInt(priceParts[1]);

                if (!currentPrice.equals(newPrice)) {
                    // 价格发生变化，更新最低价格逻辑
                    // 只有当新价格非0时才考虑更新最低价格
                    Integer newLowestPrice;
                    if (newPrice > 0) {
                        newLowestPrice = Math.min(lowestPrice, newPrice);
                    } else {
                        // 新价格为0时，保持原有最低价格
                        newLowestPrice = lowestPrice;
                    }
                    String newPriceWithLowest = newPrice + "_" + newLowestPrice;

                    redisTemplate4.opsForHash().put(redisKey, vesselInfo, newPriceWithLowest);
                    createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                            etdDate, vesselInfo, newPrice, false, redisKey, pol, pod); // 价格更新，firstMoney=false
                    log.info("更新船期价格: {}, 船期: {}, 旧价格: {} (当前_最低), 新价格: {} (当前_最低)",
                            redisKey, vesselInfo, currentPriceStr, newPriceWithLowest);
                }
            } else {
                // 新船期，找可替换的记录
                Optional<Map.Entry<Object, Object>> replaceable = currentData.entrySet().stream()
                        .filter(e -> {
                            String key = e.getKey().toString();
                            String value = e.getValue().toString();
                            // 检查是否为"无"记录或价格为0的记录
                            return key.startsWith("无") || isZeroPrice(value);
                        })
                        .findFirst();

                if (replaceable.isPresent()) {
                    String oldKey = replaceable.get().getKey().toString();
                    redisTemplate4.opsForHash().delete(redisKey, oldKey);
                    // 新船期首次创建，当前价格和最低价格相同
                    String priceWithLowest = newPrice + "_" + newPrice;
                    redisTemplate4.opsForHash().put(redisKey, vesselInfo, priceWithLowest);
                    createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                            etdDate, vesselInfo, newPrice, true, redisKey, pol, pod); // 新船期，firstMoney=true
                    log.info("新增船期替换: {}, 旧记录: {}, 新船期: {}, 价格: {} (当前_最低)",
                            redisKey, oldKey, vesselInfo, priceWithLowest);
                }
            }
        }

        // 2. 处理NOT_ALLOWED：将不在SUCCESS中的非"无"记录价格置0
        for (Map.Entry<Object, Object> entry : currentData.entrySet()) {
            String vesselInfo = entry.getKey().toString();
            String currentPrice = entry.getValue().toString();

            if (!vesselInfo.startsWith("无")
                    && !successVesselMap.containsKey(vesselInfo)
                    && !isZeroPrice(currentPrice)) {

                // 价格置0，但保留最低价格记录
                String[] priceParts = parsePriceFormat(currentPrice);
                String newPriceWithLowest = "0_" + priceParts[1]; // 保留历史最低价格

                redisTemplate4.opsForHash().put(redisKey, vesselInfo, newPriceWithLowest);
                createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode, cntrType,
                        etdDate, vesselInfo, 0, false, redisKey, pol, pod); // 价格置0，firstMoney=false
                log.info("船期价格置0: {}, 船期: {}, 旧价格: {} (当前_最低), 新价格: {} (当前_最低)",
                        redisKey, vesselInfo, currentPrice, newPriceWithLowest);
            }
        }
    }

    /**
     * 修改createMonitorRecord方法，直接使用isFirstTime参数
     */
    private void createMonitorRecord(List<MonitorJson> updateList, String polCode, String podCode,
            String polMode, String podMode, String cntrType, String etdDate,
            String vesselInfo, Integer price, boolean isFirstTime, String redisKey, String pol, String pod) {

        MonitorJson monitorJson = new MonitorJson();
        monitorJson.setPolCode(polCode);
        monitorJson.setPodCode(podCode);
        monitorJson.setPolMode(polMode);
        monitorJson.setPodMode(podMode);
        monitorJson.setPol(pol);
        monitorJson.setPod(pod);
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
        Set<String> vesselSet = new LinkedHashSet<>(); // 使用LinkedHashSet保持顺序并去重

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
                    vesselSet.add(vesselInfo); // 使用Set自动去重
                }
            }
            if ("FEO".equals(routeInfo.getMode()) || "FEF".equals(routeInfo.getMode())) {
                String vesselName = routeInfo.getVesselName();
                String voyageNumber = routeInfo.getVoyageNumber();

                if (vesselName != null && !vesselName.trim().isEmpty() &&
                        voyageNumber != null && !voyageNumber.trim().isEmpty()) {

                    // 去掉船名前后空格
                    String cleanVesselName = vesselName.trim();
                    String cleanVoyageNumber = voyageNumber.trim();
                    String vesselInfo = cleanVesselName + "_" + cleanVoyageNumber;
                    vesselSet.add(vesselInfo); // 使用Set自动去重
                }
            }
        }

        String result = String.join("/", vesselSet);
        log.debug("提取船期信息结果: {}", result);
        return result;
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
                        double amount = Double.parseDouble(freight.getAmountusd());
                        String measuringMethod = freight.getMeasuringMethod();

                        // 如果是 Container 类型（忽略大小写），需要除以数量
                        if (measuringMethod != null && "Container".equalsIgnoreCase(measuringMethod)) {
                            try {
                                int qty = Integer.parseInt(freight.getQty());
                                if (qty > 0) {
                                    amount = amount / qty;
                                }
                            } catch (NumberFormatException e) {
                                log.warn("数量转换失败: {}", freight.getQty());
                            }
                        }
                        // 如果是 BillOfLading 或其他类型，直接使用原价格

                        return amount;
                    } catch (NumberFormatException e) {
                        log.warn("价格转换失败: {}", freight.getAmountusd());
                        return 0.0;
                    }
                })
                .sum();

        return (int) Math.ceil(totalFee);
    }

    /**
     * 处理已消失的船期 - 只处理指定日期范围内的数据
     */
    private void processRemovedVesselsForDates(List<MaerskPriceDetails> newDetails, String pol, String pod,
            String cntrType, String polCode, String podCode,
            String polMode, String podMode, List<MonitorJson> updateMonitorJsonList, Set<String> queryDates) {

        // 收集所有新数据的船期信息
        Set<String> newVesselInfos = newDetails.stream()
                .filter(d -> "SUCCESS".equals(d.getStatus()))
                .map(this::extractVesselInfo)
                .filter(v -> v != null && !v.isEmpty())
                .collect(Collectors.toSet());

        // 只处理当前查询涉及的日期
        for (String etdDate : queryDates) {
            String redisKey = pol + "_" + pod + "_" + cntrType + ":" + etdDate;

            // 检查Redis中是否存在该key
            if (!redisTemplate4.hasKey(redisKey)) {
                continue;
            }

            Map<Object, Object> currentData = redisTemplate4.opsForHash().entries(redisKey);

            // 检查每个现有船期
            for (Map.Entry<Object, Object> entry : currentData.entrySet()) {
                String vesselInfo = entry.getKey().toString();
                String currentPrice = entry.getValue().toString();

                // 只处理非"无"类型且在新数据中不存在且价格不为0的船期
                if (!vesselInfo.startsWith("无")
                        && !newVesselInfos.contains(vesselInfo)
                        && !isZeroPrice(currentPrice)) {

                    // 价格置0，但保留最低价格记录
                    String[] priceParts = parsePriceFormat(currentPrice);
                    String newPriceWithLowest = "0_" + priceParts[1]; // 保留历史最低价格

                    redisTemplate4.opsForHash().put(redisKey, vesselInfo, newPriceWithLowest);
                    createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode,
                            cntrType, etdDate, vesselInfo, 0, false, redisKey, pol, pod);
                    log.info("船期消失，价格置0: {}, 船期: {}, 旧价格: {} (当前_最低), 新价格: {} (当前_最低)",
                            redisKey, vesselInfo, currentPrice, newPriceWithLowest);

                }
            }
        }
    }

    /**
     * 处理已消失的船期 - 原方法保留作为备用
     */
    @Deprecated
    private void processRemovedVessels(List<MaerskPriceDetails> newDetails, String pol, String pod,
            String cntrType, String polCode, String podCode,
            String polMode, String podMode, List<MonitorJson> updateMonitorJsonList, String s, String string) {

        // 收集所有新数据的船期信息
        Set<String> newVesselInfos = newDetails.stream()
                .filter(d -> "SUCCESS".equals(d.getStatus()))
                .map(this::extractVesselInfo)
                .filter(v -> v != null && !v.isEmpty())
                .collect(Collectors.toSet());

        String pattern = pol + "_" + pod + "_" + cntrType + ":*";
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
                            && !isZeroPrice(currentPrice)) {

                        // 价格置0，但保留最低价格记录
                        String[] priceParts = parsePriceFormat(currentPrice);
                        String newPriceWithLowest = "0_" + priceParts[1]; // 保留历史最低价格

                        redisTemplate4.opsForHash().put(redisKey, vesselInfo, newPriceWithLowest);
                        createMonitorRecord(updateMonitorJsonList, polCode, podCode, polMode, podMode,
                                cntrType, etdDate, vesselInfo, 0, false, redisKey, pol, pod);
                        log.info("船期消失，价格置0: {}, 船期: {}, 旧价格: {} (当前_最低), 新价格: {} (当前_最低)",
                                redisKey, vesselInfo, currentPrice, newPriceWithLowest);

                    }
                }
            }
        }
    }

    /**
     * 解析价格格式：当前价格_最低价格
     * 兼容旧格式（纯数字）和新格式（数字_数字）
     */
    private String[] parsePriceFormat(String priceStr) {
        if (priceStr == null || priceStr.trim().isEmpty()) {
            return new String[] { "0", "0" };
        }

        if (priceStr.contains("_")) {
            // 新格式：当前价格_最低价格
            String[] parts = priceStr.split("_");
            if (parts.length >= 2) {
                return new String[] { parts[0], parts[1] };
            } else {
                // 格式异常，返回默认值
                return new String[] { parts[0], parts[0] };
            }
        } else {
            // 旧格式：纯数字，当前价格和最低价格相同
            return new String[] { priceStr, priceStr };
        }
    }

    /**
     * 检查价格是否为0（兼容新旧格式）
     */
    private boolean isZeroPrice(String priceStr) {
        if (priceStr == null || priceStr.trim().isEmpty()) {
            return true;
        }

        if (priceStr.contains("_")) {
            // 新格式：检查当前价格是否为0
            String[] parts = priceStr.split("_");
            return parts.length > 0 && "0".equals(parts[0]);
        } else {
            // 旧格式：直接检查
            return "0".equals(priceStr);
        }
    }

}
