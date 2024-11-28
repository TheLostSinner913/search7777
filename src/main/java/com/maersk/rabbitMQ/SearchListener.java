package com.maersk.rabbitMQ;

import com.alibaba.fastjson.JSON;
import com.maersk.domain.MonitorParams;
import com.maersk.job.NewCoriIdJob;
import com.maersk.service.impl.MaerskCrawlerResultServiceImpl;
import com.maersk.service.impl.MaerskMonitorSpeedAccountsServiceImpl;
import com.maersk.service.impl.VesselMaerskPodParamServiceImpl;
import com.maersk.service.impl.VesselMaerskPolParamServiceImpl;
import com.maersk.utils.MyUtils;
import com.maersk.utils.WeeklySearchService;
import lombok.extern.slf4j.Slf4j;
import org.quartz.*;
import org.quartz.impl.matchers.GroupMatcher;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.util.List;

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
    private MaerskCrawlerResultServiceImpl maerskCrawlerResultService;
    @Autowired
    private WeeklySearchService weeklySearchService;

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
            String jobName = userId + "_" + polCoded + "_" + podCoded + "_" + cntrTypeByQuanji + "_" + maerskServiceMode + "_" + vesselName;
            String jobGroup = "Speed1";
            boolean jobWithNamePresent = MyUtils.isJobWithNamePresent(scheduler, jobName, jobGroup);
            if (mode == 1) {
                if (jobWithNamePresent) {
                    log.info("定时任务已经存在{}", jobName);
                    //判断频率是否一致
                    boolean jobWithFrequencyPresent = MyUtils.isJobWithFrequencyPresent(scheduler, jobName, jobGroup, String.valueOf(frequency));
                    if (jobWithFrequencyPresent) {
                        log.info("定时任务已经存在,且频率一致{}", jobName);
                        return;
                    } else {
                        //删除
                        JobKey jobKey = JobKey.jobKey(jobName, jobGroup);
                        scheduler.deleteJob(jobKey);
                        //新增
                        log.info("新增任务(修改频率):{}", frequency);
                        createJobDetails(carrier, cntrTypeByQuanji, polCoded, podCoded, maerskServiceMode, userId, frequency, vesselName, maxCount, changeAccountCount, etd, jobGroup);
                    }
                } else {
                    log.info("定时任务不存在,新增任务{}", jobName);
                    createJobDetails(carrier, cntrTypeByQuanji, polCoded, podCoded, maerskServiceMode, userId, frequency, vesselName, maxCount, changeAccountCount, etd, jobGroup);
                    log.info("定时任务添加成功{}", monitorParams.getPol() + "_" + monitorParams.getPod() + "_" + monitorParams.getCntrType() + "_" + maerskServiceMode + "_" + vesselName);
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

    private void createJobDetails(String carrier, String cntrTypeByQuanji, String polCoded, String podCoded, String maerskServiceMode, Integer userId, Integer frequency, String vesselName, Integer maxCount, Integer changeAccountCount, String etd, String jobGroup) throws SchedulerException {
        JobDataMap jobDataMap = new JobDataMap();
        if ("MAERSK".equals(carrier)) {
            String cntrType = MyUtils.mapCntrTypeByMSK(cntrTypeByQuanji);
            String pol = vesselMaerskPolParamService.getPol(polCoded);
            String pod = vesselMaerskPodParamService.getPod(podCoded);
            //String command = "cd /root/scripts/jihe-crawler-node && node cli.js --account={account} --password={password} --cargoWeight=18000 --departure='" + pol + "' --destination='" + pod + "' --containerType='" + cntrType + "' --isNOR=false --maerskServiceMode={CY} --id={id} --type=msk --pageSize=1 --day={day}";
            String command = "cd /root/scripts/jihe-crawler-node && node src/crawler/msk/maersk_query.js --account={account} --password={password} --cargoWeight=18000 --departure='" + pol + "' --destination='" + pod + "' --containerType='" + cntrType + "' --isNOR=false --maerskServiceMode={CY} --id={id} --type=msk --pageSize=1 --day={day} --Akamai1={akamai1} --weekOffset={weekOffset}";
            command = command.replace("{CY}", maerskServiceMode);
            command = command.replace("{day}", etd);
            //String redisFlag = userId + "_" + polCoded + "_" + podCoded + "_" + cntrTypeByQuanji + "_" + maerskServiceMode + "_" + vesselName;
            Integer weekOffSet = weeklySearchService.testWeeklyOfSearch(command,vesselName);
            if (weekOffSet == null) {
                log.warn("缺少week参数,调起失败");
                return;
            }
            command=command.replace("{weekOffset}",weekOffSet.toString());
            jobDataMap.put("maxCount", maxCount);  //单账号24 小时最大调用次数
            jobDataMap.put("changeAccountCount", changeAccountCount);  //到达最大调用次数后切换账号
            jobDataMap.put("userId", userId);
            jobDataMap.put("carrier", carrier);
            jobDataMap.put("command", command);
            jobDataMap.put("pol", polCoded);  //五子码
            jobDataMap.put("pod", podCoded);  //五子码
            jobDataMap.put("cntrType", cntrTypeByQuanji); //这里存储全集的命名方式 便于和历史查询记录关联
            jobDataMap.put("mode", maerskServiceMode);
            jobDataMap.put("pol_pod_cntrType_mode", polCoded + "_" + podCoded + "_" + cntrTypeByQuanji + "_" + maerskServiceMode + "_" + vesselName);
            jobDataMap.put("redis_pol", pol);
            jobDataMap.put("redis_pod", pod);    //maersk命名方式用于存入redis 直接用于下单判断
            jobDataMap.put("redis_cntrType", cntrType);
            jobDataMap.put("vesselName", vesselName);
            JobDetail jobDetail = JobBuilder.newJob(MaerskMonitorMQJob3.class)
                    .withIdentity(userId + "_" + polCoded + "_" + podCoded + "_" + cntrTypeByQuanji + "_" + maerskServiceMode + "_" + vesselName, jobGroup)
                    .usingJobData(jobDataMap)
                    .requestRecovery(true)
                    .build();
            // 用户自定义频率 1-999 s
            SimpleTrigger speedTrigger = TriggerBuilder.newTrigger()
                    .withIdentity(userId + "_" + polCoded + "_" + podCoded + "_" + cntrTypeByQuanji + "_" + maerskServiceMode + "_" + vesselName, jobGroup)
                    .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                            .withIntervalInMilliseconds(frequency)
                            .repeatForever())
                    .build();
            // 调度任务 为定时任务绑定两个触发器
            scheduler.scheduleJob(jobDetail, speedTrigger);
        }
    }

    @RabbitListener(queues = "coriIdQueue")
    public void coridProduct(String message) throws SchedulerException {
        System.out.println("corid生成:"+message);
        String orderId = message.split("_")[0];
        String addOrDel = message.split("_")[1];
        boolean existCorid = isJobWithNamePresent(scheduler, orderId + "_corid", "Maersk2_Corid");
        if (addOrDel.equals("2")){
            scheduler.deleteJob(new JobKey(orderId + "_corid", "Maersk2_Corid"));
            log.info("删除corid定时任务：{}", orderId);
        }
        else{
            if (!existCorid){
                JobDataMap jobDataMapId = new JobDataMap();
                jobDataMapId.put("orderId", orderId);
                JobDetail jobDetailId = JobBuilder.newJob(NewCoriIdJob.class)
                        .withIdentity(orderId + "_corid", "Maersk2_Corid")
                        .usingJobData(jobDataMapId)
                        .requestRecovery(true)
                        .build();
                SimpleTrigger triggerId = TriggerBuilder.newTrigger()
                        .withIdentity(message + "_corid", "Maersk2_Corid")
                        .startNow()
                        .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                                .withIntervalInSeconds(160)
                                .repeatForever())
                        .build();
                scheduler.scheduleJob(jobDetailId, triggerId);
                log.info("新增coriId定时任务：{}", message);
            }
        }

    }
    /**
     * 判断是否有同样的定时任务
     *
     * @return void
     * @author 刘东钦
     * @create 2024/1/2,15:00
     **/
    private static boolean isJobWithNamePresent(Scheduler scheduler, String jobName, String jobGroup) throws SchedulerException {
        // 获取所有任务
        for (String groupName : scheduler.getJobGroupNames()) {
            for (JobKey jobKey : scheduler.getJobKeys(GroupMatcher.jobGroupEquals(groupName))) {
                String name = jobKey.getName();
                String group = jobKey.getGroup();

                // 检查任务名称和组
                if (jobName.equalsIgnoreCase(name) && jobGroup.equalsIgnoreCase(group)) {
                    return true;
                }
            }
        }
        return false;
    }
}
