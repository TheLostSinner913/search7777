package com.maersk.rabbitMQ;

import com.alibaba.fastjson.JSONObject;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.CarrierSearchMax;
import com.maersk.domain.JobInfo;
import com.maersk.domain.MaerskMonitorMain;
import com.maersk.domain.MaerskTeamOrders2;
import com.maersk.powerJob.PowerJobUtils;
import com.maersk.service.impl.*;
import com.maersk.utils.MyUtils;
import com.maersk.utils.WeeklySearchService;
import com.maersk.utils.WeeklySearchService2;
import lombok.extern.slf4j.Slf4j;
import org.quartz.*;
import org.quartz.impl.matchers.GroupMatcher;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Component
@Slf4j
@EnableAsync
public class SearchListener2 {
    @Autowired
    private Scheduler scheduler;
    @Autowired
    private MaerskTeamOrders2ServiceImpl maerskTeamOrders2Service;
    @Autowired
    private CarrierSearchMaxServiceImpl carrierSearchMaxService;
    @Autowired
    private VesselMaerskPolParamServiceImpl vesselMaerskPolParamService;
    @Autowired
    private VesselMaerskPodParamServiceImpl vesselMaerskPodParamService;
    @Autowired
    private WeeklySearchService weeklySearchService;
    @Autowired
    private WeeklySearchService2 weeklySearchServiceV2;
    @Autowired
    private MaerskMonitorMainServiceImpl maerskMonitorMainService;
    @Autowired
    private JobInfoServiceImpl jobInfoService;



    @RabbitListener(queues = "maerskSpeedQueue2")
    public void speedSearch2(String message) throws SchedulerException {
        log.info("speedQueue2接收到消息：{}", message);
        String orderId = message.split("_")[0];
        String mainId = message.split("_")[1];
        MaerskTeamOrders2 maerskTeamOrder = maerskTeamOrders2Service.getById(orderId);
        Integer teamId = maerskTeamOrder.getTeamId();
        String polCode = maerskTeamOrder.getPolCode();
        String polMode = maerskTeamOrder.getPolMode();
        String podCode = maerskTeamOrder.getPodCode();
        String podMode = maerskTeamOrder.getPodMode();
        String pol = maerskTeamOrder.getPol();
        String pod = maerskTeamOrder.getPod();
        String frequencyStr = maerskTeamOrder.getFrequency();
        if (frequencyStr == null) {
            log.warn("频率为空,不做处理");
            return;
        }
        float frequencyFloat = Float.parseFloat(frequencyStr);
        int frequencyMillis = (int) (frequencyFloat * 1000);
        String cntrType = maerskTeamOrder.getCntrType();
        String cntrTypeByMSK = MyUtils.mapCntrTypeByMSK(cntrType);
        String vesselVoyage = maerskTeamOrder.getVesselVoyage();
        String etd = maerskTeamOrder.getEtd();
        Boolean speedButton = maerskTeamOrder.getSpeedButton();
        Map<String, Object> mapping = MyUtils.polPodMapping(polCode + "_" + podCode, cntrTypeByMSK, podMode);
        String basicKey = (String) mapping.get("basicKey");
        vesselVoyage = vesselVoyage.replace("_", "/");
        String polMSK = vesselMaerskPolParamService.getPol(polCode);
        String podMSK = vesselMaerskPodParamService.getPod(podCode);
        String command = "cd /root/scripts/jihe-crawler-node && node src/crawler/msk/maersk_query.js --account={account} --password={password} --cargoWeight={cargoWeight} --departure='" + polMSK + "' --destination='" + podMSK + "' --containerType='" + cntrTypeByMSK + "' --isNOR=false --maerskServiceMode={CY} --id={id} --type=msk --pageSize=1 --day={day} --Akamai1={akamai1} --weekOffset={weekOffset}";
        command = command.replace("{CY}", podMode).replace("{day}", etd);
        //随机取2000-25000之间的整数替换cargoWeight
        int cargoWeight = (int) (Math.random() * 23000 + 2000);
        String commandWeekTest = command.replace("{cargoWeight}", String.valueOf(cargoWeight));
        Integer weekOffSet = weeklySearchService.testWeeklyOfSearch(commandWeekTest, vesselVoyage);
        if (weekOffSet == null) {
            log.warn("缺少week参数,调起失败");
            maerskTeamOrder.setSpeedButton(false);
            maerskTeamOrder.setUpdateTime(LocalDateTime.now());
            maerskTeamOrders2Service.updateById(maerskTeamOrder);
            return;
        } else {
            command = command.replace("{weekOffset}", weekOffSet.toString());
            //maerskMonitorMainService.update(Wrappers.<MaerskMonitorMain>lambdaUpdate().set(MaerskMonitorMain::getSpeedButton, true).eq(MaerskMonitorMain::getId, mainId));
        }
        //String jobName = teamId + "_" + basicKey + "_" + vesselVoyage;
        String jobName = teamId + "_" + polCode + "_" + polMode + "_" + podCode + "_" + podMode + "_" + cntrType + "_" + weekOffSet;
        String jobGroup = "Maersk" + "_" + teamId;
        boolean jobWithNamePresent = MyUtils.isJobWithNamePresent(scheduler, jobName, jobGroup);
        if (speedButton) {
            //开启极速模式
            if (!jobWithNamePresent) {
                //不存在直接跳过
                log.info("定时任务不存在,直接新增{}", jobName);
                //jobService.createSpeedJob(polCode, polMSK, polMode, podCode, podMSK, podMode, cntrTypeByMSK, teamId, jobName, jobGroup, frequencyMillis, command, cntrType, mainId, weekOffSet);
                createSpeedJob(polCode, polMSK, polMode, podCode, podMSK, podMode, cntrTypeByMSK, teamId, jobName, jobGroup, frequencyMillis, command, cntrType, mainId, weekOffSet);
                log.info("新增任务:{},频率:{}", jobName, frequencyStr);
            } else {
                //判断频率是否一致
                boolean jobWithFrequencyPresent = MyUtils.isJobWithFrequencyPresent(scheduler, jobName, jobGroup, String.valueOf(frequencyMillis));
                if (jobWithFrequencyPresent) {
                    log.info("定时任务已经存在,且频率一致{},不做处理", jobName);
                    return;
                } else {
                    //删除老的极速,开启新的
                    //删除
                    JobKey jobKey = JobKey.jobKey(jobName, jobGroup);
                    scheduler.deleteJob(jobKey);
                    //jobService.createSpeedJob(polCode, polMSK, polMode, podCode, podMSK, podMode, cntrTypeByMSK, teamId, jobName, jobGroup, frequencyMillis, command, cntrType, mainId, weekOffSet);
                    createSpeedJob(polCode, polMSK, polMode, podCode, podMSK, podMode, cntrTypeByMSK, teamId, jobName, jobGroup, frequencyMillis, command, cntrType, mainId, weekOffSet);
                    log.info("修改频率:{},频率:{}", jobName, frequencyStr);
                }
            }

        } else {
            //关闭极速模式
            if (!jobWithNamePresent) {
                //不存在直接跳过
                log.info("定时任务不存在,直接跳过{},不做处理", jobName);
                return;
            } else {
                //关闭极速模式
                JobKey jobKey = JobKey.jobKey(jobName, jobGroup);
                scheduler.deleteJob(jobKey);
                log.info("删除极速任务{}", jobName);
            }
        }
    }

    private void createSpeedJob(String polCode, String polMSK, String polMode, String podCode, String podMSK, String podMode, String cntrTypeByMSK, Integer teamId, String jobName, String jobGroup, int frequencyMillis, String command, String cntrType, String mainId, Integer weekOffSet) {
        Integer max = null;
        CarrierSearchMax maersk = carrierSearchMaxService.getOne(Wrappers.<CarrierSearchMax>lambdaQuery().eq(CarrierSearchMax::getTeamId, teamId).eq(CarrierSearchMax::getCarrier, "Maersk"));
        if (maersk == null) {
            max = 200;
        } else {
            max = maersk.getMax();
        }
        //vesselVoyage=vesselVoyage.replace("_","/");
        //String command = "cd /root/scripts/jihe-crawler-node && node src/crawler/msk/maersk_query.js --account={account} --password={password} --cargoWeight=18000 --departure='" + polMSK + "' --destination='" + podMSK + "' --containerType='" + cntrTypeByMSK + "' --isNOR=false --maerskServiceMode={CY} --id={id} --type=msk --pageSize=1 --day={day} --Akamai1={akamai1} --weekOffset={weekOffset}";
        //command = command.replace("{CY}", podMode).replace("{day}", etd);
        command = command.replace("{weekOffset}", weekOffSet.toString());
        JobDataMap jobDataMap = new JobDataMap();
        jobDataMap.put("maxCount", max);
        jobDataMap.put("teamId", teamId);
        jobDataMap.put("command", command);
        jobDataMap.put("polCode", polCode);
        jobDataMap.put("podCode", podCode);
        jobDataMap.put("polMode", polMode);
        jobDataMap.put("podMode", podMode);
        jobDataMap.put("polMSK", polMSK);
        jobDataMap.put("podMSK", podMSK);
        jobDataMap.put("cntrType", cntrType);
        jobDataMap.put("cntrTypeByMSK", cntrTypeByMSK);
        jobDataMap.put("id", polCode + "_" + polMode + "_" + podCode + "_" + podMode + "_" + cntrType + "_" + weekOffSet);
        jobDataMap.put("mainId", mainId);
        JobDetail jobDetail = JobBuilder.newJob(MaerskSpeedSearchJob2.class)
                .withIdentity(jobName, jobGroup)
                .usingJobData(jobDataMap)
                .requestRecovery(true)
                .build();
        // 用户自定义频率 1-999 s
        SimpleTrigger speedTrigger = TriggerBuilder.newTrigger()
                .withIdentity(jobName, jobGroup)
                .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                        .withIntervalInMilliseconds(frequencyMillis)
                        .repeatForever())
                .build();
        // 调度任务 为定时任务绑定两个触发器
        try {
            scheduler.scheduleJob(jobDetail, speedTrigger);
        } catch (SchedulerException e) {
            throw new RuntimeException(e);
        }
    }
    private void createSpeedPowerJob(String polCode, String polMSK, String polMode, String podCode, String podMSK, String podMode, String cntrTypeByMSK, Integer teamId, String jobName, String jobGroup, int frequencyMillis, String command, String cntrType, String mainId, Integer weekOffSet) {
        Integer max = null;
        CarrierSearchMax maersk = carrierSearchMaxService.getOne(Wrappers.<CarrierSearchMax>lambdaQuery().eq(CarrierSearchMax::getTeamId, teamId).eq(CarrierSearchMax::getCarrier, "Maersk"));
        if (maersk == null) {
            max = 200;
        } else {
            max = maersk.getMax();
        }
        command = command.replace("{weekOffset}", weekOffSet.toString());
        Map<String,Object>hm=new HashMap<>();
        hm.put("maxCount", max);
        hm.put("teamId", teamId);
        hm.put("command", command);
        hm.put("polCode", polCode);
        hm.put("podCode", podCode);
        hm.put("polMode", polMode);
        hm.put("podMode", podMode);
        hm.put("polMSK", polMSK);
        hm.put("podMSK", podMSK);
        hm.put("cntrType", cntrType);
        hm.put("cntrTypeByMSK", cntrTypeByMSK);
        hm.put("id", polCode + "_" + polMode + "_" + podCode + "_" + podMode + "_" + cntrType + "_" + weekOffSet);
        hm.put("mainId", mainId);
        String params = JSONObject.toJSONString(hm);
        boolean job = PowerJobUtils.createJob(jobName, teamId.toString(), params, 1L, frequencyMillis + "", "com.maersk.powerJob.SearchProcessor", 1000L, 0);
        if (job) {
            log.info("创建查询任务成功:{}", jobName);
        } else {
            log.error("创建查询任务失败:{}", jobName);
        }
    }
    @RabbitListener(queues = "openOrCloseMonitorQueue")
    public void delMonitor(String message) throws SchedulerException {
        log.info("openOrCloseMonitorQueue接收到消息：{}", message);
        // 创建一个新的线程池
        ExecutorService executorService = Executors.newCachedThreadPool();
        executorService.submit(() -> {
            String[] messageParts = message.split("_");
            String teamId = messageParts[0];
            String mainId = messageParts[1];
            String openOrClose = messageParts[2];
            if ("delete".equals(openOrClose)) {
                String jobGroup = "Maersk" + "_" + teamId;
                String jobNameStart = messageParts[3];
                String jobName0=jobNameStart+"_0";
                String jobName2=jobNameStart+"_2";
                String jobName4=jobNameStart+"_4";
                JobInfo jobWithNamePresent0 = PowerJobUtils.isJobWithNamePresent(jobName0, teamId);
                JobInfo jobWithNamePresent2 = PowerJobUtils.isJobWithNamePresent(jobName2, teamId);
                JobInfo jobWithNamePresent4 = PowerJobUtils.isJobWithNamePresent(jobName4, teamId);
                //boolean jobWithNamePresent0 = MyUtils.isJobWithNamePresent(scheduler, jobName0, jobGroup);
                //boolean jobWithNamePresent2 = MyUtils.isJobWithNamePresent(scheduler, jobName2, jobGroup);
                //boolean jobWithNamePresent4 = MyUtils.isJobWithNamePresent(scheduler, jobName4, jobGroup);
                if (jobWithNamePresent0!=null) {
/*                    JobKey jobKey0 = JobKey.jobKey(jobName0, jobGroup);
                    try {
                        scheduler.deleteJob(jobKey0);
                    } catch (SchedulerException e) {
                        throw new RuntimeException(e);
                    }
                    log.info("删除任务{}", jobName0);*/
                    boolean b = PowerJobUtils.deleteJob(jobWithNamePresent0.getId());
                    if (b) {
                        log.info("删除任务成功{}", jobName0);
                    }else{
                        log.error("删除任务失败{}", jobName0);
                    }
                }
                if (jobWithNamePresent2!=null) {
/*                    JobKey jobKey2 = JobKey.jobKey(jobName2, jobGroup);
                    try {
                        scheduler.deleteJob(jobKey2);
                    } catch (SchedulerException e) {
                        throw new RuntimeException(e);
                    }
                    log.info("删除任务{}", jobName2);*/
                    boolean b = PowerJobUtils.deleteJob(jobWithNamePresent2.getId());
                    if (b) {
                        log.info("删除任务成功{}", jobName2);
                    }else{
                        log.error("删除任务失败{}", jobName2);
                    }
                }
                if (jobWithNamePresent4!=null) {
/*                    JobKey jobKey4 = JobKey.jobKey(jobName4, jobGroup);
                    try {
                        scheduler.deleteJob(jobKey4);
                    } catch (SchedulerException e) {
                        throw new RuntimeException(e);
                    }
                    log.info("删除任务{}", jobName4);*/
                    boolean b = PowerJobUtils.deleteJob(jobWithNamePresent4.getId());
                    if (b) {
                        log.info("删除任务成功{}", jobName4);
                    }else{
                        log.error("删除任务失败{}", jobName4);
                    }
                }
                //maerskMonitorMainService.remove(Wrappers.<MaerskMonitorMain>lambdaUpdate().set(MaerskMonitorMain::getSpeedButton, false).eq(MaerskMonitorMain::getId, mainId));
                //maerskMonitorDetailsService.remove(Wrappers.<MaerskMonitorDetails>lambdaQuery().eq(MaerskMonitorDetails::getMainId, mainId));
                return;
            }
            String frequencyStr = messageParts[3];
            String etdBegin = messageParts.length > 4 ? messageParts[4] : null;
            String etdEnd = messageParts.length > 5 ? messageParts[5] : null;
            float frequencyFloat = 0.0f;
            if (frequencyStr != null && !frequencyStr.equals("null") && !frequencyStr.isEmpty()) {
                frequencyFloat = Float.parseFloat(frequencyStr);
            }
            int frequencyMillis = (int) (frequencyFloat * 1000);
            String jobGroup = "Maersk" + "_" + teamId;
            if ("all".equals(mainId)) {
                log.info("全体修改代码");
                List<JobKey> jobKeys = null;
                try {
                    jobKeys = new ArrayList<>(scheduler.getJobKeys(GroupMatcher.jobGroupEquals(jobGroup)));
                } catch (SchedulerException e) {
                    throw new RuntimeException(e);
                }
                for (JobKey jobKey : jobKeys) {
                    if ("false".equals(openOrClose)) {
                        try {
                            scheduler.deleteJob(jobKey);
                        } catch (SchedulerException e) {
                            throw new RuntimeException(e);
                        }
                        log.info("定时任务删除成功{}", jobKey.getName());
                    } else if ("true".equals(openOrClose)) {
                        // todo 这里需要根据具体业务逻辑重新创建任务
                        log.info("新增任务:{}", jobKey.getName());
                    } else {
                        Trigger oldTrigger = null;
                        try {
                            oldTrigger = scheduler.getTrigger(TriggerKey.triggerKey(jobKey.getName(), jobGroup));
                        } catch (SchedulerException e) {
                            throw new RuntimeException(e);
                        }
                        if (oldTrigger != null) {
                            Trigger newTrigger = TriggerBuilder.newTrigger()
                                    .withIdentity(oldTrigger.getKey())
                                    .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                                            .withIntervalInMilliseconds(frequencyMillis)
                                            .repeatForever())
                                    .build();
                            try {
                                scheduler.rescheduleJob(oldTrigger.getKey(), newTrigger);
                            } catch (SchedulerException e) {
                                throw new RuntimeException(e);
                            }
                            log.info("修改任务频率成功: {}", jobKey.getName());
                        } else {
                            log.warn("未找到任务: {}", jobKey.getName());
                        }
                    }
                }
                return;
            }
            MaerskMonitorMain byId = maerskMonitorMainService.getById(mainId);
            String polCode = byId.getPolCode();
            String podCode = byId.getPodCode();
            String cntrType = byId.getCntrType();
            String polMode = byId.getPolMode();
            String podMode = byId.getPodMode();
            String cntrTypeByMSK = MyUtils.mapCntrTypeByMSK(cntrType);
            String polMSK = vesselMaerskPolParamService.getPol(polCode);
            String podMSK = vesselMaerskPodParamService.getPod(podCode);
            String name = teamId + "_" + polCode + "_" + polMode + "_" + podCode + "_" + podMode + "_" + cntrType + "_";
            JobKey jobKey0 = JobKey.jobKey(name + 0, jobGroup);
            JobKey jobKey2 = JobKey.jobKey(name + 2, jobGroup);
            JobKey jobKey4 = JobKey.jobKey(name + 4, jobGroup);
            JobInfo jobWithNamePresent0 = PowerJobUtils.isJobWithNamePresent(name+0, teamId);
            JobInfo jobWithNamePresent2 = PowerJobUtils.isJobWithNamePresent(name+2, teamId);
            JobInfo jobWithNamePresent4 = PowerJobUtils.isJobWithNamePresent(name+4, teamId);
            //boolean jobWithNamePresent0 = MyUtils.isJobWithNamePresent(scheduler, name + 0, jobGroup);
            //boolean jobWithNamePresent2 = MyUtils.isJobWithNamePresent(scheduler, name + 2, jobGroup);
            //boolean jobWithNamePresent4 = MyUtils.isJobWithNamePresent(scheduler, name + 4, jobGroup);
            if ("false".equals(openOrClose)) {
                if (jobWithNamePresent0!=null) {
/*                    try {
                        scheduler.deleteJob(jobKey0);
                    } catch (SchedulerException e) {
                        throw new RuntimeException(e);
                    }
                    log.info("定时任务删除成功{}", jobKey0.getName());*/
                    boolean b = PowerJobUtils.deleteJob(jobWithNamePresent0.getId());
                    if (b) {
                        log.info("删除任务成功{}", name+0);
                    }else{
                        log.error("删除任务失败{}", name+0);
                    }
                }
                if (jobWithNamePresent2!=null) {
/*                    try {
                        scheduler.deleteJob(jobKey2);
                    } catch (SchedulerException e) {
                        throw new RuntimeException(e);
                    }
                    log.info("定时任务删除成功{}", jobKey2.getName());*/
                    boolean b = PowerJobUtils.deleteJob(jobWithNamePresent2.getId());
                    if (b) {
                        log.info("删除任务成功{}", name+2);
                    }else{
                        log.error("删除任务失败{}", name+2);
                    }
                }
                if (jobWithNamePresent4!=null) {
/*                    try {
                        scheduler.deleteJob(jobKey4);
                    } catch (SchedulerException e) {
                        throw new RuntimeException(e);
                    }
                    log.info("定时任务删除成功{}", jobKey4.getName());*/
                    boolean b = PowerJobUtils.deleteJob(jobWithNamePresent0.getId());
                    if (b) {
                        log.info("删除任务成功{}", name+4);
                    }else{
                        log.error("删除任务失败{}", name+4);
                    }
                }
                //maerskMonitorMainService.update(Wrappers.<MaerskMonitorMain>lambdaUpdate().set(MaerskMonitorMain::getSpeedButton, false).eq(MaerskMonitorMain::getId, mainId));
                //maerskMonitorDetailsService.remove(Wrappers.<MaerskMonitorDetails>lambdaQuery().eq(MaerskMonitorDetails::getMainId, mainId));
            } else if ("true".equals(openOrClose)) {
                String command = "cd /root/scripts/jihe-crawler-node && node src/crawler/msk/maersk_query.js --account={account} --password={password} --cargoWeight={cargoWeight} --departure='" + polMSK + "' --destination='" + podMSK + "' --containerType='" + cntrTypeByMSK + "' --isNOR=false --maerskServiceMode={CY} --id={id} --type=msk --pageSize=1 --day={day} --Akamai1={akamai1} --weekOffset={weekOffset}";
                command = command.replace("{CY}", podMode).replace("{day}", "2024-07-23");
                int cargoWeight = (int) (Math.random() * 23000 + 2000);
                String commandWeekTest = command.replace("{cargoWeight}", String.valueOf(cargoWeight));
                Boolean week0 = weeklySearchServiceV2.testWeeklyOfSearch(commandWeekTest.replace("{weekOffset}", "0"), etdBegin, etdEnd, 0);
                log.info("name:{},week0:{}",name,week0);
                Boolean week2 = weeklySearchServiceV2.testWeeklyOfSearch(commandWeekTest.replace("{weekOffset}", "2"), etdBegin, etdEnd, 2);
                log.info("name:{},week2:{}",name,week2);
                Boolean week4 = weeklySearchServiceV2.testWeeklyOfSearch(commandWeekTest.replace("{weekOffset}", "4"), etdBegin, etdEnd, 4);
                log.info("name:{},week4:{}",name,week4);
                if (week0&&jobWithNamePresent0==null) {
                    //createSpeedJob(polCode, polMSK, polMode, podCode, podMSK, podMode, cntrTypeByMSK, Integer.parseInt(teamId), name + 0, jobGroup, frequencyMillis, command.replace("{cargoWeight}", String.valueOf(cargoWeight)), cntrType, mainId, 0);
                    createSpeedPowerJob(polCode, polMSK, polMode, podCode, podMSK, podMode, cntrTypeByMSK, Integer.parseInt(teamId), name + 0, jobGroup, frequencyMillis, command.replace("{cargoWeight}", String.valueOf(cargoWeight)), cntrType, mainId, 0);
                    log.info("新增任务:{}", name + 0);
                }
                if (week2&&jobWithNamePresent2==null) {
                    //createSpeedJob(polCode, polMSK, polMode, podCode, podMSK, podMode, cntrTypeByMSK, Integer.parseInt(teamId), name + 2, jobGroup, frequencyMillis, command.replace("{cargoWeight}", String.valueOf(cargoWeight)), cntrType, mainId, 2);
                    createSpeedPowerJob(polCode, polMSK, polMode, podCode, podMSK, podMode, cntrTypeByMSK, Integer.parseInt(teamId), name + 2, jobGroup, frequencyMillis, command.replace("{cargoWeight}", String.valueOf(cargoWeight)), cntrType, mainId, 2);
                    log.info("新增任务:{}", name + 2);
                }
                if (week4&&jobWithNamePresent4==null) {
                    //createSpeedJob(polCode, polMSK, polMode, podCode, podMSK, podMode, cntrTypeByMSK, Integer.parseInt(teamId), name + 4, jobGroup, frequencyMillis, command.replace("{cargoWeight}", String.valueOf(cargoWeight)), cntrType, mainId, 4);
                    createSpeedPowerJob(polCode, polMSK, polMode, podCode, podMSK, podMode, cntrTypeByMSK, Integer.parseInt(teamId), name + 4, jobGroup, frequencyMillis, command.replace("{cargoWeight}", String.valueOf(cargoWeight)), cntrType, mainId, 4);
                    log.info("新增任务:{}", name + 4);
                }
                if (week4 || week2 || week0) {
                    //maerskMonitorMainService.update(Wrappers.<MaerskMonitorMain>lambdaUpdate().set(MaerskMonitorMain::getSpeedButton, true).eq(MaerskMonitorMain::getId, mainId));
                    log.info("锁定航次完毕");
                }else{
                    //maerskMonitorMainService.update(Wrappers.<MaerskMonitorMain>lambdaUpdate().set(MaerskMonitorMain::getSpeedButton, false).eq(MaerskMonitorMain::getId, mainId));
                    log.info("未找到航次,监控开启失败");
                }
            } else {
                log.info("修改频率");
/*                JobKey[] jobKeys = {jobKey0, jobKey2, jobKey4};
                for (JobKey jobKey : jobKeys) {
                    Trigger oldTrigger = null;
                    try {
                        oldTrigger = scheduler.getTrigger(TriggerKey.triggerKey(jobKey.getName(), jobGroup));
                    } catch (SchedulerException e) {
                        throw new RuntimeException(e);
                    }
                    if (oldTrigger != null) {
                        Trigger newTrigger = TriggerBuilder.newTrigger()
                                .withIdentity(oldTrigger.getKey())
                                .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                                        .withIntervalInMilliseconds(frequencyMillis)
                                        .repeatForever())
                                .build();
                        try {
                            scheduler.rescheduleJob(oldTrigger.getKey(), newTrigger);
                        } catch (SchedulerException e) {
                            throw new RuntimeException(e);
                        }
                        log.info("修改任务频率��功: {}", jobKey.getName());
                    } else {
                        log.warn("未找到任务: {}", jobKey.getName());
                    }
                }*/
                boolean b0 = PowerJobUtils.updateJob(name + 0, 1L, frequencyMillis + "");
                boolean b2 = PowerJobUtils.updateJob(name + 2, 1L, frequencyMillis + "");
                boolean b4 = PowerJobUtils.updateJob(name + 4, 1L, frequencyMillis + "");
                log.info("修改频率完毕");
            }
        });

    }



}
