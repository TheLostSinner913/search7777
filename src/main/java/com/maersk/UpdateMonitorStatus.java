package com.maersk;



import com.maersk.domain.MaerskMonitorStatusInfo;
import com.maersk.service.impl.MaerskMonitorStatusInfoServiceImpl;
import com.maersk.service.impl.VesselMaerskPodParamServiceImpl;
import com.maersk.service.impl.VesselMaerskPolParamServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.quartz.*;
import org.quartz.impl.matchers.GroupMatcher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.stream.Collectors;

@Component
@Slf4j
public class UpdateMonitorStatus {
    @Autowired
    private MaerskMonitorStatusInfoServiceImpl maerskMonitorStatusInfoService;
    @Autowired
    private Scheduler scheduler;
    @Autowired
    private VesselMaerskPolParamServiceImpl vesselMaerskPolParamService;
    @Autowired
    private VesselMaerskPodParamServiceImpl vesselMaerskPodParamService;

    //@Scheduled(cron = "*/1 * * * * ?")
    public void updateMonitorStatus() {
        try {
            // 获取所有的MAERSK_ 开头的jobKey
            /*Set<JobKey> jobKeys = scheduler.getJobKeys(GroupMatcher.jobGroupStartsWith("MAERSK_"));
            if (jobKeys.isEmpty()){
                return;
            }*/
            Set<JobKey> jobKeys = scheduler.getJobKeys(GroupMatcher.jobGroupEquals("Speed1"));
            if (jobKeys.isEmpty()){
                return;
            }
            // 获取数据库中所有的MaerskMonitorStatusInfo记录
            List<MaerskMonitorStatusInfo> allMaerskMonitorStatusInfo = maerskMonitorStatusInfoService.list();
            for (JobKey jobKey : jobKeys) {
                // 使用"_"分割JobKey的名称
                String[] parts = jobKey.getName().split("_");
                // 创建并设置MaerskMonitorStatusInfo对象的属性
                MaerskMonitorStatusInfo maerskMonitorStatusInfo = new MaerskMonitorStatusInfo();
                String userId = parts[0];
                String polCode = parts[1];
                String pol = vesselMaerskPolParamService.getPol(polCode);
                String podCode = parts[2];
                String pod = vesselMaerskPodParamService.getPod(podCode);
                maerskMonitorStatusInfo.setUserId(Long.valueOf(userId));
                maerskMonitorStatusInfo.setPolCode(polCode);
                maerskMonitorStatusInfo.setPol(pol);
                maerskMonitorStatusInfo.setPod(pod);
                maerskMonitorStatusInfo.setPodCode(podCode);
                maerskMonitorStatusInfo.setCntrType(parts[3]);
                maerskMonitorStatusInfo.setMode(parts[4]);
                if (parts.length == 6){
                    maerskMonitorStatusInfo.setVesselVoyage(parts[5]);
                }
                // 更新或插入MaerskMonitorStatusInfo记录
                if (!userId.equals("1")){
                    //获取频率
                    Integer frequency = getJobWithFrequencyPresent(scheduler, jobKey);
                    maerskMonitorStatusInfo.setFrequency(frequency);
                    MaerskMonitorStatusInfo existingMaerskMonitorStatusInfo = maerskMonitorStatusInfoService.getByUniqueKeys(maerskMonitorStatusInfo.getPolCode(), maerskMonitorStatusInfo.getPodCode(), maerskMonitorStatusInfo.getCntrType(), maerskMonitorStatusInfo.getMode(), maerskMonitorStatusInfo.getVesselVoyage(), maerskMonitorStatusInfo.getFrequency());
                    if (existingMaerskMonitorStatusInfo != null) {
                        maerskMonitorStatusInfo.setId(existingMaerskMonitorStatusInfo.getId()); // set the id to update the existing record
                        maerskMonitorStatusInfoService.updateById(maerskMonitorStatusInfo);
                    } else {
                        maerskMonitorStatusInfoService.save(maerskMonitorStatusInfo);
                    }
                }else {
                    Date now = new Date();
                    java.util.Calendar calendar = java.util.Calendar.getInstance();
                    calendar.setTime(now);
                    int hour = calendar.get(java.util.Calendar.HOUR_OF_DAY);
                    if (hour >= 7 && hour < 20) {
                        maerskMonitorStatusInfo.setFrequency(60);
                    } else {
                        maerskMonitorStatusInfo.setFrequency(900);
                    }
                    MaerskMonitorStatusInfo existingMaerskMonitorStatusInfo2 = maerskMonitorStatusInfoService.getByUniqueKeys2(maerskMonitorStatusInfo.getPolCode(), maerskMonitorStatusInfo.getPodCode(), maerskMonitorStatusInfo.getCntrType(), maerskMonitorStatusInfo.getMode(),maerskMonitorStatusInfo.getFrequency());
                    if (existingMaerskMonitorStatusInfo2 != null) {
                        maerskMonitorStatusInfo.setId(existingMaerskMonitorStatusInfo2.getId()); // set the id to update the existing record
                        maerskMonitorStatusInfoService.updateById(maerskMonitorStatusInfo);
                    } else {
                        maerskMonitorStatusInfoService.save(maerskMonitorStatusInfo);
                    }
                }
            }
            // 遍历数据库中所有的MaerskMonitorStatusInfo记录
            for (MaerskMonitorStatusInfo maerskMonitorStatusInfo : allMaerskMonitorStatusInfo) {
                if (maerskMonitorStatusInfo.getUserId()!=1){
                    // 检查对应的JobKey是否还存在
                    JobKey jobKey = JobKey.jobKey(maerskMonitorStatusInfo.getUserId() + "_" + maerskMonitorStatusInfo.getPolCode() + "_" + maerskMonitorStatusInfo.getPodCode() + "_" + maerskMonitorStatusInfo.getCntrType() + "_"+ maerskMonitorStatusInfo.getMode()+"_" +maerskMonitorStatusInfo.getVesselVoyage(), "Speed1");
                    if (!jobKeys.contains(jobKey)) {
                        // 如果JobKey不存在，删除这个MaerskMonitorStatusInfo记录
                        maerskMonitorStatusInfoService.removeById(maerskMonitorStatusInfo.getId());
                    }
                }else {
                    // 检查对应的JobKey是否还存在
                    JobKey jobKey = JobKey.jobKey(maerskMonitorStatusInfo.getUserId() + "_" + maerskMonitorStatusInfo.getPolCode() + "_" + maerskMonitorStatusInfo.getPodCode() + "_" + maerskMonitorStatusInfo.getCntrType() + "_"+ maerskMonitorStatusInfo.getMode(), "Speed1");
                    if (!jobKeys.contains(jobKey)) {
                        // 如果JobKey不存在，删除这个MaerskMonitorStatusInfo记录
                        maerskMonitorStatusInfoService.removeById(maerskMonitorStatusInfo.getId());
                    }
                }
            }
        } catch (SchedulerException e) {
            e.printStackTrace();
        }
    }
    @Scheduled(cron = "*/1 * * * * ?")
    public void syncJobKeysWithStatusInfo() {
        try {
            // 步骤1: 获取所有group为Speed1的JobKey
            Set<JobKey> jobKeys = scheduler.getJobKeys(GroupMatcher.jobGroupEquals("Speed1"));
            List<MaerskMonitorStatusInfo> allMaerskMonitorStatusInfo = maerskMonitorStatusInfoService.list();
            Set<String> jobKeyNames = jobKeys.stream().map(JobKey::getName).collect(Collectors.toSet());

            // 步骤2: 遍历Quartz任务，匹配或新增状态表记录
            for (JobKey jobKey : jobKeys) {
                String[] parts = jobKey.getName().split("_");
                if (parts.length < 5) continue; // 忽略格式不正确的JobKey

                Long userId = Long.valueOf(parts[0]);
                String polCode = parts[1];
                String podCode = parts[2];
                String cntrType = parts[3];
                String mode = parts[4];
                String vesselVoyage = parts.length > 5 ? parts[5] : null;
                Integer frequency = getJobWithFrequencyPresent(scheduler, jobKey); // 转换为秒

                MaerskMonitorStatusInfo info = allMaerskMonitorStatusInfo.stream()
                        .filter(i -> i.getUserId().equals(userId) && i.getPolCode().equals(polCode) && i.getPodCode().equals(podCode) && i.getCntrType().equals(cntrType) && i.getMode().equals(mode) && Objects.equals(i.getVesselVoyage(), vesselVoyage) && Objects.equals(i.getFrequency(), frequency))
                        .findFirst()
                        .orElse(null);

                if (info == null) {
                    // 步骤3: 状态表中不存在对应记录，新增
                    MaerskMonitorStatusInfo newInfo = new MaerskMonitorStatusInfo();
                    newInfo.setUserId(userId);
                    newInfo.setPolCode(polCode);
                    newInfo.setPodCode(podCode);
                    newInfo.setCntrType(cntrType);
                    newInfo.setMode(mode);
                    newInfo.setVesselVoyage(vesselVoyage);
                    newInfo.setFrequency(frequency);
                    maerskMonitorStatusInfoService.save(newInfo);
                }
            }

            // 步骤4: 遍历状态表，删除不存在于Quartz任务的记录
            allMaerskMonitorStatusInfo.forEach(info -> {
                String jobKeyName = info.getUserId() + "_" + info.getPolCode() + "_" + info.getPodCode() + "_" + info.getCntrType() + "_" + info.getMode() + (info.getVesselVoyage() != null ? "_" + info.getVesselVoyage() : "");
                if (!jobKeyNames.contains(jobKeyName)) {
                    maerskMonitorStatusInfoService.removeById(info.getId());
                }
            });
        } catch (SchedulerException e) {
            log.error("同步Quartz任务与状态表时发生错误", e);
        }
    }

    private Integer getJobWithFrequencyPresent(Scheduler scheduler, JobKey jobKey) throws SchedulerException {
        for (Trigger trigger : scheduler.getTriggersOfJob(jobKey)) {
            if (trigger instanceof SimpleTrigger) {
                SimpleTrigger simpleTrigger = (SimpleTrigger) trigger;
                long frequencyInMillis = simpleTrigger.getRepeatInterval();
                // Convert the frequency to minutes and return as Integer
                if (frequencyInMillis==500){
                    return 500;
                }
                return (int) (frequencyInMillis / 1000);
            }
        }
        return null; // Return null if no frequency is found
    }
}
