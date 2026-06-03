package com.maersk.utils;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.*;
import com.maersk.service.impl.MaerskCrawlerResultServiceImpl;
import com.maersk.service.impl.MaerskPolPodMappingPrimaryServiceImpl;
import com.maersk.service.impl.MaerskPolPodMappingSecondaryServiceImpl;
import com.maersk.service.impl.MaerskUserOrdersServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.quartz.*;
import org.springframework.stereotype.Component;

import javax.mail.*;
import javax.mail.internet.InternetAddress;
import javax.mail.internet.MimeMessage;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.util.*;

@Component
@Slf4j
public class MyUtils {


    // 创建一个静态的Map集合
    private static final Map<String, String> TASK_MAPPING = new HashMap<>();
    private static final Map<String, String> POL_MAPPING = new HashMap<>();
    private static final Map<String, String> POD_MAPPING = new HashMap<>();
    // 在静态代码块中初始化这个集合
    static {
        TASK_MAPPING.put("20GP", "1");
        TASK_MAPPING.put("40GP", "2");
        TASK_MAPPING.put("40HQ", "3");
        TASK_MAPPING.put("45HQ", "4");
        TASK_MAPPING.put("CY", "1");
        TASK_MAPPING.put("SD", "2");
        TASK_MAPPING.put("Xingang (Tianjin), China","1");
        TASK_MAPPING.put("Qingdao (Shandong), China","2");
        TASK_MAPPING.put("Mundra (GUJARAT), India","3");
        TASK_MAPPING.put("New Delhi (NCT OF DELHI), India","4");
        TASK_MAPPING.put("Jawaharlal Nehru (MAHARASHTRA), India","5");
        TASK_MAPPING.put("Hamburg (Hamburg), Germany","6");
        TASK_MAPPING.put("Ningbo (Zhejiang), China","7");
        TASK_MAPPING.put("Shanghai (Shanghai), China","8");
        TASK_MAPPING.put("Dalian (Liaoning), China","9");
        TASK_MAPPING.put("Visakhapatnam (Andhra Pradesh), India","10");
        TASK_MAPPING.put("Pipavav (GUJARAT), India","11");
    }

    /**
     * 将字符串小数类型的价格转化为int类型整数
     *
     * @param priceStr
     * @return java.lang.Integer
     * @author 刘东钦
     * @create 2024/1/19,11:17
     **/
    public static Integer getIntByDoubleStr(String priceStr) {
        Double doublePrice = Double.parseDouble(priceStr);
        Integer intPrice = (int) Math.ceil(doublePrice);
        return intPrice;
    }

    /**
     * 获取内网IP
     *
     * @return java.lang.String
     * @author 刘东钦
     * @create 2024/1/19,11:17
     **/

    public static String getIp() {
        try {
            Enumeration<NetworkInterface> networkInterfaces = NetworkInterface.getNetworkInterfaces();
            while (networkInterfaces.hasMoreElements()) {
                NetworkInterface networkInterface = networkInterfaces.nextElement();
                // 忽略回环和非激活的接口
                if (networkInterface.isLoopback() || !networkInterface.isUp()) {
                    continue;
                }

                Enumeration<InetAddress> addresses = networkInterface.getInetAddresses();
                while (addresses.hasMoreElements()) {
                    InetAddress addr = addresses.nextElement();
                    // 这里可以根据需要进一步判断是否是内网地址
                    // 例如，可以通过 addr.getHostAddress().startsWith("192.168.") 来判断
                    if (addr.isSiteLocalAddress()) {
                        return addr.getHostAddress();
                    }
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
        }
        return null;
    }





    public static List<Map<String, String>> createFreeDays(String id) {
        MaerskCrawlerResultServiceImpl maerskCrawlerResultService = SpringContextUtil.getBean(MaerskCrawlerResultServiceImpl.class);
        MaerskUserOrdersServiceImpl maerskUserOrdersService = SpringContextUtil.getBean(MaerskUserOrdersServiceImpl.class);
        List<Map<String, String>> freeDaysList = new ArrayList<>();
        MaerskCrawlerResult maerskTaskDetails = maerskCrawlerResultService.getById(id);
        if (maerskTaskDetails != null) {
            String result = maerskTaskDetails.getResult();
            List<MaerskPriceDetails.FreePeriodDays> freePeriodDaysList = new ArrayList<>();
            List<MaerskPriceDetails> maerskPriceDetailsList = JSON.parseArray(result, MaerskPriceDetails.class);
            maerskPriceDetailsList.forEach(maerskPriceDetails -> {
                if (maerskPriceDetails.getShipInfo().getVesselName() != null) {
                    String vesselName = maerskPriceDetails.getShipInfo().getVesselName() + "/" + maerskPriceDetails.getShipInfo().getVoyageNumber();
                    if (!freeDaysList.contains(vesselName)) {
                        Map<String, String> freeDaysMap = new HashMap<>();
                        freeDaysMap.put("vesselName", vesselName);
                        freeDaysMap.put("freeDays", maerskPriceDetails.getFreePeriodDays().toString());
                        freeDaysList.add(freeDaysMap);
                    }
                }
            });
        }
        return freeDaysList;
    }

    public static void sendEmail(String polPod, String cntrType, String priceInfo) {
        // 你的126邮箱地址和密码
        String username = "samsara9132@126.com";
        String password = "dwhssb913913";

        // 收件人电子邮件地址
        String to = "samsara913@126.com";

        // SMTP服务器地址
        String host = "smtp.126.com";

        // 获取系统属性
        Properties properties = System.getProperties();

        // 设置邮件服务器
        properties.setProperty("mail.smtp.host", host);
        properties.setProperty("mail.smtp.auth", "true");

        // 获取默认的Session对象
        Session session = Session.getDefaultInstance(properties, new Authenticator() {
            protected PasswordAuthentication getPasswordAuthentication() {
                return new PasswordAuthentication(username, password);
            }
        });

        try {
            // 创建一个默认的MimeMessage对象
            MimeMessage message = new MimeMessage(session);

            // 设置From: 头部字段
            message.setFrom(new InternetAddress(username));

            // 设置To: 头部字段
            message.addRecipient(Message.RecipientType.TO, new InternetAddress(to));

            // 设置邮件主题
            message.setSubject(polPod + "(" + cntrType + "):");

            // 设置邮件内容
            message.setText(priceInfo);

            // 发送消息
            Transport.send(message);
            log.info("邮件发送成功。");
        } catch (MessagingException mex) {
            mex.printStackTrace();
        }
    }

    public static void sendEmail2(String polPod, String cntrType, String priceInfo) {
        // 你的126邮箱地址和密码
        String username = "samsara9132@126.com";
        String password = "dwhssb913913";

        // 收件人电子邮件地址
        String to = "samsara913@126.com";

        // SMTP服务器地址
        String host = "smtp.126.com";

        // 获取系统属性
        Properties properties = System.getProperties();

        // 设置邮件服务器
        properties.setProperty("mail.smtp.host", host);
        properties.setProperty("mail.smtp.auth", "true");

        // 获取默认的Session对象
        Session session = Session.getDefaultInstance(properties, new Authenticator() {
            protected PasswordAuthentication getPasswordAuthentication() {
                return new PasswordAuthentication(username, password);
            }
        });

        try {
            // 创建一个默认的MimeMessage对象
            MimeMessage message = new MimeMessage(session);

            // 设置From: 头部字段
            message.setFrom(new InternetAddress(username));

            // 设置To: 头部字段
            message.addRecipient(Message.RecipientType.TO, new InternetAddress(to));

            // 设置邮件主题
            message.setSubject(polPod + "(" + cntrType + "):");

            // 设置邮件内容
            message.setText(priceInfo);

            // 发送消息
            Transport.send(message);
            log.info("邮件发送成功。");
        } catch (MessagingException mex) {
            mex.printStackTrace();
        }
    }


    /**
     * 用于内陆点的映射
     *
     * @param pod
     * @return java.lang.String
     * @author 刘东钦
     * @create 2024/3/28,11:40
     **/
    public static String inlandPointMappingByPod(String pod) {
        // 从Map集合中获取映射关系
        String mappedPod = POD_MAPPING.get(pod);
        // 如果找不到映射关系，就返回原值
        return mappedPod != null ? mappedPod : pod;
    }
    public static String taskMapping(String pol,String pod,String sort,String cntrType){
        String m1 = TASK_MAPPING.get(pol);
        String m2 = TASK_MAPPING.get(pod);
        String m3 = TASK_MAPPING.get(sort);
        String m4 = TASK_MAPPING.get(cntrType);
        if (m1!=null && m2!=null && m3!=null && m4!=null){
            return m1+m2+m3+m4;
        }else {
            return null;
        }
    }
    public static String inlandPointMappingByPol(String pol) {
        // 从Map集合中获取映射关系
        String mappedPol = POL_MAPPING.get(pol);
        // 如果找不到映射关系，就返回原值
        return mappedPol != null ? mappedPol : pol;
    }

    /**
     * 判断是否有同样的定时任务
     *
     * @return void
     * @author 刘东钦
     * @create 2024/1/2,15:00
     **/
    public static boolean isJobWithNamePresent(Scheduler scheduler, String jobName, String jobGroup) {
        JobKey jobKey = JobKey.jobKey(jobName, jobGroup);
        try {
            return scheduler.checkExists(jobKey);
        } catch (SchedulerException e) {
            // handle exception
            throw new RuntimeException("Failed to check if job exists", e);
        }
    }

    /**
     * 判断频率是否一致
     *
     * @param scheduler
     * @param expectedFrequency
     * @return boolean
     * @author 刘东钦
     * @create 2024/3/4,11:13
     **/
    public static boolean isJobWithFrequencyPresent(Scheduler scheduler, String jobName, String jobGroup, String expectedFrequency) {
        JobKey jobKey = JobKey.jobKey(jobName, jobGroup);
        try {
            for (Trigger trigger : scheduler.getTriggersOfJob(jobKey)) {
                if (trigger instanceof SimpleTrigger) {
                    SimpleTrigger simpleTrigger = (SimpleTrigger) trigger;
                    long frequencyInMillis = simpleTrigger.getRepeatInterval();
                    // convert frequencyInMillis to your desired format and compare with expectedFrequency
                    // if they are not equal, return false
                } else if (trigger instanceof CronTrigger) {
                    CronTrigger cronTrigger = (CronTrigger) trigger;
                    String cronExpression = cronTrigger.getCronExpression();
                    // compare cronExpression with expectedFrequency
                    // if they are not equal, return false
                }
            }

            return true;
        } catch (SchedulerException e) {
            // handle exception
            throw new RuntimeException("Failed to check if job exists", e);
        }
    }

    /**
     * MAERSK箱型转化
     *
     * @return
     * @author 刘东钦
     * @create 2023/10/16,15:07
     **/
    public static String mapCntrTypeByMSK(String cntrType) {
        switch (cntrType) {
            case "20GP":
                return "20 Dry Standard";
            case "40GP":
                return "40 Dry Standard";
            case "40HQ":
                return "40 Dry High";
            case "45HQ":
                return "45 Dry High";
            case "20RF":
                return "20 Reefer Standard";
            case "40RF":
                return "40 Reefer High";
            default:
                return "Unknown";
        }
    }
    public static String mapCntrTypeToJihe(String description) {
        switch (description) {
            case "20 Dry Standard":
                return "20GP";
            case "40 Dry Standard":
                return "40GP";
            case "40 Dry High":
                return "40HQ";
            case "45 Dry High":
                return "45HQ";
            case "20 Reefer Standard":
                return "20RF";
            case "40 Reefer High":
                return "40RF";
            default:
                return "Unknown";
        }
    }

    public static List<MaerskShipInfoList2> createShipInfoList2(String id) {
        List<MaerskShipInfoList2>list=new ArrayList<>();
        MaerskCrawlerResultServiceImpl maerskCrawlerResultService = SpringContextUtil.getBean(MaerskCrawlerResultServiceImpl.class);
        MaerskCrawlerResult byTaskId = maerskCrawlerResultService.getById(id);
        if (byTaskId!= null) {
            String result = byTaskId.getResult();
            List<MaerskPriceDetails> maerskPriceDetailsList = JSON.parseArray(result, MaerskPriceDetails.class);
            maerskPriceDetailsList.forEach(maerskPriceDetails -> {
                if (maerskPriceDetails.getShipInfo().getVesselName() != null) {
                    String vesselName = maerskPriceDetails.getShipInfo().getVesselName().trim() + "_" + maerskPriceDetails.getShipInfo().getVoyageNumber();
                    MaerskShipInfoList2 maerskShipInfoList2 = new MaerskShipInfoList2();
                    maerskShipInfoList2.setVesselInfo(vesselName);
                    maerskShipInfoList2.setEtd(maerskPriceDetails.getShipInfo().getFromLocationDate());
                    list.add(maerskShipInfoList2);
                }
            });
        }
        Collections.sort(list, new Comparator<MaerskShipInfoList2>() {
            @Override
            public int compare(MaerskShipInfoList2 o1, MaerskShipInfoList2 o2) {
                return o1.getEtd().compareTo(o2.getEtd());
            }
        });
        /*list.sort(new Comparator<MaerskShipInfoList2>() {
            SimpleDateFormat formatWithTime = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
            SimpleDateFormat formatWithoutTime = new SimpleDateFormat("yyyy-MM-dd");

            @Override
            public int compare(MaerskShipInfoList2 m1, MaerskShipInfoList2 m2) {
                Date date1, date2;
                try {
                    date1 = formatWithTime.parse(m1.getEtd());
                } catch (ParseException e) {
                    try {
                        date1 = formatWithoutTime.parse(m1.getEtd());
                    } catch (ParseException ex) {
                        throw new RuntimeException(ex);
                    }
                }
                try {
                    date2 = formatWithTime.parse(m2.getEtd());
                } catch (ParseException e) {
                    try {
                        date2 = formatWithoutTime.parse(m2.getEtd());
                    } catch (ParseException ex) {
                        throw new RuntimeException(ex);
                    }
                }
                return date1.compareTo(date2);
            }
        });*/
        return list;
    }


    public static Map<String, Object> polPodMapping(String pol_Pod, String typeMaersk, String mode) {
        String polPod=pol_Pod.replace("_","/");
        Map<String,Object>hm=new HashMap<>();
        String basicKey=pol_Pod+"_"+typeMaersk+"_"+mode;
        MaerskPolPodMappingPrimaryServiceImpl maerskPolPodMappingPrimaryService = SpringContextUtil.getBean(MaerskPolPodMappingPrimaryServiceImpl.class);
        MaerskPolPodMappingSecondaryServiceImpl maerskPolPodMappingSecondaryService = SpringContextUtil.getBean(MaerskPolPodMappingSecondaryServiceImpl.class);
        MaerskPolPodMappingSecondary one = maerskPolPodMappingSecondaryService.getOne(Wrappers.<MaerskPolPodMappingSecondary>lambdaQuery().eq(MaerskPolPodMappingSecondary::getPolPod, polPod));
        if (one==null){
            hm.put("polPodMapping",false);
            hm.put("basicKey",basicKey);
        }else {
            MaerskPolPodMappingPrimary byId = maerskPolPodMappingPrimaryService.getById(one.getPrimaryId());
            basicKey=byId.getPolPod().replace("/","_")+"_"+typeMaersk+"_"+mode;
            hm.put("polPodMapping",true);
            hm.put("basicKey",basicKey);
        }
        return hm;
    }
}

