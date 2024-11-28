package com.maersk.rabbitMQ;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.MaerskCrawlerResult;
import com.maersk.domain.MaerskMonitorJsonDTO;
import com.maersk.domain.MaerskMonitorSpeedAccounts;
import com.maersk.domain.MaerskPriceDetails;
import com.maersk.service.impl.MaerskCrawlerResultServiceImpl;
import com.maersk.service.impl.MaerskMonitorJsonServiceImpl;
import com.maersk.service.impl.MaerskMonitorSpeedAccountsServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.quartz.Job;
import org.quartz.JobDataMap;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.mail.MailProperties;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.thymeleaf.context.Context;

import javax.mail.MessagingException;
import javax.mail.internet.MimeMessage;
import java.io.IOException;
import java.text.ParseException;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
@Slf4j
public class MaerskMonitorMQJob3 implements Job {
    @Autowired
    private JavaMailSender mailSender;
    @Autowired
    private MailProperties mailProperties;
    @Autowired
    @Qualifier("redisTemplate1")
    private RedisTemplate<Object, Object> redisTemplate1;

    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;

    @Autowired
    @Qualifier("redisTemplate3")
    private RedisTemplate<Object, Object> redisTemplate3;
    @Autowired
    private MaerskMonitorSpeedAccountsServiceImpl maerskMonitorSpeedAccountsService;

    @Autowired
    private MaerskCrawlerResultServiceImpl maerskCrawlerResultService;
    @Autowired
    private MaerskMonitorJsonServiceImpl maerskMonitorJsonService;

    private static final Map<String, List<String>> emailMap = new HashMap<>();

    static {
        emailMap.put("CNTNG", Collections.singletonList("zhangws@qdgenson.com"));
        emailMap.put("CNTAO", Collections.singletonList("liyan@qdgenson.com"));
        emailMap.put("CNNGB", Arrays.asList("willwang@qdgenson.com", "xueyan@nb-hj.com"));
        emailMap.put("CNSHA", Collections.singletonList("1767922465@qq.com"));
        emailMap.put("CNYTN", Collections.singletonList("xin.liu@qdgenson.com"));
        emailMap.put("CNXMN", Collections.singletonList("198701110@qq.com"));
    }
    @Override
    public void execute(JobExecutionContext jobExecutionContext) throws JobExecutionException {
        JobDataMap jobDataMap = jobExecutionContext.getJobDetail().getJobDataMap();
        int userId = jobDataMap.getInt("userId");
        String pol = jobDataMap.getString("pol");
        String pod = jobDataMap.getString("pod");
        String cntrType = jobDataMap.getString("cntrType");
        String mode = jobDataMap.getString("mode");
        String redisPol = jobDataMap.getString("redis_pol");
        String redisPod = jobDataMap.getString("redis_pod");
        String redisCntrType = jobDataMap.getString("redis_cntrType");
        String vesselName = jobDataMap.getString("vesselName");
        int maxCount = jobDataMap.getInt("maxCount");
        String command = (String) jobDataMap.get("command");
        //随机取2000-25000之间的整数替换cargoWeight
        int cargoWeight = (int) (Math.random() * 23000 + 2000);
        command = command.replace("{cargoWeight}", String.valueOf(cargoWeight));
        List<MaerskMonitorSpeedAccounts> speedAccountsList = maerskMonitorSpeedAccountsService.list(Wrappers.<MaerskMonitorSpeedAccounts>lambdaQuery().eq(MaerskMonitorSpeedAccounts::getUserId, userId).eq(MaerskMonitorSpeedAccounts::getStatus, true));
        MaerskMonitorSpeedAccounts maerskMonitorSpeedAccounts = checkAndIncrementCounter2(maxCount, speedAccountsList);
        if (maerskMonitorSpeedAccounts == null) {
            // All accounts are not available, exit the execute method
            log.warn("账号池查询次数不足");
            return;
        }
        String username = maerskMonitorSpeedAccounts.getUsername();
        String password = maerskMonitorSpeedAccounts.getPassword();
        command = command.replace("{account}", username);
        command = command.replace("{password}", password);
        vesselName = vesselName.replace(" ", "_");
        String id = pol + "_" + pod + "_" + cntrType + "_" + mode + "_" + vesselName + "_" + System.currentTimeMillis();
        command = command.replace("{id}", id);

        //安装akamai
        Set<Object> keys = redisTemplate2.keys("AkamaiJava:*");
        Iterator<Object> iterator = null;
        if (keys != null) {
            iterator = keys.iterator();
        }
        if (keys != null && keys.size() >= 2) {
            String firstKey = (String) iterator.next();
            command = command.replace("{akamai1}", firstKey.split(":")[1]);
            redisTemplate2.delete(firstKey);
        } else {
            log.info("akamai适配失败");
        }
        //本机执行脚本
        log.info("查询命令：" + command);
        try {
            executeCommand(command, username, userId);
        } catch (IOException e) {
            throw new RuntimeException(e);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        try {
            doMonitor(id, pol, pod, cntrType, mode, redisPol, redisPod, redisCntrType);
        } catch (ParseException e) {
            throw new RuntimeException(e);
        }
    }

    private void executeCommand(String command, String username, Integer userId) throws IOException, InterruptedException {
        ProcessBuilder processBuilder = new ProcessBuilder("bash", "-c", command);
        Process process = processBuilder.start();
        boolean finished = process.waitFor(17, TimeUnit.SECONDS);
        if (!finished) {
            process.destroy(); // kill the process if it's not finished within the timeouT
            log.warn("执行命令失败：" + command);
            throw new RuntimeException("Command execution timeout");
        } else {
            Boolean hasSearchByAccount = redisTemplate1.hasKey("MaerskSpeed:" + username);
            if (Boolean.TRUE.equals(hasSearchByAccount)) {
                redisTemplate1.opsForValue().increment("MaerskSpeed:" + username);
            } else {
                redisTemplate1.opsForValue().set("MaerskSpeed:" + username, 1, 24, TimeUnit.HOURS);
            }
            Boolean hasSearchByUserId = redisTemplate1.hasKey("MaerskSpeed:" + userId);
            if (Boolean.TRUE.equals(hasSearchByUserId)) {
                redisTemplate1.opsForValue().increment("MaerskSpeed:" + userId);
            } else {
                redisTemplate1.opsForValue().set("MaerskSpeed:" + userId, 1, 24, TimeUnit.HOURS);
            }
        }
    }

    private MaerskMonitorSpeedAccounts checkAndIncrementCounter2(int maxCount, List<MaerskMonitorSpeedAccounts> speedAccountsList) {
        Collections.shuffle(speedAccountsList);
        for (MaerskMonitorSpeedAccounts account : speedAccountsList) {
            Boolean login = redisTemplate2.hasKey("LoginKeep:" + account.getUsername());
            if (Boolean.FALSE.equals(login)) {
                List<MaerskMonitorSpeedAccounts> oneList = maerskMonitorSpeedAccountsService.list(Wrappers.<MaerskMonitorSpeedAccounts>lambdaQuery().eq(MaerskMonitorSpeedAccounts::getUsername, account.getUsername()));
                MaerskMonitorSpeedAccounts one = oneList.get(0);
                if (one.getStatus()) {
                    one.setStatus(false);
                    one.setUpdateTime(LocalDateTime.now());
                    maerskMonitorSpeedAccountsService.updateById(one);
                }
                continue;
            }
            String username = account.getUsername();
            Boolean hasKey = redisTemplate1.hasKey("MaerskSpeed:" + username);
            if (Boolean.TRUE.equals(hasKey)) {
                Integer count = (Integer) redisTemplate1.opsForValue().get("MaerskSpeed:" + username);
                if (count < maxCount) {
                    return account;
                }
            } else {
                return account;
            }
        }

        // If no available account is found, return null
        return null;
    }

    private void doMonitor(String id, String pol, String pod, String cntrType, String mode, String redisPol, String redisPod, String redisCntrType) throws ParseException {
        MaerskCrawlerResult byTaskId = maerskCrawlerResultService.getOne(Wrappers.<MaerskCrawlerResult>lambdaQuery().eq(MaerskCrawlerResult::getUid, id));
        if (byTaskId == null) {
            log.warn("查询没入库");
            return;
        }
        String result = byTaskId.getResult();
        if (result == null) {
            log.warn("查询结果为空");
            return;
        }
        List<MaerskPriceDetails> maerskPriceDetailsList = null;
        try {
            maerskPriceDetailsList = JSON.parseArray(result, MaerskPriceDetails.class);
        } catch (Exception e) {
            log.error("解析 JSON 数据失败", e);
            maerskPriceDetailsList = new ArrayList<>();  // 使用空列表作为默认值
        }
        if (maerskPriceDetailsList == null || maerskPriceDetailsList.size() == 0) {
            return;
        }
        for (MaerskPriceDetails maerskPriceDetails : maerskPriceDetailsList) {
            String ship = maerskPriceDetails.getShipInfo().getVesselName().trim() + "_" + maerskPriceDetails.getShipInfo().getVoyageNumber();
            String redisKey = "MaerskBook:" + redisPol + "_" + redisPod + "_" + ship + "_" + redisCntrType + "_" + mode;
            String etdStr = maerskPriceDetails.getShipInfo().getFromLocationDate();
            String etdOnlyDay = etdStr.split(" ")[0];
            String emailTitle = pol + "_" + pod + "_" + cntrType + "(" + etdOnlyDay + "):$";
            MaerskMonitorJsonDTO maerskMonitorJson = new MaerskMonitorJsonDTO();
            maerskMonitorJson.setSearchTime(LocalDateTime.now());
            maerskMonitorJson.setMode(mode);
            maerskMonitorJson.setPol(pol);
            maerskMonitorJson.setPod(pod);
            maerskMonitorJson.setVesselVovage(ship);
            maerskMonitorJson.setCntrType(cntrType);
            maerskMonitorJson.setLeaveTime(etdStr);
            if ("NOT_ALLOWED".equals(maerskPriceDetails.getStatus())) {
                redisTemplate3.delete(redisKey);
                /*MaerskMonitorJsonDTO monitorJson = maerskMonitorJsonService.getLastSearch(pol, pod, ship, cntrType);
                if (monitorJson == null) {
                    //首次无价格数据
                    maerskMonitorJson.setStatus(0);
                    maerskMonitorJson.setBaseOceanFeeAndCharges(0.0);
                    maerskMonitorJsonService.save(maerskMonitorJson);
                } else {
                    //比对etd是否相同
                    String leaveTime = monitorJson.getLeaveTime();
                    if (!leaveTime.equals(etdStr)) {
                        //etd不同
                        maerskMonitorJson.setStatus(0);
                        maerskMonitorJson.setBaseOceanFeeAndCharges(0.0);
                        maerskMonitorJsonService.save(maerskMonitorJson);
                    }
                }*/
            } else {
                //放舱价格
                MaerskMonitorJsonDTO monitorJson = maerskMonitorJsonService.getLastSearch(pol, pod, ship, cntrType);
                //Basic Ocean Freight and charges
                List<MaerskPriceDetails.PriceInfo> priceInfo = maerskPriceDetails.getPriceInfo();
                String fromLocationDate = etdStr.split(" ")[0] + "_" + etdStr.split(" ")[1];
                Double fee = 0.0;
                Integer feeInteger = null;
                List<MaerskPriceDetails.PriceInfo> paidWithFreight = priceInfo.stream().filter(x -> x.getRatetype().equalsIgnoreCase("Paid with Freight")).collect(Collectors.toList());
                for (MaerskPriceDetails.PriceInfo freight : paidWithFreight) {
                    fee += Double.valueOf(freight.getAmountusd());
                }
                feeInteger = (int) Math.ceil(fee);
                emailTitle = emailTitle + feeInteger;
                if (monitorJson == null) {
                    if (emailMap.containsKey(pol)) {
                        // Get the email address associated with the pol
                        List<String> emails = emailMap.get(pol);
                        // Use the sendEmail method to send an email to the retrieved email address
                        try {
                            sendEmail(emails, emailTitle);
                        } catch (MessagingException e) {
                            log.error("Failed to send email", e);
                        }
                        log.info("邮件推送成功{}->{}", pol, emails);
                    }
                    //首次有价格数据
                    maerskMonitorJson.setStatus(1);
                    maerskMonitorJson.setBaseOceanFeeAndCharges(fee);
                    maerskMonitorJsonService.save(maerskMonitorJson);
                } else {
                    //先判断价格是否相同
                    String leaveTime = monitorJson.getLeaveTime();
                    Double baseOceanFeeAndCharges = monitorJson.getBaseOceanFeeAndCharges();
                    if (fee.equals(baseOceanFeeAndCharges) && leaveTime.equals(etdStr)) {
                        redisTemplate2.opsForValue().set(redisKey, feeInteger + "_" + fromLocationDate, 120, TimeUnit.SECONDS);
                        continue;
                    } else {
                        if (emailMap.containsKey(pol)) {
                            // Get the email address associated with the pol
                            List<String> emails = emailMap.get(pol);
                            // Use the sendEmail method to send an email to the retrieved email address
                            try {
                                sendEmail(emails, emailTitle);
                            } catch (MessagingException e) {
                                log.error("Failed to send email", e);
                            }
                            log.info("邮件推送成功{}->{}", pol, emails);
                        }
                        maerskMonitorJson.setStatus(1);
                        maerskMonitorJson.setBaseOceanFeeAndCharges(fee);
                        maerskMonitorJsonService.save(maerskMonitorJson);
                        redisTemplate2.opsForValue().set(redisKey, feeInteger + "_" + fromLocationDate, 120, TimeUnit.SECONDS);
                    }

                }
            }
        }
    }


    private void sendEmail(List<String> emails, String title) throws MessagingException {
        for (String email : emails) {
            MimeMessage message = mailSender.createMimeMessage();
            // 使用true表示需要创建一个multipart message
            MimeMessageHelper helper = new MimeMessageHelper(message, true);
            helper.setFrom(mailProperties.getUsername());
            helper.setTo(email);
            //helper.setSubject("CNTNG_THLCH_20GP(2024-06-07):$436");
            helper.setSubject(title);
            // 使用Thymeleaf渲染邮件内容
            Context context = new Context();
            helper.setText(context.toString()); // 第二个参数表示html格式
            mailSender.send(message);
        }
    }
}
