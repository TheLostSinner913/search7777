package com.maersk.powerJob;


import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.*;
import com.maersk.service.impl.*;
import lombok.extern.slf4j.Slf4j;
import org.quartz.JobDataMap;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.mail.MailProperties;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.thymeleaf.context.Context;
import tech.powerjob.worker.core.processor.ProcessResult;
import tech.powerjob.worker.core.processor.TaskContext;
import org.springframework.stereotype.Component;
import tech.powerjob.worker.core.processor.sdk.BasicProcessor;

import javax.mail.MessagingException;
import javax.mail.internet.MimeMessage;
import java.io.IOException;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Component
@Slf4j
public class SearchProcessor implements BasicProcessor {
    @Autowired
    private JavaMailSender mailSender;
    @Autowired
    private MailProperties mailProperties;
    @Autowired
    @Qualifier("rabbitTemplate2")
    private RabbitTemplate rabbitTemplate2;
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
    private MaerskSearchAccounts2ServiceImpl maerskSearchAccounts2Service;
    @Autowired
    private MaerskCrawlerResultServiceImpl maerskCrawlerResultService;
    @Autowired
    private MonitorJsonServiceImpl monitorJsonService;
    @Autowired
    private MaerskTeamOrders2ServiceImpl maerskTeamOrders2Service;
    @Autowired
    private MaerskMonitorMainServiceImpl maerskMonitorMainService;
    @Autowired
    private MaerskMonitorDetailsServiceImpl maerskMonitorDetailsService;
    private static final Map<String, List<String>> emailMap = new HashMap<>();
    static {
        emailMap.put("CNTNG", Arrays.asList("zhangws@qdgenson.com","an.kang@spotallkinds.com"));
        emailMap.put("CNTAO", Arrays.asList("liyan@qdgenson.com","an.kang@spotallkinds.com"));
        emailMap.put("CNNGB", Arrays.asList("willwang@qdgenson.com", "xueyan@nb-hj.com","an.kang@spotallkinds.com"));
        emailMap.put("CNSHA", Arrays.asList("1767922465@qq.com","an.kang@spotallkinds.com"));
        emailMap.put("CNYTN", Arrays.asList("xin.liu@qdgenson.com", "an.kang@spotallkinds.com"));
    }

    @Override
    public ProcessResult process(TaskContext context) {
        // 获取任务参数
        String jobParams = context.getJobParams();
        Map jobDataMap = JSON.parseObject(jobParams, Map.class);
        //todo 统一查询账号池
        //int teamId = jobDataMap.getInt("teamId");
        int teamId=74;
        String idPre = (String) jobDataMap.get("id");
        /*log.info("执行查询:{}",idPre);
        return;*/
        String polCode = (String) jobDataMap.get("polCode");
        String podCode = (String) jobDataMap.get("podCode");
        String cntrType = (String) jobDataMap.get("cntrType");
        String polMode = (String) jobDataMap.get("polMode");
        String podMode = (String) jobDataMap.get("podMode");
        String podMSK = (String) jobDataMap.get("podMSK");
        String polMSK = (String) jobDataMap.get("polMSK");
        String command = (String) jobDataMap.get("command");
        //随机取2000-25000之间的整数替换cargoWeight
        int cargoWeight = (int) (Math.random() * 23000 + 2000);
        command = command.replace("{cargoWeight}", String.valueOf(cargoWeight));
        String cntrTypeByMSK = (String) jobDataMap.get("cntrTypeByMSK");
        String mainId = (String) jobDataMap.get("mainId");
        int maxCount = (int) jobDataMap.get("maxCount");
        List<MaerskSearchAccounts2> maerskSearchAccountList = maerskSearchAccounts2Service.list(Wrappers.<MaerskSearchAccounts2>lambdaQuery().eq(MaerskSearchAccounts2::getTeamId, teamId).eq(MaerskSearchAccounts2::getStatus, true));
        MaerskSearchAccounts2 maerskSearchAccounts2 = chooseOneSearchAccount(maxCount, maerskSearchAccountList);
        if (maerskSearchAccounts2 == null) {
            log.warn("账号池耗尽当天次数");
            return null;
        }
        String username = maerskSearchAccounts2.getUsername();
        String password = maerskSearchAccounts2.getPassword();
        String id = idPre + "_" + System.currentTimeMillis();
        command = command.replace("{account}", username).replace("{password}", password).replace("{id}", id);
        //安装akamai
        Set<Object> keys = redisTemplate2.keys("AkamaiJava:*");
        Iterator<Object> iterator = null;
        if (keys != null) {
            iterator = keys.iterator();
        }
        if (keys != null && !keys.isEmpty()) {
            String firstKey = (String) iterator.next();
            command = command.replace("{akamai1}", firstKey.split(":")[1]);
            redisTemplate2.delete(firstKey);
        } else {
            log.info("akamai适配失败");
        }
        //本机执行脚本
        //log.info("查询命令：" + command);
        try {
            executeCommand(command, username, teamId);
            doMonitor(id, polCode, podCode, cntrType, polMode, podMode, mainId, polMSK, podMSK, cntrTypeByMSK);
            //log.info("本次查询数据整合完毕");
        } catch (IOException e) {
            throw new RuntimeException(e);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        // 返回执行结果
        return new ProcessResult(true, "任务成功完成！");
    }

    private void doMonitor(String id, String polCode, String podCode, String cntrType, String polMode, String podMode, String mainId, String polMSK, String podMSK, String cntrTypeByMSK) {
        //休息一秒
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
        List<MaerskCrawlerResult> maerskCrawlerResultList = maerskCrawlerResultService.list(Wrappers.<MaerskCrawlerResult>lambdaQuery().eq(MaerskCrawlerResult::getUid, id));
        if (maerskCrawlerResultList.isEmpty()) {
            //log.warn("查询结果未入库");
            return;
        }
        MaerskCrawlerResult byTaskId = maerskCrawlerResultList.get(0);
        if (byTaskId == null) {
            //log.warn("查询没入库");
            return;
        }
        String result = byTaskId.getResult();
        if (result == null) {
            //log.warn("查询结果为空");
            return;
        }
        List<MaerskMonitorDetails> maerskMonitorDetailsList = maerskMonitorDetailsService.list(Wrappers.<MaerskMonitorDetails>lambdaQuery().eq(MaerskMonitorDetails::getMainId, mainId));
        List<MaerskPriceDetails> maerskPriceDetailsList = null;
        try {
            maerskPriceDetailsList = JSON.parseArray(result, MaerskPriceDetails.class);
        } catch (Exception e) {
            log.error("解析 JSON 数据失败", e);
            maerskPriceDetailsList = new ArrayList<>();  // 使用空列表作为默认值
        }
        if (maerskPriceDetailsList == null || maerskPriceDetailsList.size() == 0) {
            log.warn("本次查询脚本无返回结果");
            return;
        }
        for (MaerskPriceDetails maerskPriceDetails : maerskPriceDetailsList) {
            String vesselName = maerskPriceDetails.getShipInfo().getVesselName();
            String voyageNumber = maerskPriceDetails.getShipInfo().getVoyageNumber();
            String ship=null;
            if (vesselName!=null&&voyageNumber!=null){
                ship=vesselName.trim() + "_" + voyageNumber;
            }
            String etdStr = maerskPriceDetails.getShipInfo().getFromLocationDate();
            String etdOnlyDay = etdStr.split(" ")[0];
            MonitorJson monitorJson = new MonitorJson();
            monitorJson.setCarrier("Maersk");
            monitorJson.setPolCode(polCode);
            monitorJson.setPolMode(polMode);
            monitorJson.setPodCode(podCode);
            monitorJson.setPodMode(podMode);
            monitorJson.setCntrType(cntrType);
            monitorJson.setVesselVovage(ship);
            monitorJson.setCreateTime(LocalDateTime.now());
            monitorJson.setEtd(etdStr);
            MonitorJson jsonDTO = monitorJsonService.getLastSearch(polCode, podCode, ship, cntrType,etdStr);
            String emailTitle = polCode + "_" + podCode + "_" + cntrType + "(" + etdOnlyDay + "):$";
            updateMonitorDetails(ship, maerskMonitorDetailsList, mainId, 2, maerskPriceDetails, etdStr);
            List<MaerskTeamOrders2> list = maerskTeamOrders2Service.list(Wrappers.<MaerskTeamOrders2>lambdaQuery().eq(MaerskTeamOrders2::getPolCode, polCode).eq(MaerskTeamOrders2::getPodCode, podCode).eq(MaerskTeamOrders2::getVesselVoyage, ship).eq(MaerskTeamOrders2::getCntrType, cntrType).eq(MaerskTeamOrders2::getStatus, 1));
            if ("NOT_ALLOWED".equals(maerskPriceDetails.getStatus())) {
                String redisKey = "MaerskBook:" + polMSK + "_" + podMSK + "_" + ship + "_" + cntrTypeByMSK + "_" + podMode;
                //没放仓(无价格不可用船期)
                redisTemplate3.delete(redisKey);
                if (jsonDTO == null) {
                    //log.info("{},初次入库(无价格信息)",ship);
                    monitorJson.setBaseOceanFeeAndCharges(0);
                    monitorJsonService.save(monitorJson);
                }
            } else {
                List<MaerskPriceDetails.PriceInfo> priceInfo = maerskPriceDetails.getPriceInfo();
                String fromLocationDate = etdStr.split(" ")[0] + " " + etdStr.split(" ")[1];
                Double fee = 0.0;
                Integer feeInteger = null;
                List<MaerskPriceDetails.PriceInfo> paidWithFreight = priceInfo.stream().filter(x -> x.getRatetype().equalsIgnoreCase("Paid with Freight")).collect(Collectors.toList());
                for (MaerskPriceDetails.PriceInfo freight : paidWithFreight) {
                    fee += Double.valueOf(freight.getAmountusd());
                }
                feeInteger = (int) Math.ceil(fee);
                emailTitle = emailTitle + feeInteger;
                if (jsonDTO == null) {
                    //首次入库有价格信息
                    //log.info("{},首次入库有价格信息",ship);
                    monitorJson.setBaseOceanFeeAndCharges(feeInteger);
                    monitorJsonService.save(monitorJson);
                    if (emailMap.containsKey(polCode)) {
                        // Get the email address associated with the pol
                        List<String> emails = emailMap.get(polCode);
                        // Use the sendEmail method to send an email to the retrieved email address
                        try {
                            sendEmail(emails, emailTitle);
                        } catch (MessagingException e) {
                            log.error("Failed to send email", e);
                        }
                        log.info("邮件推送成功{}->{}", polCode, emails);
                    }
                    if (!list.isEmpty()) {
                        List<Integer> userIdList = list.stream()
                                .map(MaerskTeamOrders2::getUserId)
                                .distinct()
                                .collect(Collectors.toList());
                        WebsocketMonitorEntity websocketMonitorEntity = new WebsocketMonitorEntity();
                        websocketMonitorEntity.setTitleMSG("任务价格变动");
                        websocketMonitorEntity.setImageURL("https://qiniu.spotallkinds.com/WebsocketImage/%E6%94%BE%E8%88%B1.png");
                        websocketMonitorEntity.setCurrentPrice(feeInteger);
                        websocketMonitorEntity.setHistoryPrice(0);
                        websocketMonitorEntity.setMessage(list.get(0).getPol() + "->" + list.get(0).getPod() + "&&" + "箱型:" + monitorJson.getCntrType() + "&&" + monitorJson.getVesselVovage() + "(" + monitorJson.getEtd() + ")");
                        websocketMonitorEntity.setUserIdList(userIdList);
                        sendDelayedMessage("delayedExchange", "wsMonitor", JSON.toJSONString(websocketMonitorEntity), 0);
                    }
                } else {
                    //比对价格是否变动
                    Integer baseOceanFeeAndCharges = jsonDTO.getBaseOceanFeeAndCharges();
                    String etdOld = jsonDTO.getEtd();

                    if (!Objects.equals(baseOceanFeeAndCharges, feeInteger)) {
                        //log.info("{},价格变动",ship);
                        monitorJson.setBaseOceanFeeAndCharges(feeInteger);
                        monitorJsonService.save(monitorJson);
                        if (emailMap.containsKey(polCode)) {
                            // Get the email address associated with the pol
                            List<String> emails = emailMap.get(polCode);
                            // Use the sendEmail method to send an email to the retrieved email address
                            try {
                                sendEmail(emails, emailTitle);
                            } catch (MessagingException e) {
                                log.error("Failed to send email", e);
                            }
                            log.info("邮件推送成功{}->{}", polCode, emails);
                        }
                        if (!list.isEmpty()) {
                            List<Integer> userIdList = list.stream()
                                    .map(MaerskTeamOrders2::getUserId)
                                    .distinct()
                                    .collect(Collectors.toList());
                            WebsocketMonitorEntity websocketMonitorEntity = new WebsocketMonitorEntity();
                            websocketMonitorEntity.setTitleMSG("任务价格变动");
                            if (feeInteger > baseOceanFeeAndCharges) {
                                websocketMonitorEntity.setImageURL("https://qiniu.spotallkinds.com/WebsocketImage/%E4%B8%8A%E6%B6%A8%282%29.png");
                            } else if (feeInteger < baseOceanFeeAndCharges) {
                                websocketMonitorEntity.setImageURL("https://qiniu.spotallkinds.com/WebsocketImage/%E4%B8%8B%E8%B7%8C%281%29.png");
                            }
                            websocketMonitorEntity.setCurrentPrice(feeInteger);
                            websocketMonitorEntity.setHistoryPrice(baseOceanFeeAndCharges);
                            websocketMonitorEntity.setMessage(list.get(0).getPol() + "->" + list.get(0).getPod() + "&&" + "箱型:" + monitorJson.getCntrType() + "&&" + monitorJson.getVesselVovage() + "(" + monitorJson.getEtd() + ")");
                            websocketMonitorEntity.setUserIdList(userIdList);
                            sendDelayedMessage("delayedExchange", "wsMonitor", JSON.toJSONString(websocketMonitorEntity), 0);
                        }
                    }
                }
            }
        }
    }

    private void updateMonitorDetails(String ship, List<MaerskMonitorDetails> maerskMonitorDetailsList, String mainId, Integer detailsStatus, MaerskPriceDetails maerskPriceDetails, String etdStr) {
        boolean found = false;
        List<MaerskPriceDetails.PriceInfo> priceInfo = maerskPriceDetails.getPriceInfo();
        String fromLocationDate = "";
        if (etdStr != null && !etdStr.isEmpty()) {
            String[] parts = etdStr.split(" ");
            if (parts.length >= 2) {
                fromLocationDate = parts[0] + " " + parts[1];
            } else {
                //log.warn("etdStr does not contain enough parts: {}", etdStr);
            }
        } else {
            log.warn("etdStr is null or empty");
        }
        Double fee = 0.0;
        Integer feeInteger = null;
        List<MaerskPriceDetails.PriceInfo> paidWithFreight = priceInfo.stream().filter(x -> x.getRatetype().equalsIgnoreCase("Paid with Freight")).collect(Collectors.toList());
        for (MaerskPriceDetails.PriceInfo freight : paidWithFreight) {
            fee += Double.valueOf(freight.getAmountusd());
        }
        if (fee == 0.0) {
            //log.warn("价格为0");
            return;
        }
        feeInteger = (int) Math.ceil(fee);
        for (MaerskMonitorDetails details : maerskMonitorDetailsList) {
            if (details.getVesselVoyage() == null||ship==null) {
                continue;
            }
            if (details.getVesselVoyage().equals(ship)) {
                // Update time and price
                //log.info("{}更新监控价格:{}", ship, feeInteger);
                details.setUpdateTime(LocalDateTime.now());
                details.setEtd(fromLocationDate);
                details.setPrice(feeInteger); // Example price update logic
                found = true;
                break;
            }
        }
        if (!found&&feeInteger!=0) {
            // Add new entry
            //log.info("创建新监控:{},价格:{}", ship, feeInteger);
            MaerskMonitorDetails newDetails = new MaerskMonitorDetails();
            newDetails.setVesselVoyage(ship);
            newDetails.setCreateTime(LocalDateTime.now());
            newDetails.setMainId(Integer.valueOf(mainId));
            newDetails.setEtd(fromLocationDate);
            newDetails.setUpdateTime(LocalDateTime.now());
            newDetails.setDetailsStatus(detailsStatus);
            newDetails.setPrice(feeInteger); // Example initial price
            maerskMonitorDetailsList.add(newDetails);
        }
        maerskMonitorDetailsService.saveOrUpdateBatch(maerskMonitorDetailsList);
    }

    private void executeCommand(String command, String username, int teamId) throws IOException, InterruptedException {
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
            Boolean hasSearchByUserId = redisTemplate1.hasKey("MaerskSpeed:" + teamId);
            if (Boolean.TRUE.equals(hasSearchByUserId)) {
                redisTemplate1.opsForValue().increment("MaerskSpeed:" + teamId);
            } else {
                redisTemplate1.opsForValue().set("MaerskSpeed:" + teamId, 1, 24, TimeUnit.HOURS);
            }
        }
    }

    private MaerskSearchAccounts2 chooseOneSearchAccount(int maxCount, List<MaerskSearchAccounts2> maerskSearchAccountList) {
        Collections.shuffle(maerskSearchAccountList);
        for (MaerskSearchAccounts2 account : maerskSearchAccountList) {
            Boolean login = redisTemplate2.hasKey("LoginKeep:" + account.getUsername());
            if (Boolean.FALSE.equals(login)) {
                continue;
            } else {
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
        }
        return null;
    }

    public void sendDelayedMessage(String exchange, String routingKey, Object message, int delay) {
        rabbitTemplate2.convertAndSend(exchange, routingKey, message, new MessagePostProcessor() {
            @Override
            public Message postProcessMessage(Message message) throws AmqpException {
                message.getMessageProperties().setDelay(delay);
                return message;
            }
        });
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
