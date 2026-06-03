package com.maersk;

import com.alibaba.fastjson.JSON;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.MaerskCrawlerResult;
import com.maersk.domain.MaerskPriceDetails;
import com.maersk.domain.MaerskSearchAccounts2;
import com.maersk.domain.ShipETD;
import com.maersk.powerJob.PowerJobUtils;
import com.maersk.service.impl.MaerskCrawlerResultServiceImpl;
import com.maersk.service.impl.MaerskSearchAccounts2ServiceImpl;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.mail.MailProperties;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.mail.javamail.MimeMessageHelper;
import org.springframework.web.bind.annotation.*;
import org.thymeleaf.context.Context;

import javax.mail.MessagingException;
import javax.mail.internet.MimeMessage;
import java.io.IOException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;

@RestController
public class GetShipETDController {
    @Autowired
    private MaerskSearchAccounts2ServiceImpl maerskSearchAccounts2Service;
    private static final Logger log = LoggerFactory.getLogger(GetShipETDController.class);
    @Autowired
    private MaerskCrawlerResultServiceImpl maerskCrawlerResultService;
    @Autowired
    private JavaMailSender mailSender;
    @Autowired
    private MailProperties mailProperties;
    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;

    @PostMapping("/getShipETD")
    public String getShipETD(@RequestBody ShipETD shipETD) {
        String polMSK = shipETD.getPol();
        String podMSK = shipETD.getPod();
        String cntrTypeByMSK = "40 Dry High";
        String tomorrow = LocalDate.now().plusDays(1).format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
        String command = "cd /root/scripts/jihe-crawler-node && node src/crawler/msk/msk_query.js --account={account} --password={password} --cargoWeight={cargoWeight} --departure='"
                + polMSK + "' --destination='" + podMSK + "' --containerType='" + cntrTypeByMSK
                + "' --isNOR=false --maerskServiceMode=CY --id={id} --type=msk --pageSize=1 --day={day} --Akamai1={akamai1} --weekOffset={weekOffset}";
        command=command.replace("{day}", tomorrow);
        String idNumber = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMddHHmmss"));
        String id0 = idNumber + "_week0";
        String id2 = idNumber + "_week2";
        String id4 = idNumber + "_week4";

        // 准备替换账号密码
        List<MaerskSearchAccounts2> accountList = maerskSearchAccounts2Service.list(
                Wrappers.<MaerskSearchAccounts2>lambdaQuery().eq(MaerskSearchAccounts2::getStatus, true));
        if (accountList.size() < 3) {
            log.error("可用账号数量不足，需要至少3个账号");
            return null;
        }
        Collections.shuffle(accountList);
        MaerskSearchAccounts2 maerskSearchAccount0 = accountList.get(0);
        MaerskSearchAccounts2 maerskSearchAccount2 = accountList.get(1);
        MaerskSearchAccounts2 maerskSearchAccount4 = accountList.get(2);

        // 创建线程池（使用固定线程池，3个线程并发执行）
        ExecutorService executorService = Executors.newFixedThreadPool(3);
        try {
            log.info("查询港口{}-{}", polMSK, podMSK);
            log.info("开始并发执行3个脚本任务: {}, {}, {}", id0, id2, id4);

            // 提交3个任务到线程池，它们会并发执行
            String finalCommand = command;
            Future<String> future0 = executorService.submit(() -> executeScript(finalCommand, id0, 0, maerskSearchAccount0));
            String finalCommand1 = command;
            Future<String> future2 = executorService.submit(() -> executeScript(finalCommand1, id2, 2, maerskSearchAccount2));
            String finalCommand2 = command;
            Future<String> future4 = executorService.submit(() -> executeScript(finalCommand2, id4, 4, maerskSearchAccount4));

            // 等待所有任务完成并获取结果（超时时间改为70秒，比脚本超时时间多10秒）
            String result0 = future0.get(70, TimeUnit.SECONDS);
            String result2 = future2.get(70, TimeUnit.SECONDS);
            String result4 = future4.get(70, TimeUnit.SECONDS);

            log.info("所有脚本任务执行完毕，开始检查数据库结果");

            // 检查结果（等待一段时间让数据入库）
            String result = checkResult(result0, result2, result4);
            if (result != null) {
                log.info("找到有效结果: {}", result);
                return result;
            }

            log.warn("所有任务执行完毕，但未找到有效结果");
        } catch (InterruptedException e) {
            log.error("执行脚本时被中断", e);
            Thread.currentThread().interrupt();
        } catch (ExecutionException e) {
            log.error("执行脚本时出错", e);
        } catch (TimeoutException e) {
            log.error("等待脚本执行结果超时", e);
        } finally {
            // 关闭线程池
            executorService.shutdownNow();
            try {
                if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
                    log.warn("线程池未能在5秒内完全关闭");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        return null;
    }

    private String executeScript(String commandTemplate, String idValue, int weekOffset,
            MaerskSearchAccounts2 maerskSearchAccount) {
        int cargoWeight = (int) (Math.random() * 23000 + 2000);
        String command = commandTemplate.replace("{cargoWeight}", String.valueOf(cargoWeight))
                .replace("{id}", idValue)
                .replace("{weekOffset}", String.valueOf(weekOffset))
                .replace("{account}", maerskSearchAccount.getUsername())
                .replace("{password}", maerskSearchAccount.getPassword());

        log.info("开始执行脚本 [{}], weekOffset={}", idValue, weekOffset);

        try {
            ProcessBuilder builder = new ProcessBuilder("bash", "-c", command);
            builder.redirectErrorStream(true);
            Process process = builder.start();

            // 重要：必须读取输出流，否则缓冲区满了会导致进程阻塞
            Thread outputReader = new Thread(() -> {
                try (java.io.BufferedReader reader = new java.io.BufferedReader(
                        new java.io.InputStreamReader(process.getInputStream()))) {
                    String line;
                    while ((line = reader.readLine()) != null) {
                        log.debug("[{}] 脚本输出: {}", idValue, line);
                    }
                } catch (IOException e) {
                    log.warn("[{}] 读取脚本输出时出错", idValue, e);
                }
            });
            outputReader.setDaemon(true);
            outputReader.start();

            // 等待脚本执行完成（增加到60秒，给脚本足够的执行时间）
            if (!process.waitFor(60, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                log.error("[{}] 脚本执行超时(60秒)，已强制终止", idValue);
            } else {
                int exitCode = process.exitValue();
                if (exitCode != 0) {
                    log.error("[{}] 脚本执行失败，退出码: {}", idValue, exitCode);
                } else {
                    log.info("[{}] 脚本执行成功", idValue);
                }
            }
        } catch (IOException e) {
            log.error("[{}] 执行脚本时发生IO错误", idValue, e);
        } catch (InterruptedException e) {
            log.error("[{}] 执行脚本时被中断", idValue, e);
            Thread.currentThread().interrupt();
        }

        log.info("脚本执行完毕 [{}]", idValue);
        return idValue;
    }

    private String checkResult(String... results) {
        // 先等待5秒，给脚本一些时间将数据写入数据库
        try {
            Thread.sleep(5000);
        } catch (InterruptedException e) {
            log.error("线程休眠时被中断", e);
            Thread.currentThread().interrupt();
        }

        // 最多重试3次，每次间隔3秒
        for (int retry = 0; retry < 3; retry++) {
            log.info("第 {} 次检查数据库结果", retry + 1);

            for (String result : results) {
                log.info("检查 id: {}", result);

                MaerskCrawlerResult byId = maerskCrawlerResultService
                        .getOne(Wrappers.<MaerskCrawlerResult>lambdaQuery().eq(MaerskCrawlerResult::getUid, result));

                if (byId != null) {
                    log.info("找到 id={} 的数据", result);
                    try {
                        List<MaerskPriceDetails> maerskPriceDetails = JSON.parseArray(byId.getResult(),
                                MaerskPriceDetails.class);
                        for (MaerskPriceDetails maerskPriceDetail : maerskPriceDetails) {
                            String status = maerskPriceDetail.getStatus();
                            log.info("id={}, status={}", result, status);
                            if ("SUCCESS".equals(status)) {
                                String date = maerskPriceDetail.getShipInfo().getFromLocationDate().split(" ")[0];
                                log.info("找到成功的结果: id={}, date={}", result, date);
                                return date;
                            }
                        }
                    } catch (Exception e) {
                        log.error("解析 id={} 的结果时出错", result, e);
                    }
                } else {
                    log.warn("未找到 id={} 的数据", result);
                }
            }

            // 如果还没找到，等待3秒后重试
            if (retry < 2) {
                try {
                    log.info("未找到有效结果，等待3秒后重试...");
                    Thread.sleep(3000);
                } catch (InterruptedException e) {
                    log.error("线程休眠时被中断", e);
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }

        log.warn("检查完所有结果，未找到SUCCESS状态的数据");
        return null;
    }

    @GetMapping("/sendEmail")
    public String sendEmail() throws MessagingException {
        List<String> emails = new ArrayList<>();
        emails.add("15031231747@163.com");
        emails.add("1124561971@qq.com");
        emails.add("526794537@qq.com");
        sendEmail(emails, "!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!");
        return "success";
    }

    @GetMapping("/addAkamai")
    public String addAkamai() {
        redisTemplate2.opsForZSet().add("AkamaiSearch",
                "a=&&&e=MjMxNThDNUQ5QTRCQUMzMjYxMkZCNTYwQzFFOEQxNDB+WUFBUTd0WFhGN2lNWDdHVkFRQUFTUHBsMmh2YWRRK0RsRHc0ZXNGbUdnY0Q4S25wUGIwbGpkdGN4cnBTK2crNDh5T001aHZnaTNhUmhkZFNldllhUnJ3YWdPYytZQ2dIRTMwZHByazJ4M3h2RmdIVHM3YWdhVWE4di95TWVLRktPeTAxbU9Wb1MyRXQwd3hPV2lxcUdIUHVXWDRXV3p0RXhwdUNVUllxN1Q3OUtKRHNvem43ZElwQjJKUVFiMnFnL3JSNThwUzBjai9IT0hHbTZPSnc2VE9ZeUJRTk9WRWpoZjNSMVVIVTg5YzFkY0xSMkJDaHB1WmtvZXFDNjlIditLTWI0MnhjcUV6Q1pSTVA2UnMrbURVaG04a2Y0NWVGZURiMjkxNWlYdFljUFk0S0N2UUpkcGlWR0tSQjU4dVNZTi9YY1I0c2IrbDVJOWRQZDY4ZGlIdnF0RkhGVWxXWmoxRDNXWVdrMnAwM2gwZz1+NDMzNzczNH4zNzQ4NDIx&&&sensor_data=MzswOzE7MDs0MzM3NzM0OzZJeFNLbSt4aEhaNm1jYzJHR1dUTTRFQkNlbFgycmRzaTkrUTU3dXdjVWs9OzIwLDEsMCwxLDEsMTEyMjtBImY2UCI+VHsiWCI+QFgpYmZHXUgsaWo3bnBEYnE6KC5dV35fcyg2PGcyOnlJMVRtYmE0fXNiYiIrIiM6TSIvIixxSSZSXkUud1ddKDYrfS9aJV9TLUsgfmFBOWNsLTkpIShBXVZrRnNgWD0vMX1ha1g9JHxnKmwiaiJrPD4iSSJWVil1Ii8ieX50IjVLTFBCOGRIRiI4ZiJEInQ6UiE5UFBVPyIqUCYiWzNeIj0qRzQ0YU1gIlc2TiI3IiA7bXkiNFYtIjE5JCJDNkRWUG92InJHOCJDImh+LU5pR2w5ZyJ+P3siN1A6IlBJZXg9TlRhVSItR3kifCIiYCxSIldkTiI+KW40aWdaZGF8PF1zQkBVOTRhfiVnKjAiIFk5Im4iJUs4PmtUIy0qOm1HY1MqOyJsImtBSCI5IlkhLyBxIkVtKCJ2QXUiPE1TZUQic0tgIj40ZTkvRGMiViBvIl8pXilNIkVsXSIpIlIuJCFyVWQoVk4xREguLExVNy1xLTcqPUVHY2VPVFAhLkJAfjpTZ11kaU9kQXcjVmpAb1V8Lnt6K2Z4MDl5TE8iP0taIk91NCIlIkVfcE5vYlFYIitxViJUZzMiJSJCajZ9SW1yK3VOLnsyUDwrNjpmUyRody9RYncmUTQsdGAtW3Z7RG8xYTtza1N4Pl5FRyA1S289aTVyI3o6MyFCWD9oYWwsaDBoajtQP0RkNElZI0gtL2krXUY6JkUjbGZZdW1pfFBUVWJ3XmFUV1hKZndhfHBeSUVdZWUvXlowJSIsIkIrNCI8IiIhIjk2biJeIklOaSIrIndhaCI1IS1gd3JJIiYzLyUieTxqUldiLCxqZD0iYCJ6RSUiRiUuIjRrWEBFQk0qQHciKmZ5IioiYlRseURLci46Pj4lY2F0XTA2diokIiEiVVU1IlFgOWovJVFZdWI6WkUiNCJSSTMiLlQiVT0iUVlWIlU4QGQ/Inh4SSJgIl02aldxUTN2RSZiUk4/WHF5ODQ3MkNmWk8zRk8oMEF2TDNeZF1OWXAqcSFQUmRqIT5URmthZi9USi5LZ3lLTm9YZzopPXhpNV9ie0pGfDNvclcrTC8hPzExKENWL040ZkFhaypZTVZ1Zm5Td3hFXSIjWVsiXll0InwiMiJ4USsiMlk9IksiImY7NiIrQ14iNCIiICJ7YUIiSENXLloicjciLmJwUj0id0RWTCJNeSh4KyJmMSoiLyIiXTRNImJKQCIrIiJfIlQsIkgiIn0iazBsIiBATU81aih8ImFiIl4iNW9bKVh6dmxLW1cyUCNiPmBBXT9HRzsjL0Z+Vksve2xoS0BvUGp1ZkNkbkVxSnxoOChOeTNHNXg4SzpmXTlKLDMjJE89VWhaR2d9UyFgRSZrWCVVaSggbSlEN3NoSmBRZVBVfXcrTUI8VHdUIGVNQCF6RipIX1lJIDYkd2tTbV9udm9FO2YsIShJYU0pck5RMSxjQ24vLS5gfHBkW1htaXp5KGtdKVddUiVCN3VsV0k1NXBdMktTYilWVT9PTF9nJXkmfXhFe34pXXFsUF1CPzM6eF4xdXR4Vip+YyYhR2V5dSN5dlFASUAkTD8mLyAuMCt9Xz1ufSlxPERDUlIxOGhteyV3WDBSYjNnYlRZWWhhdGtdOGt8NXdbXlB7L1hjNExwdXVQNVVaTiEgcS4vQS9LQzspZX0uel5vZjxIfTxvdE5RVkwmQVNNeTcsQz9gXX5yJmNCcCR3UnRrQF8xUCs/fXQwJGpASkd2MS5HX3J6SzdEJihAbWZFZ2tKWkpnPVg+TWNTRnI2MXEpfE1QJDpgV2xfTndMOj5XakJXSGtNdVNiKHd8P3FuZHp7Q1UkN2ZuL3J0RXBlZTFIJFI3ZE57V34wKTZwPTcyR1kxSHYvY2oxMzNbMzk3XyNgLixaQ3Bda0pMU3pYZWB5NWgtbiZZZyp8MmhKUlQoTyNhWTU6ZE1sQkpiQGt6IEVnOFdDYEVRfX02blZnaDRpYCsgcW1MQFs5N003fSU+VXlgL209dENybSpjRltwSCRvUFI4OHJnQnszSTB8fD5wNmpHNGc8cEBMZ1ZIVGtFMHtlZVheRTdyWW0wdG8jMWBAJlVKJG5CYSRBLTJMa0IleW5vcGNhYkJ6QWBhVmUqYTd8ZFo6IE8yV21lZitOL2dpYGduKHJpWkJtJi0uRXJReWleUzoyZD5rMS5+UiBnX1lRW2x9fiVlVyBRVUUkPDJwZkg8NyNuVHdCRE93RTwuO0JQW2Zoe29fNVlzdUloVj9HMTUodV9IIVdUWjtiZk1vbDFHX2ZoZGE+eXIhYy8rX3NjaXBqVDl1RGJvUHh6dzA5XWw4S1RPUS9sKzl1PT4rLCg6OEFBKWIxSmVHITE3PWEhP1t5NTVJI2RwMmM/RTNNPWNpd2BmTSxNVjx5MSxPYD1TIztlbmhXSGUkbUVGQVFfeiVAKDF9aXw1MHo0LVZpSWA2WjQ0QDstRFJTOThEW2d7MU1KWUMqRH5yVWN5WGdMck9kPD9jW1FwOzZ7LiVSaSVEV2VqVEx2OTs5S2U9aD5iR25PYX5kcS5eVlRtbDdEdSRgWyF4ZzVYWFh+MHdGJl49bEFhJn0mUC4gcDZBeDJie1JRd2pvO3x8JkVhQ2hYOSxTOl16MSlhM0FGWGdCZD1hNkB2Y3NCIX0uZSV3RjJoWzd9SHwhIG1KUEh4JnE6cTteIExYVkUgKUFsPXleUDxBc1h4Wmd0WUVNUSY/eEwzWD5mMzVBIG18NmY7JHJ4WVM8KV1BRWJKKkZXI0sxVE8jWnhSYSB2U2t9WTcrd3ZibVBRJGR9QDh9NUdzPSlaXTNtNCAsUTs2SW5QLitxdmBzZnBLfURqWUJsJWhEKWNNMXZKMEN0U2MlPCVudmV9aHxgbUI2WiQlbEBWQGdvREY3KVQxWnl6IU9zT0pKPVJYbWJlUD5zIjYiPGRFIkoiX0M3LGsqWFtjLGRdQExMW2YtJTdEP3RAfUhLRWl0T2VEVTo2aVRYMXVnIjEwLCJJR2kiVCJOQislPWhJbHJxMDMmWkIoWjAwK3wrJnpncF9uM0JTaTE6aEdJLHt+X2tpcFEiQUB2IlZWQiJUImFyQlV5JkVUSTd4KUUuVWJPZGF1diYhblA2UWZTLzg/eSJGInx9UiIoYE9PaT9YIiJdImdZcCJEdU0gNyJVVHciJCIudStpRiJ9IykiL354blIiMiJNRSxEVn5wY1g1ekRleGZyWmdGZ0hzbWchQVB6Olp1KE1OMUpCamA1KmtOI0koVUZnMX09O1RaLFE+TSN8aCpyIjYpO1YiQzxGW3xQIGs9LFEhQmIiSy5WIi1aViJrIlZ5PCI8QWgiPDZXIitHPHFfM28jUkEidz1TQSJNcTdUIFEibmp8TSJiIi1XOkBkMjkvTnR3fldeQU52aFUlIDdgNU1BeiZlR1NfNCs8dnAkTTVUb3tYaSMrbUVDXWhidnpNRzxQMnNYM3QiQUBwIkBDLiJyQlttQTdHImwqfUYiK2clVVUiUEJgbyJAInghImRUPiJHVXFyIjdyYCJlTjUidkBvaSZwL0hwUCV7bnlvfGJiRCgjXUUiP0g5IiFRQFRjdWVHIlZJbi4hUFdUXVBfTk9COiJqIkVwMCJgIiIkaFoiVSBQImkiSzt6L301NE8iSyJoI0oifiJpIm8hVSIrflkiSSJiaTReXUNUTXB1KC82JHhKJXggVyJpInR7dCI4IlUiRV5WIk9OMiJxMz1YZ15YTCJKYmUiKCBhY1RmPlMtIkIhezAid2ZddGxHPCJke2h9QC89IlkiKTQ/R2AiaWFJIk51MyJbXkR0dyJFISAiZTMrIncufksiYGtrZFpzLyJaQ2F0UTpOQXV6VWU+IngiZVIwIjl6WlZHaVt7cCJ0JmE5ICI4IiIqIkx7UiJjIig2I3VAZkgwKTBLUXkwIjMiYVJrIlk9VWw7PitAIj1ZIlAiQzVTRC02X0Z7Nml+NGJgN2c2elYoez5xd0pbeUhdISVWRWV+aiBTIytJZSl+Im94NSJjW28iPSIiZCJaQlgiQzZqInRhIyItPGtjOC8uPmMiVGJRInFFeGk9KlkoU2giWTZweSJfIiJYIjRSeCJjVTVaV1VVMjsiUCQyInAiLDpDJjMyc1FRIkoyTTEiLCJmWTQ+VkoiUSJ0Z1Iidi9hIlYuZWR4PCIrT1UiayNHKVtRMz1OL0RCbyJKOS0idURFbkoiLzIiYDlwVTNeMUoiY0UifCJiOzl9eXB0U1YhYnYyJHMrPXo7fFJNfWkxaytDfX43S0R3aVpWUltJSHxqI0M+MEleQXRhNCtrWjAieSJ1ZD0iZyI9IjY6NiJ6VkAiX085NWd0OTJ7bzY/YiJdc3UibiVmXVAiPkUrIigiInUiKy5PIiNoVD4kJmsiIDloIjwiIiUiWF9oIldSYEQ+c0tKSmk4eiJHQUd6IjciQHIicFFxIlteZisidXl5eGwiWml4IkMraiVEVWhOWCRPLUJOKH5VTGI4NEYyZi8gLHdJQlgxZ19FWiIjIm9HUyI=",
                999999);
        return "success";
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

}
