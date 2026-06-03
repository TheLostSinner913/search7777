package com.maersk.rabbitMQ;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.maersk.domain.CoridSearchResult;
import com.maersk.utils.MyUtils;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Slf4j
@Component
public class CoridSearchListener {
    @Autowired
    @Qualifier("redisTemplate3")
    private RedisTemplate<Object, Object> redisTemplate3;
    @Autowired
    @Qualifier("redisTemplate2")
    private RedisTemplate<Object, Object> redisTemplate2;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @RabbitListener(queues = "receiveCoridSearchtQueue")
    public void receiveCoridSearch(String message) {
        log.info("收到释放corid携带的查询: {}", message);
        try {
            // 解析JSON数据
            JsonNode rootNode = objectMapper.readTree(message);
            //步骤0:获取pol,pod,cntrType
            String uid = rootNode.path("uid").asText();
            uid = uid.replaceAll("\\D+", ""); // 只保留数字
            String redisCommandKey="coridCommand:"+uid;
            String command=redisTemplate2.opsForValue().get(redisCommandKey).toString();

            // 从command中解析departure、destination、containerType
            String departure = parseCommandParameter(command, "departure");
            String destination = parseCommandParameter(command, "destination");
            String containerType = parseCommandParameter(command, "containerType");
            log.info("解析出的pol:{}, pod:{}, cntrType:{}", departure, destination, containerType);

            String pol = departure;
            String polLower = pol.toLowerCase().trim();
            String pod = destination;
            String podLower = pod.toLowerCase().trim();
            String cntrType = containerType;
            String cntrTypeLower = cntrType.toLowerCase().trim();

            //String cntrTypeByJihe = MyUtils.mapCntrTypeToJihe(cntrType);
            // 步骤1：筛选符合条件的数据
            List<CoridSearchResult> qualifiedResults = filterQualifiedData(rootNode);
            log.info("找到有价格的信息:{}条", qualifiedResults.size());

            // 步骤2：用筛选后的数据去匹配batch_result，完善数据
            List<CoridSearchResult> completeResults = enrichWithBatchData(rootNode, qualifiedResults);
            log.info(completeResults.toString());
            log.info("拼接数据完毕:{}条", completeResults.size());

            //步骤3:判断redis 内是否存在数据,存在则更新并且刷新过期时间为10秒,不存在则创建
            //将pol pod cntrType 进行全部小写转换,并且去掉每一个数据的开头结尾空格
            for (CoridSearchResult completeResult : completeResults) {
                String vesselName = completeResult.getVesselName();
                String voyageNumber = completeResult.getVoyageNumber();
                Integer price = completeResult.getPrice();
                String fromLocationDate = completeResult.getFromLocationDate();
                String value1 = price+"_"+fromLocationDate;
                String value2 = vesselName.trim()+"_"+voyageNumber.trim()+"_"+price;
                String basicKey="MaerskBook:"+polLower+"_"+podLower+"_"+vesselName.toLowerCase().trim()+"_"+voyageNumber.toLowerCase().trim()+"_"+cntrTypeLower+"_cy";
                log.info("普通下单的redisKey:{},value{}", basicKey,value1);
                String basicKey2=pol+"_"+pod+"_"+cntrType+"_CY:"+fromLocationDate.split("_")[0];
                log.info("船期下单的redisKey:{},value{}", basicKey2, value2);
                redisTemplate3.opsForValue().set(basicKey, value1, 1, TimeUnit.MINUTES);
                redisTemplate3.opsForValue().set(basicKey2,value2, 1, TimeUnit.MINUTES);
            }
            // 打印结果用于验证
            for (CoridSearchResult result : completeResults) {
                log.info("结果验证: index={}, price={}, vesselName={}, voyageNumber={}, fromLocationDate={}",
                        result.getIndex(), result.getPrice(), result.getVesselName(), result.getVoyageNumber(),result.getFromLocationDate());
            }

        } catch (Exception e) {
            log.error("Error processing message: {}", e.getMessage(), e);
        }
    }

    /**
     * 步骤1：从validated_result中筛选符合条件的数据
     * 符合条件：routePrices.dynamicPrice.bas 存在
     */
    private List<CoridSearchResult> filterQualifiedData(JsonNode rootNode) {
        List<CoridSearchResult> results = new ArrayList<>();

        JsonNode validatedResult = rootNode.path("validated_result");
        JsonNode validatedRouteSchedules = validatedResult.path("validatedRouteSchedules");

        if (validatedRouteSchedules.isArray()) {
            for (JsonNode routeSchedule : validatedRouteSchedules) {
                String routeScheduleId = routeSchedule.path("routeScheduleId").asText();

                // 检查是否存在routePrices.dynamicPrice.bas
                JsonNode routePrices = routeSchedule.path("routePrices");
                JsonNode dynamicPrice = routePrices.path("dynamicPrice");
                JsonNode bas = dynamicPrice.path("bas");
                String productName = dynamicPrice.path("productName").asText();

                if (!bas.isMissingNode() && bas.has("rate")&&"maersk spot".equalsIgnoreCase(productName)) {
                    Integer rate = bas.path("rate").asInt();

                    CoridSearchResult result = new CoridSearchResult();
                    result.setIndex(routeScheduleId);
                    result.setPrice(rate);

                    results.add(result);
                    log.debug("Found qualified data: routeScheduleId={}, price={}", routeScheduleId, rate);
                }
            }
        }

        return results;
    }

    /**
     * 步骤2：用筛选后的数据去匹配batch_result，获取voyageNumber和vessel name
     */
    private List<CoridSearchResult> enrichWithBatchData(JsonNode rootNode, List<CoridSearchResult> qualifiedResults) {
        JsonNode batchResult = rootNode.path("batch_result");
        JsonNode routeSchedules = batchResult.path("routeSchedules");

        if (routeSchedules.isArray()) {
            for (CoridSearchResult result : qualifiedResults) {
                String targetIndex = result.getIndex();

                // 在batch_result中查找匹配的routeScheduleId
                for (JsonNode routeSchedule : routeSchedules) {
                    String routeScheduleId = routeSchedule.path("routeScheduleId").asText();

                    if (targetIndex.equals(routeScheduleId)) {
                        // 获取schedules数组中的sailing信息
                        JsonNode schedules = routeSchedule.path("schedules");

                        if (schedules.isArray() && schedules.size() > 0) {
                            JsonNode firstSchedule = schedules.get(0);
                            JsonNode sailing = firstSchedule.path("sailing");
                            result.setFromLocationDate(firstSchedule.path("originDepartureDatetime").asText().replace("T","_"));
                            // 获取voyageNumber
                            String voyageNumber = sailing.path("voyageNumber").asText();
                            result.setVoyageNumber(voyageNumber);

                            // 获取vessel name
                            JsonNode vessel = sailing.path("vessel");
                            String vesselName = vessel.path("name").asText();
                            result.setVesselName(vesselName);

                            log.debug("Enriched data for index {}: voyageNumber={}, vesselName={}",
                                    targetIndex, voyageNumber, vesselName);
                        }
                        break;
                    }
                }
            }
        }

        return qualifiedResults;
    }

    /**
     * 从command字符串中解析指定参数的值
     * 支持格式：--parameter='value' 或 --parameter=value
     */
    private String parseCommandParameter(String command, String parameter) {
        if (command == null || parameter == null) {
            return "";
        }

        String pattern = "--" + parameter + "=";
        int startIndex = command.indexOf(pattern);
        if (startIndex == -1) {
            return "";
        }

        startIndex += pattern.length();

        // 检查值是否被单引号包围
        boolean hasQuotes = false;
        if (startIndex < command.length() && command.charAt(startIndex) == '\'') {
            hasQuotes = true;
            startIndex++; // 跳过开始的单引号
        }

        int endIndex;
        if (hasQuotes) {
            // 寻找结束的单引号
            endIndex = command.indexOf('\'', startIndex);
            if (endIndex == -1) {
                endIndex = command.length();
            }
        } else {
            // 寻找下一个空格或命令结束
            endIndex = command.indexOf(' ', startIndex);
            if (endIndex == -1) {
                endIndex = command.length();
            }
        }

        return command.substring(startIndex, endIndex).trim();
    }
}
