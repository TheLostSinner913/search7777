package com.maersk.domain;

import com.baomidou.mybatisplus.annotation.TableName;
import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import java.time.LocalDateTime;
import java.io.Serializable;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.experimental.Accessors;

/**
 * <p>
 *
 * </p>
 *
 * @author LDQ
 * @since 2024-11-27
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("`powerjob-daily`.`job_info`")
public class JobInfo implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Long id;

    private String advancedRuntimeConfig;

    private String alarmConfig;

    private Long appId;

    private Integer concurrency;

    private String designatedWorkers;

    private Integer dispatchStrategy;

    private String dispatchStrategyConfig;

    private Integer executeType;

    private String extra;

    private LocalDateTime gmtCreate;

    private LocalDateTime gmtModified;

    private Integer instanceRetryNum;

    private Long instanceTimeLimit;

    private String jobDescription;

    private String jobName;

    private String jobParams;

    private String lifecycle;

    private String logConfig;

    private Integer maxInstanceNum;

    private Integer maxWorkerCount;

    private Double minCpuCores;

    private Double minDiskSpace;

    private Double minMemorySpace;

    private Long nextTriggerTime;

    private String notifyUserIds;

    private String processorInfo;

    private Integer processorType;

    private Integer status;

    private String tag;

    private Integer taskRetryNum;

    private String timeExpression;

    private Integer timeExpressionType;


}
