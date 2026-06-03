package com.maersk.domain;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;

@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("monitor_json_v2")
public class MonitorJsonV2 implements Serializable {

    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Long id;

    private String uid;
    private String carrier;
    private String bucketKey;
    private String itemKey;
    private String eventType;

    private String polCode;
    private String podCode;
    private String polMode;
    private String podMode;
    private String pol;
    private String pod;
    private String cntrType;
    private String etdDate;

    private String oldStatus;
    private String newStatus;
    private Integer oldMsg;
    private Integer newMsg;
    private String oldMsgText;
    private String newMsgText;
    private Integer oldPrice;
    private Integer newPrice;

    private String vesselRouteKey;
    private String oldVesselRouteKey;
    private String newVesselRouteKey;
    private String routeCode;

    private Integer notAllowedCountBefore;
    private Integer notAllowedCountAfter;
    private Boolean inferred;
    private Boolean pushed;

    private String snapshotBeforeJson;
    private String snapshotAfterJson;
    private String rawDetailJson;

    private Long consumeTime;
    private LocalDateTime searchTime;
    private LocalDateTime createTime;
}
