package com.maersk.domain;

import lombok.Data;

@Data
public class MaerskSearchMonitorPushMessage {
    private Long eventId;
    private String type;
    private String uid;
    private String bucketKey;
    private String itemKey;
    private String eventType;
    private String message;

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
    private String routeCode;
    private Integer notAllowedCountBefore;
    private Integer notAllowedCountAfter;
    private Boolean inferred;
    private String eventTime;
}
