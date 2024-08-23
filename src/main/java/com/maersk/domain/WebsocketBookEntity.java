package com.maersk.domain;

import lombok.Data;

@Data
public class WebsocketBookEntity {
    private Integer websocketType;
    private String userId;
    private String vesselName;
    private Integer confirmPrice;
    private Boolean pushMSG;
    private MessageData data;
}
