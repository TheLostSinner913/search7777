package com.maersk.domain;

import lombok.Data;

import java.util.List;

@Data
public class WebsocketMonitorEntity {
    private List<Integer> userIdList;
    private String message;
    private String titleMSG;
    private String imageURL;
    private Integer currentPrice;
    private Integer historyPrice;
}
