package com.maersk.domain;

import lombok.Data;

@Data
public class MessageData {
    private Integer type;
    private Integer status;
    private Integer tableId;
    private Integer portId;
    private String orderId;
    private String detailsId;
}
