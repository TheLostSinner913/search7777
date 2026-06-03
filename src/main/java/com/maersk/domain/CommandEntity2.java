package com.maersk.domain;

import lombok.Data;

import java.io.Serializable;

@Data
public class CommandEntity2 implements Serializable {
    private static final long serialVersionUID = 1L;
    private String command;
    private String command2;
    private String insideIp;
    private String detailsId;
    private Integer maxPrice;
    private Integer firstPrice;
    private Integer confirmPrice;
    private String orderId;
    private Boolean coriId; //用于判断是否是bug下单
    private Integer boxCount;
    private String ship; //用于船期下单确定下单船名航次
    private String etd; //用于船期下单确定下单etd
}
