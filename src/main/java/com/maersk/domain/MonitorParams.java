package com.maersk.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor

public class MonitorParams {
    private String carrier; //船东
    private String pol; //起始港
    private String pod; //目的港
    private String cntrType; //箱型
    private String maerskServiceMode; //目的地港口类型 CY/SD
    private Integer mode;   //1开启极速模式  2关闭急速模式
    private Integer userId;
    private Integer maxCount;
    private Integer changeAccountCount;
    private String etd; //年月日
    private String vesselName;
    private Integer frequency; //频率
}
