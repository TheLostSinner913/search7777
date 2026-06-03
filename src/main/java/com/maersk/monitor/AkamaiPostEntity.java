package com.maersk.monitor;

import lombok.Data;

@Data
public class AkamaiPostEntity {
    private String appid;
    private String jsUrl;
    private String succFlag;
    private Boolean isPost;
    private String uaVersion;
    private String proxyIp;
    private Integer proxyPort;
}
