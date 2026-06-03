package com.maersk.domain;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 邮箱配置类，用于存储监控邮箱的相关信息
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public class EmailConfig {
    /**
     * 邮箱名称描述
     */
    private String name;
    
    /**
     * IMAP服务器地址
     */
    private String imapHost;
    
    /**
     * 邮箱用户名/邮箱地址
     */
    private String username;
    
    /**
     * 邮箱密码
     */
    private String password;
    
    /**
     * 关联的主邮箱地址，用于抄送回复
     */
    private String mainEmail;
} 