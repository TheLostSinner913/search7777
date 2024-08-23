package com.maersk.domain;

import com.baomidou.mybatisplus.annotation.TableName;
import com.baomidou.mybatisplus.annotation.IdType;
import java.time.LocalDateTime;
import com.baomidou.mybatisplus.annotation.TableId;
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
 * @since 2024-07-15
 */
@Data
@EqualsAndHashCode(callSuper = false)
@Accessors(chain = true)
@TableName("vessel_pod_param")
public class VesselPodParam implements Serializable {

    private static final long serialVersionUID = 1L;

    private Integer podId;

    private String podNameCn;

    private String podNameEnWyw;

    private String podNamePinyin;

    private String podCode;

    private String enable;

    private String country;

    private String areaName;

    private String regionName;

    private String createBy;

    private LocalDateTime createTime;

    private String updateBy;

    private LocalDateTime updateTime;

    private String remark;

    private String podNameEn;

    private String regionNameEn;

    private String countryEn;


}
