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
@TableName("vessel_pol_param")
public class VesselPolParam implements Serializable {

    private static final long serialVersionUID = 1L;

    private Integer polId;

    private String polNameCn;

    private String polNameEnWyw;

    private String polNamePinyin;

    private String polCode;

    private String country;

    private String areaName;

    private String regionName;

    private String enable;

    private String createBy;

    private LocalDateTime createTime;

    private String updateBy;

    private LocalDateTime updateTime;

    private String remark;

    private String polNameEn;

    private String regionNameEn;

    private String countryEn;


}
