package com.maersk.service.impl;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.VesselMaerskPolParam;
import com.maersk.mapper.VesselMaerskPolParamMapper;
import com.maersk.service.IVesselMaerskPolParamService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import org.springframework.stereotype.Service;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author LDQ
 * @since 2024-07-15
 */
@Service
public class VesselMaerskPolParamServiceImpl extends ServiceImpl<VesselMaerskPolParamMapper, VesselMaerskPolParam> implements IVesselMaerskPolParamService {

    public String getPol(String polCoded) {
        VesselMaerskPolParam vesselMaerskPolParam = baseMapper.selectOne(Wrappers.<VesselMaerskPolParam>lambdaQuery().eq(VesselMaerskPolParam::getPolCode, polCoded));
        return vesselMaerskPolParam.getPolNameEn();
    }
}
