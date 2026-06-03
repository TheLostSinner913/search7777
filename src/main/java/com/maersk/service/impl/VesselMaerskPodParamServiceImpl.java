package com.maersk.service.impl;

import com.maersk.domain.VesselMaerskPodParam;
import com.maersk.mapper.VesselMaerskPodParamMapper;
import com.maersk.service.IVesselMaerskPodParamService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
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
@Slf4j
public class VesselMaerskPodParamServiceImpl extends ServiceImpl<VesselMaerskPodParamMapper, VesselMaerskPodParam> implements IVesselMaerskPodParamService {

    @Autowired
    private VesselMaerskPodParamMapper vesselMaerskPodParamMapper;

    public String getPod(String podCoded) {
        VesselMaerskPodParam vesselMaerskPodParam = vesselMaerskPodParamMapper.getEnName(podCoded);
        if (vesselMaerskPodParam.getPodNameEnCy1()!=null){
            return vesselMaerskPodParam.getPodNameEnCy1();
        }else {
            log.error("未找到五字码为{}的目的港",podCoded);
            return null;
        }
    }

    public String getCode(String podName) {
        VesselMaerskPodParam vesselMaerskPodParam = vesselMaerskPodParamMapper.getCode(podName);
        if (vesselMaerskPodParam.getPodCode()!=null){
            return vesselMaerskPodParam.getPodCode();
        }else {
            log.error("未找到目的港为{}的五字码",podName);
            return null;
        }
    }
}
