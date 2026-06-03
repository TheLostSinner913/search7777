package com.maersk.service.impl;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.maersk.domain.MonitorJson;
import com.maersk.mapper.MonitorJsonMapper;
import com.maersk.service.IMonitorJsonService;
import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import org.springframework.stereotype.Service;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author LDQ
 * @since 2024-07-16
 */
@Service
public class MonitorJsonServiceImpl extends ServiceImpl<MonitorJsonMapper, MonitorJson> implements IMonitorJsonService {

    public MonitorJson getLastSearch(String polCode, String podCode, String ship, String cntrType,String etd) {
        if (ship != null) {
            return baseMapper.selectOne(Wrappers.<MonitorJson>lambdaQuery()
                    .eq(MonitorJson::getVesselVovage, ship)
                    .eq(MonitorJson::getPolCode, polCode)
                    .eq(MonitorJson::getCntrType, cntrType)
                    .eq(MonitorJson::getPodCode, podCode)
                    .orderByDesc(MonitorJson::getCreateTime)
                    .last("limit 1"));
        } else {
/*            return baseMapper.selectOne(Wrappers.<MonitorJson>lambdaQuery()
                    .eq(MonitorJson::getEtd, etd)
                    .eq(MonitorJson::getPolCode, polCode)
                    .eq(MonitorJson::getCntrType, cntrType)
                    .eq(MonitorJson::getPodCode, podCode)
                    .orderByDesc(MonitorJson::getCreateTime)
                    .last("limit 1"));*/
            return null;
        }
    }
}
