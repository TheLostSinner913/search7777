package com.maersk.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.maersk.domain.MonitorJsonV2;
import com.maersk.mapper.MonitorJsonV2Mapper;
import com.maersk.service.IMonitorJsonV2Service;
import org.springframework.stereotype.Service;

@Service
public class MonitorJsonV2ServiceImpl extends ServiceImpl<MonitorJsonV2Mapper, MonitorJsonV2> implements IMonitorJsonV2Service {
}
