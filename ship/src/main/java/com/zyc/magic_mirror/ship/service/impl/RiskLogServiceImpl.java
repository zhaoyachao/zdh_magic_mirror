package com.zyc.magic_mirror.ship.service.impl;

import com.zyc.magic_mirror.common.dao.RiskLogMapper;
import com.zyc.magic_mirror.common.entity.RiskLog;
import com.zyc.magic_mirror.common.service.impl.BaseServiceImpl;
import com.zyc.magic_mirror.ship.service.RiskLogService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

public class RiskLogServiceImpl extends BaseServiceImpl implements RiskLogService {
    private static Logger logger= LoggerFactory.getLogger(RiskLogServiceImpl.class);

    @Override
    public int insertList(List<RiskLog> riskLogs){
        return executeTransaction(sqlSession -> {
            RiskLogMapper riskLogMapper = sqlSession.getMapper(RiskLogMapper.class);
            return riskLogMapper.insertList(riskLogs);
        });
    }
}
