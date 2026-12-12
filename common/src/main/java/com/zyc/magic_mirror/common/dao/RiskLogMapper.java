package com.zyc.magic_mirror.common.dao;

import com.zyc.magic_mirror.common.entity.RiskLog;
import tk.mybatis.mapper.common.BaseMapper;
import tk.mybatis.mapper.common.special.InsertListMapper;


public interface RiskLogMapper extends BaseMapper<RiskLog>, InsertListMapper<RiskLog> {

}
