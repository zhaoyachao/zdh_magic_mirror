package com.zyc.magic_mirror.ship.service;

import com.zyc.magic_mirror.ship.entity.StrategyGroupExecuteInfo;

import java.util.List;

public interface StrategyService {

    public List<StrategyGroupExecuteInfo> selectBySceneAndDataNode(String scene, String product_code, String data_node);

}
