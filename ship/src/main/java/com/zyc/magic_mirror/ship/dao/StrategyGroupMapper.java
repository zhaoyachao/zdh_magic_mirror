package com.zyc.magic_mirror.ship.dao;

import com.zyc.magic_mirror.common.entity.StrategyGroupInstance;
import com.zyc.magic_mirror.common.entity.StrategyInstance;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;


public interface StrategyGroupMapper {

    @Select({
            "select * from strategy_group_instance where group_type='online' and status='sub_task_dispatch'"
    })
    public List<StrategyGroupInstance> selectByOnlineAndStatusDispatch();

    @Select({
            "select * from strategy_instance where group_instance_id=#{group_instance_id}"
    })
    public List<StrategyInstance> selectStrategys(@Param("group_instance_id") String group_instance_id);

    @Update({
            "update strategy_instance set status='killed' where group_type='online' and status='kill'"
    })
    public int update2Killed();
}
