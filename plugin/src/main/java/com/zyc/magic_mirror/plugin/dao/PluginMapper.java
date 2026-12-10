package com.zyc.magic_mirror.plugin.dao;

import com.zyc.magic_mirror.common.entity.PluginInfo;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import tk.mybatis.mapper.common.BaseMapper;


public interface PluginMapper extends BaseMapper<PluginInfo> {

    @Select({
            "select * from plugin_info where product_code = #{product_code} and plugin_code = #{plugin_code} and is_delete=0"
    })
    public PluginInfo selectByPluginCode(@Param("product_code") String product_code, @Param("plugin_code") String plugin_code);
}
