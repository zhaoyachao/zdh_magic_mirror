package com.zyc.magic_mirror.plugin.dao;

import com.zyc.magic_mirror.common.entity.FilterInfo;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import tk.mybatis.mapper.common.BaseMapper;


public interface FilterMapper extends BaseMapper<FilterInfo> {

    @Select({
            "select * from filter_info where filter_code = #{filter_code} and product_code= #{product_code} and is_delete=0"
    })
    public FilterInfo selectByFileCode(@Param("product_code") String product_code, @Param("filter_code") String filter_code);
}
