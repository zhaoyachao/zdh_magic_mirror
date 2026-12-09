package com.zyc.magic_mirror.plugin.calculate.impl;

import cn.hutool.core.util.NumberUtil;
import cn.hutool.core.util.StrUtil;
import com.google.common.collect.Sets;
import com.hubspot.jinjava.Jinjava;
import com.hubspot.jinjava.lib.fn.ELFunctionDefinition;
import com.zyc.magic_mirror.common.entity.DataPipe;
import com.zyc.magic_mirror.common.entity.StrategyInstance;
import com.zyc.magic_mirror.common.util.Const;
import com.zyc.magic_mirror.common.util.DateUtil;
import com.zyc.magic_mirror.common.util.JsonUtil;
import com.zyc.magic_mirror.common.util.LogUtil;
import com.zyc.magic_mirror.plugin.calculate.CalculateResult;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Timestamp;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * TN实现,只做数据流转
 */
public class TnCalculateImpl extends BaseCalculate implements Runnable {
    private static Logger logger= LoggerFactory.getLogger(TnCalculateImpl.class);

    /**
     {
     "strategy_instance": [
     {
     "id" : 1167770916013215744,
     "strategy_context" : "(and)relative(2minute)",
     "group_id" : "1000709645808963584",
     "group_context" : "测试策略组",
     "group_instance_id" : "1167770915568619520",
     "instance_type" : "tn",
     "start_time" : "2023-10-28 10:24:41",
     "end_time" : "2023-01-18 08:00:00",
     "jsmind_data" : "{\"tn_type\":\"relative\",\"type\":\"tn\",\"is_disenable\":\"false\",\"time_out\":\"86400\",\"rule_context\":\"relative(2minute)\",\"positionX\":341,\"rule_id\":\"10f_2cf_807a_e2\",\"tn_unit\":\"minute\",\"positionY\":138,\"is_base\":\"false\",\"tn_value\":\"2\",\"operate\":\"and\",\"touch_type\":\"database\",\"name\":\"(and)relative(2minute)\",\"more_task\":\"tn\",\"id\":\"1167770824732577792\",\"divId\":\"1167770824732577792\",\"depend_level\":\"0\"}",
     "owner" : "zyc",
     "is_delete" : "0",
     "create_time" : "2023-10-28 10:24:42",
     "update_time" : "2023-10-28 10:24:42",
     "expr" : "0 0 * * * ? *",
     "misfire" : "0",
     "priority" : "",
     "status" : "finish",
     "quartz_time" : null,
     "use_quartz_time" : "on",
     "time_diff" : "",
     "schedule_source" : "2",
     "cur_time" : "2023-10-28 10:24:41",
     "run_time" : "2023-10-28 10:24:43",
     "run_jsmind_data" : "{\"tn_type\":\"relative\",\"type\":\"tn\",\"is_disenable\":\"false\",\"time_out\":\"86400\",\"rule_context\":\"relative(2minute)\",\"positionX\":341,\"rule_id\":\"10f_2cf_807a_e2\",\"tn_unit\":\"minute\",\"positionY\":138,\"is_base\":\"false\",\"tn_value\":\"2\",\"operate\":\"and\",\"touch_type\":\"database\",\"name\":\"(and)relative(2minute)\",\"more_task\":\"tn\",\"id\":\"1167770824732577792\",\"divId\":\"1167770824732577792\",\"depend_level\":\"0\"}",
     "next_tasks" : "1167770915996438528",
     "pre_tasks" : "1167770915992244224",
     "is_disenable" : "false",
     "depend_level" : "0",
     "touch_type" : "database",
     "strategy_id" : "1167770824732577792",
     "group_type" : "offline",
     "data_node" : ""
     }
     ]}

     */

    public TnCalculateImpl(Map<String, Object> param, AtomicInteger atomicInteger, Properties dbConfig){
        super(param, atomicInteger, dbConfig);
    }

    @Override
    public String storageMode() {
        return this.dbConfig.getOrDefault("storage.mode", "");
    }

    @Override
    public String getOperate(Map run_jsmind_data) {
        return run_jsmind_data.getOrDefault("operate", "or").toString();
    }

    @Override
    public void process() {
        String logStr="";
        try{

            //获取标签code
            String is_disenable=run_jsmind_data.getOrDefault("is_disenable","false").toString();//true:禁用,false:未禁用
            //调度逻辑时间,毫秒时间戳
            String cur_time= DateUtil.formatTime(strategyLogInfo.getCur_time());

            if(dbConfig==null){
                throw new Exception("标签信息数据库配置异常");
            }
            String base_path=strategyLogInfo.getBase_path();

            //先判断是否满足触发时间
            String taskData = JsonUtil.formatJsonString(this.param);
            StrategyInstance strategyInstance = JsonUtil.toJavaBean(taskData, StrategyInstance.class);

            boolean isCheck = checkTnDepends(strategyInstance);
            if(!isCheck){
                setStatusAndRunJsmindData(strategyLogInfo.getStrategy_instance_id(), Const.STATUS_CHECK_DEP, JsonUtil.formatJsonString(run_jsmind_data));
                return;
            }

            CalculateResult calculateResult = calculateResult(strategyLogInfo, base_path, run_jsmind_data, param, strategyInstanceService);
            Set<DataPipe> rs = calculateResult.getRs();

            if(is_disenable.equalsIgnoreCase("true")){

            }else{

            }

            //tn操作为整体操作,全部成功或者全部失败
            Set<DataPipe> rs_error = Sets.newHashSet();


            writeFileAndPrintLogAndUpdateStatus2Finish(strategyLogInfo, rs, rs_error);
            writeRocksdb(strategyLogInfo.getFile_rocksdb_path(), strategyLogInfo.getStrategy_instance_id(), rs, Const.STATUS_FINISH);
        }catch (Exception e){
            LogUtil.error(strategyLogInfo.getStrategy_id(), strategyLogInfo.getStrategy_instance_id(), e);
            writeEmptyFileAndStatus(strategyLogInfo);
        }finally {

        }
    }

    /**
     * 检查t+n模块是否满足
     * @param si
     */
    public boolean checkTnDepends(StrategyInstance si) throws Exception {
        //1 获取对比时间类型,相对或者绝对
        String tn_type = run_jsmind_data.getOrDefault("tn_type", "").toString();
        String tn_unit = run_jsmind_data.getOrDefault("tn_unit", "").toString();
        String tn_value = run_jsmind_data.getOrDefault("tn_value", "").toString();
        if(StringUtils.isEmpty(tn_value)){
            throw new Exception("tn模块时间参数不可为空");
        }
        //替换时间参数
        Map<String, Object> jinJavaParam = getJinJavaParam(si.getCur_time());
        Jinjava jinjava = DynamicParams();
        tn_value = jinjava.render(tn_value, jinJavaParam);

        Date currentDate = new Date();
        if(tn_type.equalsIgnoreCase(Const.TN_TYPE_RELATIVE)){
            //相对时间
            Timestamp updateTime = null;
            if(StringUtils.isEmpty(si.getPre_tasks())){
                //throw new Exception("tn模块设置相对时间,必须有上游任务");
                //无上游任务获取当前任务开始执行时间
                updateTime = new Timestamp(si.getRun_time().getTime());
            }else{
                String parentId = si.getPre_tasks().split(",")[0];
                List<StrategyInstance> strategyInstances = strategyInstanceService.selectByIds(new String[]{parentId});
                if(strategyInstances == null || strategyInstances.size()==0){
                    throw new Exception("tn模块获取上游任务异常");
                }
                StrategyInstance parentStrategyInstance = strategyInstances.get(0);
                //获取上游执行完成时间
                updateTime = parentStrategyInstance.getUpdate_time();
            }


            if(StringUtils.isEmpty(tn_unit)){
                throw new Exception("tn模块设置相对时间单位为空");
            }
            if(!NumberUtil.isInteger(tn_value)){
                throw new Exception("tn模块设置相对时间必须是整数");
            }
            Timestamp executeTime = null;
            if(tn_unit.equalsIgnoreCase("minute")){
                executeTime = DateUtil.addMinute(DateUtil.formatTime(updateTime), Integer.valueOf(tn_value));
            }else if(tn_unit.equalsIgnoreCase("hour")){
                executeTime =DateUtil.addHour(DateUtil.formatTime(updateTime), Integer.valueOf(tn_value));
            }else if(tn_unit.equalsIgnoreCase("day")){
                executeTime =DateUtil.addDay(DateUtil.formatTime(updateTime), Integer.valueOf(tn_value));
            }

            //此处还少一个之前/之后参数,默认当前只支持之后

            if(currentDate.getTime() >= executeTime.getTime()){
                //校验通过
                return true;
            }
            if(executeTime.getTime() - System.currentTimeMillis() > 1000*60*5 ){
                run_jsmind_data.put(Const.STRATEGY_INSTANCE_DOUBLECHECK_TIME, System.currentTimeMillis()+1000*60*5);
            }else{
                run_jsmind_data.put(Const.STRATEGY_INSTANCE_DOUBLECHECK_TIME, System.currentTimeMillis()+(executeTime.getTime() - System.currentTimeMillis()-1000));
            }
            si.setRun_jsmind_data(JsonUtil.formatJsonString(run_jsmind_data));
            String logStr = StrUtil.format("task: {}, double check time: {}", strategyLogInfo.getStrategy_instance_id(), run_jsmind_data.get(Const.STRATEGY_INSTANCE_DOUBLECHECK_TIME));
            LogUtil.info(strategyLogInfo.getStrategy_id(), strategyLogInfo.getStrategy_instance_id(), logStr);
            return false;

        }else if(tn_type.equalsIgnoreCase(Const.TN_TYPE_ABSOLUTE)){

            long start=0;
            long end=0;
            //绝对时间
            String[] values = tn_value.split(";");
            if(values.length == 1){
                //起始结束一样
                start = DateUtil.pase(values[0], DateUtil.df_time.getPattern()).getTime();
                end = start;
            }else if(values.length != 2){
                throw new Exception("tn模块设置绝对时间必须设置开始和结束2个时间");
            }else{
                start = DateUtil.pase(values[0], DateUtil.df_time.getPattern()).getTime();
                end = DateUtil.pase(values[1], DateUtil.df_time.getPattern()).getTime();
            }

            //只做包含校验
            if(currentDate.getTime()>=start && currentDate.getTime()<=end){
                return true;
            }
            if(start - System.currentTimeMillis() > 1000*60*5 ){
                run_jsmind_data.put(Const.STRATEGY_INSTANCE_DOUBLECHECK_TIME, System.currentTimeMillis()+1000*60*5);
            }else{
                run_jsmind_data.put(Const.STRATEGY_INSTANCE_DOUBLECHECK_TIME, System.currentTimeMillis()+(start - System.currentTimeMillis()-1000));
            }
            si.setRun_jsmind_data(JsonUtil.formatJsonString(run_jsmind_data));
            String logStr = StrUtil.format("task: {}, double check time: {}", strategyLogInfo.getStrategy_instance_id(), run_jsmind_data.get(Const.STRATEGY_INSTANCE_DOUBLECHECK_TIME));
            LogUtil.info(strategyLogInfo.getStrategy_id(), strategyLogInfo.getStrategy_instance_id(), logStr);
            return false;
        }
        return false;
    }

    public static Jinjava DynamicParams(){
        Jinjava jj = new Jinjava();

        jj.getGlobalContext().registerFunction(new ELFunctionDefinition("", "add_day",
                DateUtil.class, "addDay", String.class, Integer.class));
        jj.getGlobalContext().registerFunction(new ELFunctionDefinition("", "add_hour",
                DateUtil.class, "addHour", String.class, Integer.class));
        jj.getGlobalContext().registerFunction(new ELFunctionDefinition("", "add_minute",
                DateUtil.class, "addMinute", String.class, Integer.class));
        jj.getGlobalContext().registerFunction(new ELFunctionDefinition("", "pase",
                DateUtil.class, "pase", String.class, String.class));

        String msg = "目前支持日期操作: {{add_day('2021-12-01 00:00:00', 1)}} => 2021-12-02 00:00:00 ,{{add_hour('2021-12-01 00:00:00', 1)}} => 2021-12-01 01:00:00,{{add_minute('2021-12-01 00:00:00', 1)}} => 2021-12-01 00:01:00, 更多高级函数, 可参考【系统内置参数】点击链接查看具体使用例子";
        logger.info(msg);
        return jj;
    }

}
