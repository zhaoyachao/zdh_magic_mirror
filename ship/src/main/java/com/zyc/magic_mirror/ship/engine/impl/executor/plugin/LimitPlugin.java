package com.zyc.magic_mirror.ship.engine.impl.executor.plugin;

import com.zyc.magic_mirror.common.entity.StrategyInstance;
import com.zyc.magic_mirror.common.redis.JedisPoolUtil;
import com.zyc.magic_mirror.common.util.JsonUtil;
import com.zyc.magic_mirror.ship.common.Const;
import com.zyc.magic_mirror.ship.disruptor.ShipEvent;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * 频次插件
 */
public class LimitPlugin implements Plugin{
    private static Logger logger= LoggerFactory.getLogger(LimitPlugin.class);
    private String rule_id;
    private Map<String, Object> run_jsmind_data;
    private StrategyInstance strategyInstance;
    private ShipEvent shipEvent;
    private Map<String, Object> user_param;

    public LimitPlugin(String rule_id, Map<String, Object> run_jsmind_data, StrategyInstance strategyInstance, ShipEvent shipEvent, Map<String, Object> user_param){
        this.rule_id = rule_id;
        this.run_jsmind_data = run_jsmind_data;
        this.strategyInstance = strategyInstance;
        this.shipEvent = shipEvent;
        this.user_param = user_param;
    }

    @Override
    public String getName() {
        return "limit_n_m";
    }

    @Override
    public boolean execute() throws Exception {
        try{
            List<Map<String, Object>> rule_params = JsonUtil.toJavaListMap((run_jsmind_data).get("rule_param").toString());

            Properties props = new Properties();

            for (Map<String,Object> param: rule_params){
                String key = param.get("param_code").toString();
                String value = param.getOrDefault("param_value", "").toString();
                if(!StringUtils.isEmpty(value)){
                    props.put(key, value);
                }
            }

            //频次 N 时间单位(秒)内 M 次
            String n_value = props.getOrDefault("n_value", "").toString();
            String m_value = props.getOrDefault("m_value", "").toString();

            //先判断是否tn触发, 如果tn触发,且之前执行过, 则返回true
            if(StringUtils.isNotEmpty(shipEvent.getInputParam().getTrigger_type()) && shipEvent.getInputParam().getTrigger_type().equalsIgnoreCase(Const.TRIGGER_TYPE_TN)){
                if(shipEvent.getRunParam().containsKey("limit_n_m_result:"+strategyInstance.getId())){
                    String result =shipEvent.getRunParam().get("limit_n_m_result:"+strategyInstance.getId()).toString();
                    if(Long.valueOf(result) > Long.valueOf(m_value)){
                        return false;
                    }
                    return true;
                }
            }

            String key = "limit:"+strategyInstance.getGroup_instance_id()+":"+shipEvent.getInputParam().getUid();
            long increment = JedisPoolUtil.redisClient().increment(key);
            if(increment == 1){
                //设置过期时间
                JedisPoolUtil.redisClient().expire(key, Long.valueOf(n_value));
            }
            shipEvent.getRunParam().put("limit_n_m_result:"+strategyInstance.getId(), increment);
            if(increment > Long.valueOf(m_value)){
                return false;
            }
            return true;
        }catch (Exception e){
            logger.error("ship plugin kafka error: ", e);
        }finally {

        }
        return false;
    }
}
