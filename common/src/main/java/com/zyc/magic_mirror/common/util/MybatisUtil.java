package com.zyc.magic_mirror.common.util;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.ibatis.io.Resources;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tk.mybatis.mapper.entity.Config;
import tk.mybatis.mapper.mapperhelper.MapperHelper;

import javax.sql.DataSource;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.Properties;

public class MybatisUtil {
    private static final Logger logger = LoggerFactory.getLogger(MybatisUtil.class);

    private static SqlSessionFactory sqlSessionFactory;

    private static String sqlSessionLock = "sql_session_lock";

    /**
     * 外部 conf 目录优先加载配置文件, 不存在时回退 classpath(jar 内/开发环境)
     * 与 ConfigUtil 的 conf/application.properties 加载规则保持一致
     */
    private static InputStream loadConfig(String name) throws IOException {
        File externalFile = new File("conf", name);
        if (externalFile.exists() && externalFile.isFile()) {
            logger.info("加载外部配置文件: {}", externalFile.getPath());
            return new FileInputStream(externalFile);
        }
        logger.info("外部配置文件不存在, 回退 classpath 加载: {}", name);
        return Resources.getResourceAsStream(name);
    }

    private static SqlSessionFactory getSqlSessionFactory() throws IOException {
        if(sqlSessionFactory == null){
            synchronized (sqlSessionLock.intern()){
                if(sqlSessionFactory == null){
                    Properties dbProps = new Properties();
                    dbProps.load(loadConfig("db.properties"));
                    HikariConfig hikariConfig = new HikariConfig(dbProps);
                    DataSource dataSource = new HikariDataSource(hikariConfig);
                    Reader reader = new InputStreamReader(loadConfig("mybatis.cfg.xml"), StandardCharsets.UTF_8);
                    Configuration configuration =  new SqlSessionFactoryBuilder().build(reader).getConfiguration();

                    org.apache.ibatis.mapping.Environment environment = new org.apache.ibatis.mapping.Environment(
                            "development",  // 环境 ID（与 mybatis-config.xml 中一致）
                            new org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory(),  // 事务工厂
                            dataSource  // 注入 HikariCP 数据源
                    );

                    configuration.setEnvironment(environment);

                    // 2. 核心：手动初始化 TKMyBatis MapperHelper（绑定子类 SQL 提供器）
                    MapperHelper mapperHelper = new MapperHelper();
                    Config config = new Config();
                    config.setIDENTITY("MYSQL"); // 适配 MySQL 自增主键
                    mapperHelper.setConfig(config);
                    // 注册通用 Mapper，让 TKMyBatis 绑定正确的子类提供器
                    mapperHelper.registerMapper(tk.mybatis.mapper.common.Mapper.class);
                    // 关键：将 MapperHelper 绑定到 MyBatis 配置
                    mapperHelper.processConfiguration(configuration);

                    sqlSessionFactory = new SqlSessionFactoryBuilder().build(configuration);
                }
            }
        }
        return sqlSessionFactory;
    }

    public static SqlSession getSqlSession() throws IOException{
        //填写参数 true表示事务自动提交
        return getSqlSessionFactory().openSession(true);
    }
}