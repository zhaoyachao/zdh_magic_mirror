package com.zyc.magic_mirror.common.util;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.RemovalListener;
import com.google.common.cache.RemovalNotification;
import org.apache.http.Header;
import org.apache.http.HttpEntity;
import org.apache.http.HttpHost;
import org.apache.http.NameValuePair;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.client.CookieStore;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.entity.UrlEncodedFormEntity;
import org.apache.http.client.methods.*;
import org.apache.http.client.protocol.HttpClientContext;
import org.apache.http.client.utils.URIBuilder;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.entity.mime.HttpMultipartMode;
import org.apache.http.entity.mime.MultipartEntityBuilder;
import org.apache.http.impl.client.BasicCookieStore;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;
import org.apache.http.impl.cookie.BasicClientCookie;
import org.apache.http.message.BasicNameValuePair;
import org.apache.http.util.EntityUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * 优化的HTTP工具类，支持连接池和自动重试机制,日志等
 */
public class HttpUtil {

    private static Logger logger = LoggerFactory.getLogger(HttpUtil.class);
    // 使用配置类管理参数
    private static final HttpPoolConfig config = HttpPoolConfig.getInstance();

    private static PoolingHttpClientConnectionManager connectionManager;
    private static CloseableHttpClient httpClient;
    private CloseableHttpClient httpClientCustom;
    private Map<String, String> cookieCustom = new HashMap<>();
    private Map<String, String> headersCustom = new HashMap<>();
    private boolean enableResultLog = true;

    public static String CONTENT_TYPE="Content-Type";

    /** 请求体日志最大长度, 超出截断, 防止大报文刷爆日志 */
    private static final int BODY_LOG_MAX_LENGTH = 20480;

    /**
     * 请求体日志临时存储(ThreadLocal): 调用链入口(postJSON/postForm/putJSON)将原始参数set进来,
     * postRequest/putRequest日志块读取(读后即清, 防止线程复用残留), 避免原始参数通过方法签名层层透传,
     * 日志全程不读取entity, 避免流式entity被消耗导致发送空body
     */
    private static final ThreadLocal<String> BODY_LOG_HOLDER = new ThreadLocal<>();

    /**
     * 表单参数转日志字符串(k1=v1&k2=v2形式), 供请求体日志直接使用原始参数
     */
    private static String formToLogString(List<NameValuePair> parametersBody) {
        if (parametersBody == null || parametersBody.isEmpty()) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (NameValuePair pair : parametersBody) {
            if (sb.length() > 0) {
                sb.append("&");
            }
            sb.append(pair.getName()).append("=").append(pair.getValue());
        }
        return sb.toString();
    }

    /**
     * 响应体日志截断, 防止大响应刷爆日志
     */
    private static String truncateForLog(String content) {
        if (content == null || content.length() <= BODY_LOG_MAX_LENGTH) {
            return content;
        }
        return content.substring(0, BODY_LOG_MAX_LENGTH) + "...(截断, 总长" + content.length() + "字符)";
    }

    public HttpUtil() {
    }

    public HttpUtil(boolean enableResultLog) {
        this.enableResultLog = enableResultLog;
    }

    public HttpUtil(Map<String, String> headersCustom, Map<String, String> cookieCustom, boolean enableResultLog) {
        this.headersCustom = headersCustom;
        this.cookieCustom = cookieCustom;
        this.enableResultLog = enableResultLog;
    }

    public HttpUtil(CloseableHttpClient httpClientCustom, Map<String, String> headersCustom, Map<String, String> cookieCustom, boolean enableResultLog) {
        this.httpClientCustom = httpClientCustom;
        this.headersCustom = headersCustom;
        this.cookieCustom = cookieCustom;
        this.enableResultLog = enableResultLog;
    }

    static {
        initHttpClient();
    }

    /**
     * 初始化连接池和HttpClient
     */
    private static synchronized void initHttpClient() {
        if (connectionManager == null) {
            connectionManager = new PoolingHttpClientConnectionManager();
            // 设置整个连接池最大连接数
            connectionManager.setMaxTotal(config.getMaxTotal());
            // 设置每个路由的最大连接数
            connectionManager.setDefaultMaxPerRoute(config.getMaxPerRoute());

            // 配置连接池定时清理空闲和过期连接
            connectionManager.closeExpiredConnections();
            connectionManager.closeIdleConnections(config.getEvictIdleTime(), TimeUnit.MILLISECONDS);
        }

        if (httpClient == null) {
            // 配置重试策略
            HttpRequestRetryStrategy retryStrategy = new HttpRequestRetryStrategy(
                    config.getRetryCount(), config.getRetryInterval());

            httpClient = HttpClients.custom()
                    .setConnectionManager(connectionManager)
                    .setConnectionManagerShared(true)  // 核心修复
                    // 后台定时清理过期与空闲连接, 防止对端已关闭的半开连接被复用导致NoHttpResponseException
                    .evictExpiredConnections()
                    .evictIdleConnections(config.getEvictIdleTime(), TimeUnit.MILLISECONDS)
                    .setRetryHandler(retryStrategy)
                    .setDefaultRequestConfig(RequestConfig.custom()
                            .setConnectTimeout(config.getConnectionTimeout())
                            .setSocketTimeout(config.getSocketTimeout())
                            .setConnectionRequestTimeout(config.getConnectionRequestTimeout()) // 从连接池获取连接的超时时间
                            .build())
                    .build();
        }
    }

    /**
     * 获取连接池统计信息
     */
    public static String getPoolStats() {
        if (connectionManager == null) {
            return "Connection pool not initialized";
        }
        org.apache.http.pool.PoolStats stats = connectionManager.getTotalStats();
        return String.format("Total: %d, Available: %d, Leased: %d, Pending: %d, Max: %d",
                stats.getLeased() + stats.getAvailable() + stats.getPending(),
                stats.getAvailable(),
                stats.getLeased(),
                stats.getPending(),
                connectionManager.getMaxTotal());
    }

    /**
     * 发送GET请求（支持重试）
     * 默认不重试
     */
    public String getRequest(String path, List<NameValuePair> parametersBody) throws Exception {
        return getRequest(path, parametersBody, null, null);
    }

    /**
     * 发送POST请求（表单形式）
     * 默认不重试
     */
    public String postForm(String path, List<NameValuePair> parametersBody) throws Exception {
        return postForm(path, parametersBody, null, null);
    }

    /**
     * 发送POST请求（表单形式）
     * 默认不重试
     */
    public String postForm(String path, List<NameValuePair> parametersBody, Map<String, String> header,
                           Map<String, String> cookie) throws Exception {
        HttpEntity entity = new UrlEncodedFormEntity(parametersBody, StandardCharsets.UTF_8);
        // header 允许为null, 判空防止NPE
        if (header == null) {
            header = new HashMap<>();
        }
        if (!header.containsKey(CONTENT_TYPE) && !headersCustom.containsKey(CONTENT_TYPE)) {
            header.put(CONTENT_TYPE, "application/x-www-form-urlencoded");
        }
        // 请求体日志通过ThreadLocal传递原始参数, 不读取entity避免流被消耗
        BODY_LOG_HOLDER.set(formToLogString(parametersBody));
        try {
            return postRequest(path, entity, header, cookie);
        } finally {
            BODY_LOG_HOLDER.remove();
        }
    }

    /**
     * 发送POST请求（JSON形式）
     * 默认不重试
     */
    public String postJSON(String path, String json) throws Exception {
        return postJSON(path, json, null, null);
    }

    /**
     * 默认不重试
     * @param path
     * @param json
     * @param header
     * @param cookie
     * @return
     * @throws Exception
     */
    public String postJSON(String path, String json, Map<String, String> header,
                           Map<String, String> cookie) throws Exception {
        StringEntity entity = new StringEntity(json, StandardCharsets.UTF_8);
        // 请求体日志通过ThreadLocal传递原始json, 不读取entity避免流被消耗
        BODY_LOG_HOLDER.set(json);
        try {
            if (header == null) {
                header = new HashMap<>();
            }
            if(!header.containsKey(CONTENT_TYPE) && !headersCustom.containsKey(CONTENT_TYPE)){
                header.put(CONTENT_TYPE, "application/json");
            }
            return postRequest(path, entity, header, cookie);
        } finally {
            BODY_LOG_HOLDER.remove();
        }
    }

    /**
     * 默认不重试
     * @param path
     * @param parametersBody
     * @param header
     * @param cookie
     * @return
     * @throws Exception
     */
    public String getRequest(String path, List<NameValuePair> parametersBody, Map<String, String> header,
                             Map<String, String> cookie) throws Exception {
        URIBuilder uriBuilder = new URIBuilder(path);
        if (parametersBody != null && !parametersBody.isEmpty()) {
            uriBuilder.setParameters(parametersBody);
        }
        String fullUrl = uriBuilder.build().toString();

        long startTime = System.currentTimeMillis();
        try {
            HttpGet get = new HttpGet(fullUrl);

            HttpClientContext context = HttpClientContext.create();
            setCookie(context, cookie);
            setHeader(get, header);

            // 构建请求日志信息
            StringBuilder requestLog = new StringBuilder("HTTP请求 - ")
                    .append("Method: GET, ")
                    .append("URL: ").append(fullUrl);

            // 记录实际设置的请求头
            Header[] allHeaders = get.getAllHeaders();
            Map<String, String> actualHeaders = new HashMap<>();
            for (Header h : allHeaders) {
                actualHeaders.put(h.getName(), h.getValue());
            }

            if (!actualHeaders.isEmpty()) {
                requestLog.append(", Headers: ").append(actualHeaders);
            }

            CookieStore cookieStore = context.getCookieStore();
            if (cookieStore != null && !cookieStore.getCookies().isEmpty()) {
                Map<String, String> actualCookies = new HashMap<>();
                for (org.apache.http.cookie.Cookie c : cookieStore.getCookies()) {
                    actualCookies.put(c.getName(), c.getValue());
                }
                requestLog.append(", Cookies: ").append(actualCookies);
            }

            // 记录请求体内容

            logger.info(requestLog.toString());

            CloseableHttpClient client = httpClient;

            if(httpClientCustom != null){
                client = httpClientCustom;
            }

            try (CloseableHttpResponse response = client.execute(get)) {
                int code = response.getStatusLine().getStatusCode();
                String responseBody = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
                // 构建响应日志信息
                String responseLog = String.format("HTTP响应 - URL: %s, Status: %d, Response: %s",
                        fullUrl, code, enableResultLog ? truncateForLog(responseBody) : "响应日志关闭");

                if (code >= 400) {
                    String errorLog = String.format("HTTP请求失败 - URL: %s, Status: %d, Error: %s",
                            fullUrl, code, responseBody);
                    logger.error(errorLog);
                    throw new RuntimeException("HTTP请求失败，状态码: " + code + "，响应: " + responseBody);
                }
                long endTime = System.currentTimeMillis();
                long duration = endTime - startTime;
                String timedResponseLog = String.format("%s, Time: %dms", responseLog, duration);
                logger.info(timedResponseLog);
                return responseBody;
            }
        } catch (Exception e) {
            long endTime = System.currentTimeMillis();
            long duration = endTime - startTime;
            logger.error("HTTP请求异常 - URL: " + fullUrl + ", Time: " + duration + "ms", e);
            throw e;
        }
    }

    /**
     * 发送GET请求下载文件,返回原始字节内容
     * @param path 请求地址
     * @param parametersBody 查询参数,可为null
     * @return 文件字节内容
     * @throws Exception
     */
    public byte[] downloadFile(String path, List<NameValuePair> parametersBody) throws Exception {
        URIBuilder uriBuilder = new URIBuilder(path);
        if(parametersBody != null){
            uriBuilder.setParameters(parametersBody);
        }
        String fullUrl = uriBuilder.build().toString();

        long startTime = System.currentTimeMillis();
        logger.info("HTTP请求 - Method: GET(download), URL: {}", fullUrl);
        try {
            HttpGet get = new HttpGet(fullUrl);

            HttpClientContext context = HttpClientContext.create();
            setCookie(context, null);
            setHeader(get, null);

            // 构建请求日志信息
            StringBuilder requestLog = new StringBuilder("HTTP请求 - ")
                    .append("Method: GET(download), ")
                    .append("URL: ").append(fullUrl);

            // 记录实际设置的请求头
            Header[] allHeaders = get.getAllHeaders();
            Map<String, String> actualHeaders = new HashMap<>();
            for (Header h : allHeaders) {
                actualHeaders.put(h.getName(), h.getValue());
            }

            if (!actualHeaders.isEmpty()) {
                requestLog.append(", Headers: ").append(actualHeaders);
            }

            CookieStore cookieStore = context.getCookieStore();
            if (cookieStore != null && !cookieStore.getCookies().isEmpty()) {
                Map<String, String> actualCookies = new HashMap<>();
                for (org.apache.http.cookie.Cookie c : cookieStore.getCookies()) {
                    actualCookies.put(c.getName(), c.getValue());
                }
                requestLog.append(", Cookies: ").append(actualCookies);
            }

            logger.info( requestLog.toString());

            CloseableHttpClient client = httpClient;
            if(httpClientCustom != null){
                client = httpClientCustom;
            }

            try (CloseableHttpResponse response = client.execute(get, context)) {
                int code = response.getStatusLine().getStatusCode();
                HttpEntity entity = response.getEntity();

                if (code >= 400) {
                    String responseBody = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);
                    String errorLog = String.format("HTTP请求失败 - URL: %s, Status: %d, Error: %s",
                            fullUrl, code, responseBody);
                    logger.error(errorLog);
                    throw new Exception("HTTP请求失败，状态码: " + code + "，响应: " + responseBody);
                }
                // 直接拿到原始byte数组，二进制无损
                byte[] fileBytes = EntityUtils.toByteArray(entity);
                // 构建响应日志信息
                String responseLog = String.format("HTTP响应 - URL: %s, Status: %d, Response: %s",
                        fullUrl, code, enableResultLog ? String.valueOf(fileBytes == null ? 0 : fileBytes.length) : "响应日志关闭");
                long endTime = System.currentTimeMillis();
                long duration = endTime - startTime;
                String timedResponseLog = String.format("%s, Time: %dms", responseLog, duration);
                logger.info(timedResponseLog);
                return fileBytes;
            }
        } catch (Exception e) {
            logger.error("HTTP请求异常 - URL: " + fullUrl + ", Time: " + (System.currentTimeMillis() - startTime) + "ms", e);
            throw e;
        }
    }



    private String postRequest(String path, HttpEntity entity, Map<String, String> header,
                               Map<String, String> cookie) throws Exception {
        long startTime = System.currentTimeMillis();
        try {
            HttpPost post = new HttpPost(path);
            post.setEntity(entity);
            // 设置请求头
            HttpClientContext context = HttpClientContext.create();
            setCookie(context, cookie);
            setHeader(post, header);

            // 构建请求日志信息
            StringBuilder requestLog = new StringBuilder("HTTP请求 - ")
                    .append("Method: POST, ")
                    .append("URL: ").append(path);

            // 记录实际设置的请求头
            Header[] allHeaders = post.getAllHeaders();
            Map<String, String> actualHeaders = new HashMap<>();
            for (Header h : allHeaders) {
                actualHeaders.put(h.getName(), h.getValue());
            }

            if (!actualHeaders.isEmpty()) {
                requestLog.append(", Headers: ").append(actualHeaders);
            }

            CookieStore cookieStore = context.getCookieStore();
            if (cookieStore != null && !cookieStore.getCookies().isEmpty()) {
                Map<String, String> actualCookies = new HashMap<>();
                for (org.apache.http.cookie.Cookie c : cookieStore.getCookies()) {
                    actualCookies.put(c.getName(), c.getValue());
                }
                requestLog.append(", Cookies: ").append(actualCookies);
            }

            // 记录请求体内容: 读取入口set的原始参数(读后即清防线程残留), 不读取entity避免流被消耗
            String bodyForLog = BODY_LOG_HOLDER.get();
            BODY_LOG_HOLDER.remove();
            if (bodyForLog != null && !bodyForLog.isEmpty()) {
                requestLog.append(", Body: ").append(truncateForLog(bodyForLog));
            }

            logger.info( requestLog.toString());

            CloseableHttpClient client = httpClient;

            if(httpClientCustom != null){
                client = httpClientCustom;
            }

            try (CloseableHttpResponse response = client.execute(post, context)) {
                int code = response.getStatusLine().getStatusCode();
                String responseBody = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);

                // 构建响应日志信息
                String responseLog = String.format("HTTP响应 - URL: %s, Status: %d, Response: %s",
                        path, code, enableResultLog ? truncateForLog(responseBody) : "响应日志关闭");

                if (code >= 400) {
                    String errorLog = String.format("HTTP请求失败 - URL: %s, Status: %d, Error: %s",
                            path, code, responseBody);
                    logger.error(errorLog);
                    throw new Exception(responseBody);
                }

                long endTime = System.currentTimeMillis();
                long duration = endTime - startTime;
                String timedResponseLog = String.format("%s, Time: %dms", responseLog, duration);
                logger.info(timedResponseLog);
                return responseBody;
            }
        } catch (Exception e) {
            long endTime = System.currentTimeMillis();
            long duration = endTime - startTime;
            logger.error("HTTP请求异常 - URL: " + path + ", Time: " + duration + "ms", e);
            throw e;
        }
    }

    /**
     * PATCH请求
     */
    public String patchRequest(String path, List<NameValuePair> parametersBody) throws Exception {
        long startTime = System.currentTimeMillis();
        try {
            HttpPatch patch = new HttpPatch(path);
            // parametersBody 允许为null, 兜底空列表防止NPE
            HttpEntity entity = new UrlEncodedFormEntity(
                    parametersBody == null ? new ArrayList<NameValuePair>() : parametersBody, StandardCharsets.UTF_8);
            patch.setEntity(entity);

            // 设置请求头
            HttpClientContext context = HttpClientContext.create();
            setCookie(context, null);
            setHeader(patch, null);

            // 构建请求日志信息
            StringBuilder requestLog = new StringBuilder("HTTP请求 - ")
                    .append("Method: PATCH, ")
                    .append("URL: ").append(path);

            // 记录实际设置的请求头
            Header[] allHeaders = patch.getAllHeaders();
            Map<String, String> actualHeaders = new HashMap<>();
            for (Header h : allHeaders) {
                actualHeaders.put(h.getName(), h.getValue());
            }

            if (!actualHeaders.isEmpty()) {
                requestLog.append(", Headers: ").append(actualHeaders);
            }

            CookieStore cookieStore = context.getCookieStore();
            if (cookieStore != null && !cookieStore.getCookies().isEmpty()) {
                Map<String, String> actualCookies = new HashMap<>();
                for (org.apache.http.cookie.Cookie c : cookieStore.getCookies()) {
                    actualCookies.put(c.getName(), c.getValue());
                }
                requestLog.append(", Cookies: ").append(actualCookies);
            }

            // 记录请求体内容: 直接使用调用方传递的原始参数, 不读取entity避免流被消耗
            String patchBodyLog = formToLogString(parametersBody);
            if (!patchBodyLog.isEmpty()) {
                requestLog.append(", Body: ").append(truncateForLog(patchBodyLog));
            }

            logger.info(requestLog.toString());

            CloseableHttpClient client = httpClient;

            if(httpClientCustom != null){
                client = httpClientCustom;
            }

            try (CloseableHttpResponse response = client.execute(patch, context)) {
                int code = response.getStatusLine().getStatusCode();
                String responseBody = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);

                // 构建响应日志信息
                String responseLog = String.format("HTTP响应 - URL: %s, Status: %d, Response: %s",
                        path, code, enableResultLog ? truncateForLog(responseBody) : "响应日志关闭");

                if (code >= 400) {
                    String errorLog = String.format("HTTP请求失败 - URL: %s, Status: %d, Error: %s",
                            path, code, responseBody);
                    logger.error(errorLog);
                    throw new Exception(responseBody);
                }

                long endTime = System.currentTimeMillis();
                long duration = endTime - startTime;
                String timedResponseLog = String.format("%s, Time: %dms", responseLog, duration);
                logger.info(timedResponseLog);
                return responseBody;
            }
        } catch (Exception e) {
            long endTime = System.currentTimeMillis();
            long duration = endTime - startTime;
            logger.error("HTTP请求异常 - URL: " + path + ", Time: " + duration + "ms", e);
            throw e;
        }
    }

    public String putJSON(String path, String json) throws Exception {
        StringEntity entity = new StringEntity(json, StandardCharsets.UTF_8);
        // 请求体日志通过ThreadLocal传递原始json, 不读取entity避免流被消耗
        BODY_LOG_HOLDER.set(json);
        try {
            Map<String, String> header = new HashMap<>();
            if(!header.containsKey(CONTENT_TYPE) && !headersCustom.containsKey(CONTENT_TYPE)){
                header.put(CONTENT_TYPE, "application/json");
            }
            return putRequest(path, entity, null, null);
        } finally {
            BODY_LOG_HOLDER.remove();
        }
    }

    public String putJSON(String path, String json, Map<String, String> header,
                          Map<String, String> cookie) throws Exception {
        StringEntity entity = new StringEntity(json, StandardCharsets.UTF_8);
        // 请求体日志通过ThreadLocal传递原始json, 不读取entity避免流被消耗
        BODY_LOG_HOLDER.set(json);
        try {
            if (header == null) {
                header = new HashMap<>();
            }
            if (!header.containsKey(CONTENT_TYPE)) {
                header.put(CONTENT_TYPE, "application/json");
            }
            return putRequest(path, entity, header, cookie);
        } finally {
            BODY_LOG_HOLDER.remove();
        }
    }

    private String putRequest(String path, HttpEntity entity, Map<String, String> header,
                              Map<String, String> cookie) throws Exception {
        long startTime = System.currentTimeMillis();
        try {
            HttpPut put = new HttpPut(path);
            put.setEntity(entity);
            // 设置请求头
            HttpClientContext context = HttpClientContext.create();
            setCookie(context, cookie);
            setHeader(put, header);

            // 构建请求日志信息
            StringBuilder requestLog = new StringBuilder("HTTP请求 - ")
                    .append("Method: PUT, ")
                    .append("URL: ").append(path);

            // 记录实际设置的请求头
            Header[] allHeaders = put.getAllHeaders();
            Map<String, String> actualHeaders = new HashMap<>();
            for (Header h : allHeaders) {
                actualHeaders.put(h.getName(), h.getValue());
            }

            if (!actualHeaders.isEmpty()) {
                requestLog.append(", Headers: ").append(actualHeaders);
            }

            CookieStore cookieStore = context.getCookieStore();
            if (cookieStore != null && !cookieStore.getCookies().isEmpty()) {
                Map<String, String> actualCookies = new HashMap<>();
                for (org.apache.http.cookie.Cookie c : cookieStore.getCookies()) {
                    actualCookies.put(c.getName(), c.getValue());
                }
                requestLog.append(", Cookies: ").append(actualCookies);
            }

            // 记录请求体内容: 读取入口set的原始参数(读后即清防线程残留), 不读取entity避免流被消耗
            String bodyForLog = BODY_LOG_HOLDER.get();
            BODY_LOG_HOLDER.remove();
            if (bodyForLog != null && !bodyForLog.isEmpty()) {
                requestLog.append(", Body: ").append(truncateForLog(bodyForLog));
            }

            logger.info( requestLog.toString());

            CloseableHttpClient client = httpClient;

            if(httpClientCustom != null){
                client = httpClientCustom;
            }

            try (CloseableHttpResponse response = client.execute(put, context)) {
                int code = response.getStatusLine().getStatusCode();
                String responseBody = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);

                // 构建响应日志信息
                String responseLog = String.format("HTTP响应 - URL: %s, Status: %d, Response: %s",
                        path, code, enableResultLog ? truncateForLog(responseBody) : "响应日志关闭");

                if (code >= 400) {
                    String errorLog = String.format("HTTP请求失败 - URL: %s, Status: %d, Error: %s",
                            path, code, responseBody);
                    logger.error(errorLog);
                    throw new Exception(responseBody);
                }

                long endTime = System.currentTimeMillis();
                long duration = endTime - startTime;
                String timedResponseLog = String.format("%s, Time: %dms", responseLog, duration);
                logger.info(timedResponseLog);
                return responseBody;
            }
        } catch (Exception e) {
            long endTime = System.currentTimeMillis();
            long duration = endTime - startTime;
            logger.error("HTTP请求异常 - URL: " + path + ", Time: " + duration + "ms", e);
            throw e;
        }
    }

    /**
     * POST文件上传请求(multipart/form-data)
     * 注意: multipart不能手动设置Content-Type请求头,否则会丢失boundary;
     * 请求体为二进制文件,不做日志打印
     * @param path 请求地址
     * @param file 待上传文件
     * @param fileParamName 服务端接收文件的表单参数名
     * @return 响应内容
     */
    public String postFile(String path, File file, String fileParamName, Map<String, String> params) throws Exception {
        long startTime = System.currentTimeMillis();
        try {

            HttpPost post = new HttpPost(path);
            MultipartEntityBuilder builder = MultipartEntityBuilder.create()
                    .setCharset(StandardCharsets.UTF_8)
                    .addBinaryBody(fileParamName, file, ContentType.DEFAULT_BINARY, file.getName());

            if (params != null && !params.isEmpty()) {
                for (Map.Entry<String, String> entry : params.entrySet()) {
                    builder.addTextBody(entry.getKey(), entry.getValue());
                }
            }
            HttpEntity entity = builder.build();
            post.setEntity(entity);

            // 设置请求头
            HttpClientContext context = HttpClientContext.create();
            setCookie(context, null);
            setHeader(post, null);

            // 构建请求日志信息
            StringBuilder requestLog = new StringBuilder("HTTP请求 - ")
                    .append("Method: POST, ")
                    .append("URL: ").append(path);

            // 记录实际设置的请求头
            Header[] allHeaders = post.getAllHeaders();
            Map<String, String> actualHeaders = new HashMap<>();
            for (Header h : allHeaders) {
                actualHeaders.put(h.getName(), h.getValue());
            }

            if (!actualHeaders.isEmpty()) {
                requestLog.append(", Headers: ").append(actualHeaders);
            }

            CookieStore cookieStore = context.getCookieStore();
            if (cookieStore != null && !cookieStore.getCookies().isEmpty()) {
                Map<String, String> actualCookies = new HashMap<>();
                for (org.apache.http.cookie.Cookie c : cookieStore.getCookies()) {
                    actualCookies.put(c.getName(), c.getValue());
                }
                requestLog.append(", Cookies: ").append(actualCookies);
            }

            logger.info( requestLog.toString());

            CloseableHttpClient client = httpClient;
            if (httpClientCustom != null) {
                client = httpClientCustom;
            }

            try (CloseableHttpResponse response = client.execute(post, context)) {
                int code = response.getStatusLine().getStatusCode();
                String responseBody = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);

                // 构建响应日志信息
                String responseLog = String.format("HTTP响应 - URL: %s, Status: %d, Response: %s",
                        path, code, enableResultLog ? truncateForLog(responseBody) : "响应日志关闭");

                if (code >= 400) {
                    String errorLog = String.format("HTTP请求失败 - URL: %s, Status: %d, Error: %s",
                            path, code, responseBody);
                    logger.error(errorLog);
                    throw new Exception(responseBody);
                }

                long endTime = System.currentTimeMillis();
                long duration = endTime - startTime;
                String timedResponseLog = String.format("%s, Time: %dms", responseLog, duration);
                logger.info(timedResponseLog);
                return responseBody;
            }
        } catch (Exception e) {
            long endTime = System.currentTimeMillis();
            logger.error("HTTP请求异常 - URL: " + path + ", Time: " + (endTime - startTime) + "ms", e);
            throw e;
        }
    }

    /**
     * 发送POST文件上传请求(multipart/form-data), 以字节数组作为文件内容, multipart实体由本方法统一构建
     * 注意: 统一使用RFC6532模式保证UTF-8文件名, 且不调用setCharset, 避免Content-Type附加
     * "; charset=UTF-8"后缀导致企微解析boundary失败报44001 empty media data
     * @param path 请求地址
     * @param fileBytes 文件内容字节
     * @param fileName 上传文件名(含扩展名)
     * @param mimeType 文件MIME类型, 为null/空时默认application/octet-stream
     * @param textParts 附加文本表单字段(如微信视频description), 值以application/json编码, 可为null
     * @return 响应内容
     */
    public String postFile(String path, byte[] fileBytes, String fileName, String mimeType,
                           Map<String, String> textParts) throws Exception {
        ContentType contentType = (mimeType == null || mimeType.isEmpty())
                ? ContentType.DEFAULT_BINARY : ContentType.create(mimeType);
        MultipartEntityBuilder builder = MultipartEntityBuilder.create()
                .setMode(HttpMultipartMode.RFC6532)
                .addBinaryBody("media", fileBytes, contentType, fileName);
        if (textParts != null && !textParts.isEmpty()) {
            for (Map.Entry<String, String> entry : textParts.entrySet()) {
                builder.addTextBody(entry.getKey(), entry.getValue(), ContentType.APPLICATION_JSON);
            }
        }
        return postFile(path, builder.build());
    }

    private String postFile(String path, HttpEntity entity) throws Exception {
        long startTime = System.currentTimeMillis();
        try {

            HttpPost post = new HttpPost(path);
            post.setEntity(entity);

            // 设置请求头
            HttpClientContext context = HttpClientContext.create();
            setCookie(context, null);
            setHeader(post, null);

            // 构建请求日志信息
            StringBuilder requestLog = new StringBuilder("HTTP请求 - ")
                    .append("Method: POST, ")
                    .append("URL: ").append(path);

            // 记录实际设置的请求头
            Header[] allHeaders = post.getAllHeaders();
            Map<String, String> actualHeaders = new HashMap<>();
            for (Header h : allHeaders) {
                actualHeaders.put(h.getName(), h.getValue());
            }

            if (!actualHeaders.isEmpty()) {
                requestLog.append(", Headers: ").append(actualHeaders);
            }

            CookieStore cookieStore = context.getCookieStore();
            if (cookieStore != null && !cookieStore.getCookies().isEmpty()) {
                Map<String, String> actualCookies = new HashMap<>();
                for (org.apache.http.cookie.Cookie c : cookieStore.getCookies()) {
                    actualCookies.put(c.getName(), c.getValue());
                }
                requestLog.append(", Cookies: ").append(actualCookies);
            }

            logger.info( requestLog.toString());

            CloseableHttpClient client = httpClient;
            if (httpClientCustom != null) {
                client = httpClientCustom;
            }

            try (CloseableHttpResponse response = client.execute(post, context)) {
                int code = response.getStatusLine().getStatusCode();
                String responseBody = EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8);

                // 构建响应日志信息
                String responseLog = String.format("HTTP响应 - URL: %s, Status: %d, Response: %s",
                        path, code, enableResultLog ? truncateForLog(responseBody) : "响应日志关闭");

                if (code >= 400) {
                    String errorLog = String.format("HTTP请求失败 - URL: %s, Status: %d, Error: %s",
                            path, code, responseBody);
                    logger.error(errorLog);
                    throw new Exception(responseBody);
                }

                long endTime = System.currentTimeMillis();
                long duration = endTime - startTime;
                String timedResponseLog = String.format("%s, Time: %dms", responseLog, duration);
                logger.info(timedResponseLog);
                return responseBody;
            }
        } catch (Exception e) {
            long endTime = System.currentTimeMillis();
            logger.error("HTTP请求异常 - URL: " + path + ", Time: " + (endTime - startTime) + "ms", e);
            throw e;
        }
    }

    private void setHeader(HttpRequestBase request, Map<String, String> headers) {
        // 合并 headersCustom 与 headers，后写覆盖先写，再用 setHeader 覆盖式写入
        // 修复：原实现 addHeader 两遍循环导致 Content-Type/Authorization 重复发送，被华为网关拒绝(400)
        Map<String, String> merged = new LinkedHashMap<>();
        if (headersCustom != null && !headersCustom.isEmpty()) {
            merged.putAll(headersCustom);
        }
        if (headers != null && !headers.isEmpty()) {
            merged.putAll(headers);
        }
        for (Map.Entry<String, String> entry : merged.entrySet()) {
            request.setHeader(entry.getKey(), entry.getValue());
        }
    }

    private void setCookie(HttpClientContext context, Map<String, String> cookies) {
        // 与 setHeader 同理：合并 cookieCustom 与 cookies，后写覆盖先写，避免同名 cookie 重复
        Map<String, String> merged = new LinkedHashMap<>();
        if (cookieCustom != null && !cookieCustom.isEmpty()) {
            merged.putAll(cookieCustom);
        }
        if (cookies != null && !cookies.isEmpty()) {
            merged.putAll(cookies);
        }
        CookieStore cookieStore = new BasicCookieStore();
        for (Map.Entry<String, String> entry : merged.entrySet()) {
            BasicClientCookie ck = new BasicClientCookie(entry.getKey(), entry.getValue());
            cookieStore.addCookie(ck);
        }
        context.setCookieStore(cookieStore);
    }


    /**
     * 关闭连接池（应用关闭时调用）
     */
    public static void shutdown() {
        if (httpClient != null) {
            try {
                httpClient.close();
            } catch (IOException e) {
                logger.error("Failed to close HTTP client", e);
            }
        }
        if (connectionManager != null) {
            connectionManager.shutdown();
        }
    }

    private void shutdownCustom(){
        if (httpClientCustom != null) {
            try {
                httpClientCustom.close();
            } catch (IOException e) {
                logger.error("Failed to close HTTP Custom client", e);
            }
        }
    }

    /**
     * 将Map转换为List<NameValuePair>（重载方法，支持Object类型的值）
     * 嵌套 Map 递归展开为点号格式 a.b=c（深层同理 a.b.c=v）, List/数组序列化为 JSON 字符串
     * @param params 参数Map，key为参数名，value为参数值（会自动转换为String）
     * @return NameValuePair列表
     */
    public static List<NameValuePair> mapToNameValuePairs(Map<String, Object> params) {
        List<NameValuePair> nameValuePairs = new ArrayList<>();
        if (params != null && !params.isEmpty()) {
            flattenToPairs("", params, nameValuePairs);
        }
        return nameValuePairs;
    }

    /**
     * 递归展开参数 Map: 嵌套 Map 的 key 用点号拼接, 如 {a:{b:c}} -> a.b=c
     * @param prefix 父级 key 前缀, 顶层传空串
     * @param params 参数Map
     * @param pairs 输出的键值对列表
     */
    @SuppressWarnings("unchecked")
    private static void flattenToPairs(String prefix, Map<String, Object> params, List<NameValuePair> pairs) {
        for (Map.Entry<String, Object> entry : params.entrySet()) {
            String key = prefix.isEmpty() ? entry.getKey() : prefix + "." + entry.getKey();
            appendPair(key, entry.getValue(), pairs);
        }
    }

    /**
     * 单个参数值转换: Map 继续递归展开, List/数组转 多行, 其他类型 toString
     * 注意: 空嵌套 Map 展开后无叶子值, 不产生键值对
     * @param key 展开后的参数名
     * @param value 参数值
     * @param pairs 输出的键值对列表
     */
    @SuppressWarnings("unchecked")
    private static void appendPair(String key, Object value, List<NameValuePair> pairs) {
        if (value instanceof Map) {
            flattenToPairs(key, (Map<String, Object>) value, pairs);
        } else if (value instanceof Collection || (value != null && value.getClass().isArray())) {
            for(Object obj: JsonUtil.toJavaList(JsonUtil.formatJsonString(value))){
                pairs.add(new BasicNameValuePair(key, obj.toString()));
            }
        } else {
            pairs.add(new BasicNameValuePair(key, value == null ? null : value.toString()));
        }
    }

    /**
     * 统一的HTTP请求入口，支持通过函数参数指定重试次数
     */
    public static class Builder {
        private int retryCount = config.getRetryCount();
        private long retryInterval = config.getRetryInterval();
        private int connectionTimeout = config.getConnectionTimeout();
        private int socketTimeout = config.getSocketTimeout();
        private int connectionRequestTimeout = config.getConnectionRequestTimeout();
        private HttpHost proxy = null;
        //代理认证凭据,需配合proxy使用
        private String proxyUsername = null;
        private String proxyPassword = null;
        private boolean enableResultLog = true;
        private boolean isDefault=true;
        /**
         * header 和 cookie 不做缓存, 当前header 和 cookie 只做基础配置,减少工作量
         */
        private Map<String, String> headers = new HashMap<>();
        private Map<String, String> cookies = new HashMap<>();

        /**
         * 连接级配置(retry/timeout/proxy)对应的CloseableHttpClient缓存,
         * headers/cookies为请求级配置,不参与缓存,随HttpUtil实例创建
         */
        private static Cache<String, CloseableHttpClient> cache = CacheBuilder.newBuilder()
                .maximumSize(10000) // 最大缓存容量（超过则按 LRU 回收）
                .expireAfterWrite(6, TimeUnit.HOURS) // 写入后 6 小时过期
                .expireAfterAccess(6, TimeUnit.HOURS) // 访问后 6 小时过期
                .removalListener(new RemovalListener<String, CloseableHttpClient>() {

                    @Override
                    public void onRemoval(RemovalNotification<String, CloseableHttpClient> removalNotification) {
                        try{
                            CloseableHttpClient httpClientCustom = removalNotification.getValue();
                            if(httpClientCustom != null){
                                httpClientCustom.close();
                            }
                        }catch (Exception e){
                            logger.error("Http client cache remove error", e);
                        }
                    }
                })
                .concurrencyLevel(8) // 并发级别（同时写缓存的线程数）
                .build();

        private Builder() {}

        /**
         * 创建Builder实例
         */
        public static Builder create() {
            return new Builder();
        }

        public HttpUtil build(){

            if(isDefault){
                return new HttpUtil(headers, cookies, enableResultLog);
            }

            String cacheKey = String.format("retryCount:%s_retryInterval:%s_connectionTimeout:%s_socketTimeout:%s_connectionRequestTimeout:%s_proxy:%s_proxyUser:%s_proxyPwdHash:%s", retryCount, retryInterval, connectionTimeout, socketTimeout, connectionRequestTimeout, proxy!=null?proxy.toString():"", proxyUsername, proxyPassword!=null?Integer.toHexString(proxyPassword.hashCode()):"");

            CloseableHttpClient httpClientCustom = cache.getIfPresent(cacheKey);
            if(httpClientCustom == null){
                synchronized (cacheKey.intern()){
                    httpClientCustom = cache.getIfPresent(cacheKey);
                    if(httpClientCustom == null){
                        HttpRequestRetryStrategy retryStrategy = new HttpRequestRetryStrategy(
                                retryCount, retryInterval);

                        HttpClientBuilder clientBuilder = HttpClients.custom()
                                .setConnectionManager(connectionManager)
                                .setConnectionManagerShared(true)
                                // 后台定时清理过期与空闲连接, 防止对端已关闭的半开连接被复用导致NoHttpResponseException
                                .evictExpiredConnections()
                                .evictIdleConnections(config.getEvictIdleTime(), TimeUnit.MILLISECONDS)
                                .setRetryHandler(retryStrategy)
                                .setProxy(proxy)
                                .setDefaultRequestConfig(RequestConfig.custom()
                                        .setConnectTimeout(connectionTimeout)
                                        .setSocketTimeout(socketTimeout)
                                        .setConnectionRequestTimeout(connectionRequestTimeout) // 从连接池获取连接的超时时间
                                        .build());
                        if(proxy != null && proxyUsername != null){
                            //代理认证凭据,收到407质询时自动携带Proxy-Authorization
                            CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
                            credentialsProvider.setCredentials(
                                    new AuthScope(proxy.getHostName(), proxy.getPort()),
                                    new UsernamePasswordCredentials(proxyUsername, proxyPassword));
                            clientBuilder.setDefaultCredentialsProvider(credentialsProvider);
                        }
                        httpClientCustom = clientBuilder.build();
                        cache.put(cacheKey, httpClientCustom);
                    }
                }
            }
            //headers/cookies为请求级配置,每次随实例携带,不参与缓存
            return new HttpUtil(httpClientCustom, headers, cookies, enableResultLog);
        }

        public Builder header(String name, String value) {
            return header(name, value, true);
        }

        public Builder header(String name, String value, boolean isOverride) {
            if (null != name && null != value) {
                if (!isOverride && !headers.containsKey(name.trim())) {

                } else {
                    headers.put(name.trim(), value);
                }
            }
            return this;
        }

        public Builder cookie(String name, String value) {
            this.cookies.put(name, value);
            return this;
        }

        public Builder cookie(Map<String, String> cookies) {
            if(cookies != null){
                this.cookies.putAll(cookies);
            }
            return this;
        }

        /**
         * 设置重试次数
         */
        public Builder retryCount(int retryCount) {
            this.retryCount = Math.max(0, retryCount);
            this.isDefault = false;
            return this;
        }

        public Builder retryInterval(long retryInterval) {
            this.retryInterval = retryInterval;
            this.isDefault = false;
            return this;
        }

        public Builder connectionTimeout(int connectionTimeout) {
            this.connectionTimeout = connectionTimeout;
            this.isDefault = false;
            return this;
        }
        public Builder socketTimeout(int socketTimeout) {
            this.socketTimeout = socketTimeout;
            this.isDefault = false;
            return this;
        }

        public Builder connectionRequestTimeout(int connectionRequestTimeout) {
            this.connectionRequestTimeout = connectionRequestTimeout;
            this.isDefault = false;
            return this;
        }

        /**
         * 设置代理
         */
        public Builder proxy(HttpHost proxy) {
            this.proxy = proxy;
            this.isDefault = false;
            return this;
        }

        /**
         * 设置代理认证用户名密码,需配合proxy使用
         * @param username 代理认证用户名
         * @param password 代理认证密码
         */
        public Builder proxyAuth(String username, String password) {
            this.proxyUsername = username;
            this.proxyPassword = password;
            this.isDefault = false;
            return this;
        }

        public Builder enableResultLog(boolean enableResultLog){
            this.enableResultLog = enableResultLog;
            return this;
        }

        /**
         * m2 合并到 m1, 如果m2中的key在m1中存在, m2 覆盖 m1
         * @param m1
         * @param m2
         * @return
         */
        private Map<String, String> merge(Map<String, String> m1, Map<String, String> m2){
            Map<String, String> ret = new HashMap<>();
            if(!Objects.isNull(m1)){
                for (Map.Entry<String, String> entry : m1.entrySet()) {
                    // putIfAbsent：key 不存在则添加，存在则返回原有值（不替换）
                    ret.put(entry.getKey(), entry.getValue());
                }
            }
            if(!Objects.isNull(m2)){
                for (Map.Entry<String, String> entry : m2.entrySet()) {
                    // putIfAbsent：key 不存在则添加，存在则返回原有值（不替换）
                    ret.put(entry.getKey(), entry.getValue());
                }
            }
            return ret;
        }

        /**
         * 执行GET请求
         */
        public String getRequest(String path, List<NameValuePair> parameters) throws Exception {
            //根据retryCount和proxy 确定是否有缓存
            return build().getRequest(path, parameters, this.headers, this.cookies);
        }

        public String getRequest(String path, List<NameValuePair> parameters,
                                 Map<String, String> headers, Map<String, String> cookies) throws Exception {
            return build().getRequest(path, parameters, merge(this.headers, headers), merge(this.cookies, cookies));
        }

        /**
         * 执行POST表单请求
         */
        public String postForm(String path, List<NameValuePair> parameters) throws Exception {
            HttpEntity entity = new UrlEncodedFormEntity(parameters, StandardCharsets.UTF_8);
            Map<String, String> header = new HashMap<>();
            header.put(CONTENT_TYPE, "application/x-www-form-urlencoded");
            // 请求体日志通过ThreadLocal传递原始参数, 不读取entity
            BODY_LOG_HOLDER.set(formToLogString(parameters));
            try {
                return build().postRequest(path, entity, merge(header, this.headers), merge(null, this.cookies));
            } finally {
                BODY_LOG_HOLDER.remove();
            }
        }

        /**
         * 执行POST JSON请求
         */
        public String postJSON(String path, String json) throws Exception {
            Map<String, String> headers = new HashMap<>();
            headers.put(CONTENT_TYPE, "application/json");
            StringEntity entity = new StringEntity(json, StandardCharsets.UTF_8);
            // 请求体日志通过ThreadLocal传递原始json, 不读取entity
            BODY_LOG_HOLDER.set(json);
            try {
                return build().postRequest(path, entity, merge(headers, this.headers), this.cookies);
            } finally {
                BODY_LOG_HOLDER.remove();
            }
        }

        public String postJSON(String path, String json,
                               Map<String, String> headers, Map<String, String> cookies) throws Exception {
            StringEntity entity = new StringEntity(json, StandardCharsets.UTF_8);
            // 请求体日志通过ThreadLocal传递原始json, 不读取entity
            BODY_LOG_HOLDER.set(json);
            try {
                return build().postRequest(path, entity, headers, cookies);
            } finally {
                BODY_LOG_HOLDER.remove();
            }
        }

        /**
         * 执行PATCH请求
         */
        public String patch(String path, List<NameValuePair> parameters) throws Exception {
            return build().patchRequest(path, parameters);
        }

        /**
         * 执行PUT JSON请求
         */
        public String putJSON(String path, String json) throws Exception {
            Map<String, String> headers = new HashMap<>();
            headers.put(CONTENT_TYPE, "application/json");
            StringEntity entity = new StringEntity(json, StandardCharsets.UTF_8);
            // 请求体日志通过ThreadLocal传递原始json, 不读取entity
            BODY_LOG_HOLDER.set(json);
            try {
                return build().putRequest(path, entity, merge(headers, this.headers), this.cookies);
            } finally {
                BODY_LOG_HOLDER.remove();
            }
        }

        /**
         * 执行POST文件上传请求(multipart/form-data)
         */
        public String postFile(String path, File file, String fileParamName, Map<String, String> params) throws Exception {
            return build().postFile(path, file, fileParamName, params);
        }

        /**
         * 执行POST文件上传请求(multipart/form-data), 以字节数组作为文件内容
         */
        public String postFile(String path, byte[] fileBytes, String fileName, String mimeType,
                               Map<String, String> textParts) throws Exception {
            return build().postFile(path, fileBytes, fileName, mimeType, textParts);
        }

        /**
         * 执行GET文件下载请求,返回原始字节内容
         */
        public byte[] downloadFile(String path, List<NameValuePair> parameters) throws Exception {
            return build().downloadFile(path, parameters);
        }
    }

    /**
     * 获取Builder实例，用于链式调用
     */
    public static Builder builder() {
        return Builder.create();
    }
}