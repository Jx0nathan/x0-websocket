package core.utils;

import com.supercode.infra.cache.redis.client.SupercodeRedisClient;
import com.supercode.master.utils.json.JacksonUtil;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.BeansException;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.stereotype.Component;


@Component
public class RedisUtil implements ApplicationContextAware {
    private static final String TOKEN = "authcenter:token:%s";

    private static SupercodeRedisClient<String, String> RedisClient;

    public static String getUserId(String token) throws Exception {
        String str = RedisClient.redisStringCmd().get(String.format(TOKEN, token));
        if (StringUtils.isEmpty(str)) {
            throw new Exception("token is expired");
        }
        return JacksonUtil.fromMap(str, String.class).get("userId");
    }

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        RedisUtil.RedisClient = applicationContext.getBean(SupercodeRedisClient.class);
    }
}
