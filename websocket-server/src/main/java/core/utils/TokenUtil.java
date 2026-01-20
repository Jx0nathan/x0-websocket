package core.utils;

import com.supercode.master.constant.CookieConstant;
import com.supercode.master.constant.HeaderConstant;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.cookie.Cookie;
import io.netty.handler.codec.http.cookie.ServerCookieDecoder;
import org.apache.commons.lang3.StringUtils;

import java.util.Set;


public class TokenUtil {

    public static String getToken(FullHttpRequest request) {
        // 从x-token获取
        String token = request.headers().get(HeaderConstant.HEADER_TOKEN);
        if (StringUtils.isNotBlank(token)) {
            return token;
        }

        // 从cookie获取
        String cookieHeader = request.headers().get(HttpHeaderNames.COOKIE);
        if (cookieHeader != null) {
            // 使用 ServerCookieDecoder 解析 Cookie
            Set<Cookie> cookies = ServerCookieDecoder.STRICT.decode(cookieHeader);

            // 查找 p20t
            for (Cookie cookie : cookies) {
                if (StringUtils.equals(CookieConstant.COOKIE_TOKEN, cookie.name())) {
                    return cookie.value();
                }
            }
        }

        return token;
    }
}
