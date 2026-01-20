package core.utils;

import java.util.regex.Pattern;

/**
 * @author jonathan.ji
 */
public class WebSocketChannelUtil {

    /**
     * 匹配一个8到64个字符的字符串，其中字符可以是字母数字字符（a-z，A-Z，0-9），也可以是特殊字符（@，!，-）
     */
    public static final Pattern CHANNEL_PATTERN = Pattern.compile("^[\\w@!-]{8,64}$");

    public static boolean validChannelName(String channelName) {
        return CHANNEL_PATTERN.matcher(channelName).matches();
    }
}
