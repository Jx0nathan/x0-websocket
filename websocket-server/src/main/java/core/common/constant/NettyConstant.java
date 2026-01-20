package core.common.constant;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * @author jonathan
 */
public class NettyConstant {
    public static final AtomicInteger CURRENT_DEFAULT_NUM = new AtomicInteger(0);
    public static final int DEFLATE_LIMIT = 20000;
    public static final int MESSAGE_RINGBUFFER_COUNT = 2;
    public static final int REQUEST_FREQUENCY_LIMIT_PER_SEC = 10;
    public static final int MIN_REQUEST_LEN = 4;
    public static final int MAX_BINARY_REQUEST_LEN = 1024;
    public static final int MAX_TEXT_REQUEST_LEN = 4096;
    public static final String MORE_SUBSCRIPTION = "stream";
    public static final String ONE_SUBSCRIPTION = "ws";
    public static final String PRIVATE_SUBSCRIPTION = "private";
    public static final String HEADER_IP_ADDRESS = "X-Forwarded-For";
    public static final String WEBSOCKET_BINARY_OUTPUT = "websocket.binary.output";
    public static final String FAVICON_FLAG = "/favicon.ico";
    public static final String SLASH_FLAG = "/";
    public static final String MORE_SUBSCRIPTION_EQUAL_FLAG = "streams=";
}
