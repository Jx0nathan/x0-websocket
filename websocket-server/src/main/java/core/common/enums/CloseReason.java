package core.common.enums;

import lombok.Getter;

/**
 * @author jonathan.ji
 */
@Getter
public enum CloseReason {

    /**
     * client close
     */
    CLIENT_CLOSE("client close", 1000),

    /**
     * close state
     */
    CLOSE_STATE("close state", 1001),

    /**
     * server shutdown
     */
    SERVER_SHUTDOWN("server shutdown", 1002),

    /**
     * banned
     */
    BANNED("banned", 1003),

    /**
     * internal error
     */
    INTERNAL_ERROR("internal error", 3000),

    /**
     * illegal request
     */
    ILLEGAL_REQUEST("illegal request", 3001),

    /**
     * request frequency exceeds limit
     */
    REQ_FREQUENCY_EXCEEDS("request frequency exceeds limit", 3002),

    /**
     * subscribed channels exceeds limit
     */
    SUBSCRIBED_CHANNELS_EXCEEDS("subscribed channels exceeds limit", 3003),

    /**
     * slow connection
     */
    SLOW_CONNECTION("slow connection", 3004),

    /**
     * unknown reason
     */
    UNKNOWN("unknown reason", 3004);

    private final String message;
    private final int code;

    CloseReason(String message, int code) {
        this.message = message;
        this.code = code;
    }
}
