package core.common.enums;

/**
 * @author jonathan.ji
 */
public enum ClientError {

    UNKNOWN_PROPERTY(0, "Unknown property"),
    INVALID_BOOLEAN_VALUE(1, "Invalid value type: expected Boolean"),
    INVALID_STRING_TYPE(1, "Invalid value type: expected String"),
    INVALID_REQUEST_PROPERTY(2, "Invalid request: property name must be a string"),
    INVALID_REQUEST_BAD_REQUEST_ID(2, "Invalid request: request ID must be an unsigned integer"),
    INVALID_REQUEST_UNKNOWN_VARIANT(2, "Invalid request: unknown method, expected one of SUBSCRIBE, UNSUBSCRIBE, LIST_SUBSCRIPTIONS, SET_PROPERTY, GET_PROPERTY"),
    INVALID_REQUEST_BAD_PARAMS_COUNT(2, "Invalid request: invalid number of parameters"),
    INVALID_REQUEST_MISSING_METHOD(2, "Invalid request: missing field method"),
    INVALID_GET_PROPERTY_PARAMS(2, "Unknown property"),
    INVALID_JSON(3, "Invalid json");

    private final int code;
    private final String msg;

    private ClientError(int code, String msg) {
        this.code = code;
        this.msg = msg;
    }

    public String toJson(Long id) {
        return "{\"id\": " + id + ", \"error\": {\"code\": " + code + ", \"msg\": \"" + msg + "\"}}";
    }
}
