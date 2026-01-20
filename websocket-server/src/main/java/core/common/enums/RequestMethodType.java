package core.common.enums;

/**
 * @author jonathan.ji
 */
public enum RequestMethodType {
    /**
     * 订阅一个事件或消息
     */
    SUBSCRIBE,

    /**
     * 取消订阅一个事件或消息
     */
    UNSUBSCRIBE,

    /**
     * 获取当前已订阅事件
     */
    LIST_SUBSCRIPTIONS,

    /**
     * 检索属性
     */
    GET_PROPERTY,

    /**
     * 设定属性
     */
    SET_PROPERTY,

    /**
     * 客户端正在回应服务器的PONG消息
     */
    PONG,

    /**
     * 客户端正在发起一般的请求
     */
    REQUEST;
}
