package core.client;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

/**
 * @author jonathan.ji
 */
@Data
public class TradeStreamMessage {

    /**
     * 事件类型
     */
    private String e;

    /**
     * 事件时间
     */
    @JsonProperty("E")
    private Long eUpper;

    /**
     * 交易对
     */
    private String s;

    /**
     * 交易ID
     */
    private Long t;

    /**
     * 成交价格
     */
    private String p;

    /**
     * 成交数量
     */
    private String q;

    /**
     * 买方的订单ID
     */
    private Long b;

    /**
     * 卖方的订单ID
     */
    private Long a;

    /**
     * 成交时间
     */
    @JsonProperty("T")
    private Long tUpper;

    /**
     * 买方是否是做市方。如true，则此次成交是一个主动卖出单，否则是一个主动买入单
     */
    private Boolean m;

    /**
     * 请忽略该字段
     */
    @JsonProperty("M")
    private Boolean mUpper;
}
