package core.server.processor;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.supercode.master.utils.base.type.JacksonException;
import com.supercode.master.utils.json.JacksonUtil;
import core.common.enums.ClientError;
import core.common.enums.RequestMethodType;
import core.common.requesut.ClientRequest;
import core.common.response.ClientSuccessResponse;
import core.server.NettyConnectionHolder;
import core.server.disruptor.EventDisruptor;
import core.utils.WebSocketChannelUtil;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 客户端消息处理器基类。该类实现了处理WebSocket连接中接收到的消息的功能，
 *
 * @author jonathan.ji
 */
public abstract class ClientMessageAbstractProcessor {
    private static final Logger LOGGER = LoggerFactory.getLogger(ClientMessageAbstractProcessor.class);

    /**
     * 是否强制使用原始JSON格式
     */
    private final boolean forceRaw;

    private static final String COMBINED = "combined";

    public ClientMessageAbstractProcessor(boolean forceRaw) {
        this.forceRaw = forceRaw;
    }

    /**
     * 将成功处理的结果发送回连接持有者
     */
    public abstract void sendResponse(ClientSuccessResponse clientSuccessResponse, NettyConnectionHolder connectionHolder);

    /**
     * 将处理错误发送回连接持有者
     */
    public abstract void sendError(Long id, ClientError clientErr, NettyConnectionHolder connectionHolder);

    /**
     * 处理用户请求，根据请求类型的不同，调用相应的处理函数
     */
    public void process(String requestMessage, NettyConnectionHolder connectionHolder) {
        // validate request params
        Pair<ClientRequest, RequestMethodType> pair = this.validateClientRequest(requestMessage, connectionHolder);
        RequestMethodType requestMethod = pair.getRight();
        ClientRequest clientRequest = pair.getLeft();
        if (requestMethod == null || clientRequest == null) {
            return;
        }

        try {
            doHandle(clientRequest, requestMethod, connectionHolder);
        } catch (Exception e) {
            LOGGER.error("ClientMessageAbstractProcessor.process.error", e);
        }
    }

    private void doHandle(ClientRequest clientRequest, RequestMethodType requestMethod, NettyConnectionHolder conn) {
        List<Object> params = clientRequest.getParams();
        switch (requestMethod) {
            case PONG:
                conn.setPongLastAckTime(System.currentTimeMillis());
                break;
            case LIST_SUBSCRIPTIONS:
                ClientSuccessResponse clientSuccessResponse = new ClientSuccessResponse(clientRequest.getId(), conn.getSubscribedChannels());
                sendResponse(clientSuccessResponse, conn);
                break;
            case SET_PROPERTY:
                this.executeSetPropertyLogic(clientRequest.getId(), params, conn);
                break;
            case GET_PROPERTY:
                this.executeGetPropertyLogic(clientRequest.getId(), params, conn);
                break;
            case SUBSCRIBE:
                this.executeSubscribeLogic(clientRequest.getId(), params, conn);
                break;
            case UNSUBSCRIBE:
                this.executeUnSubscribeLogic(clientRequest.getId(), params, conn);
                break;
            case REQUEST:
                LOGGER.info("reserved method for future");
                ClientSuccessResponse requestResponse = new ClientSuccessResponse(clientRequest.getId(), "reserved method for future");
                sendResponse(requestResponse, conn);
                break;
            default:
                LOGGER.warn("requestMethod is not in our contract attribute, in theory this shouldn't be there");
                break;
        }
    }

    /**
     * 当前唯一可以设置的属性是设置是否启用combined来组合信息流
     *
     * @param params {"method": "SET_PROPERTY", "params": ["combined", true], "id": 5}
     */
    private void executeSetPropertyLogic(long id, List<Object> params, NettyConnectionHolder conn) {
        if (params == null || params.size() != 2) {
            sendError(id, ClientError.INVALID_REQUEST_BAD_PARAMS_COUNT, conn);
            return;
        }
        if (!(params.get(0) instanceof String)) {
            sendError(id, ClientError.INVALID_REQUEST_PROPERTY, conn);
            return;
        }
        if (!COMBINED.equals(params.get(0))) {
            sendError(id, ClientError.UNKNOWN_PROPERTY, conn);
            return;
        }
        if (!(params.get(1) instanceof Boolean)) {
            sendError(id, ClientError.INVALID_BOOLEAN_VALUE, conn);
            return;
        }
        if (forceRaw) {
            conn.setCombined(false);
        } else {
            conn.setCombined((Boolean) params.get(1));
        }
        sendResponse(new ClientSuccessResponse(id, null), conn);
    }

    /**
     * 当前唯一可以设置的属性是设置是否启用combined来组合信息流，所以也只会获取combined的值
     *
     * @param params {"method": "GET_PROPERTY", "params": ["combined"], "id": 2}
     */
    private void executeGetPropertyLogic(long id, List<Object> params, NettyConnectionHolder conn) {
        if (params != null && params.size() == 1 && COMBINED.equals(params.get(0))) {
            sendResponse(new ClientSuccessResponse(id, conn.isCombined()), conn);
        } else {
            sendError(id, ClientError.UNKNOWN_PROPERTY, conn);
        }
    }

    /**
     * 订阅一个信息流 <br>
     *
     * @param params {"method":"SUBSCRIBE","params":["btcusdt@aggTrade","btcusdt@depth"],"id":1}
     */
    private void executeSubscribeLogic(long id, List<Object> params, NettyConnectionHolder conn) {
        if (params == null) {
            sendError(id, ClientError.INVALID_REQUEST_BAD_PARAMS_COUNT, conn);
            return;
        }
        if (params.stream().allMatch(p -> p instanceof String)) {
            Set<String> newChannels = params.stream()
                    .map(p -> (String) p)
                    .filter(WebSocketChannelUtil::validChannelName)
                    .collect(Collectors.toSet());
            EventDisruptor.subscribe(conn, newChannels);
            sendResponse(new ClientSuccessResponse(id, null), conn);
            return;
        }
        sendError(id, ClientError.INVALID_STRING_TYPE, conn);
    }

    /**
     * 取消订阅一个信息流
     *
     * @param params {"method": "UNSUBSCRIBE", "params": ["btcusdt@depth"], "id": 312}
     */
    private void executeUnSubscribeLogic(long id, List<Object> params, NettyConnectionHolder conn) {
        if (params == null) {
            sendError(id, ClientError.INVALID_REQUEST_BAD_PARAMS_COUNT, conn);
            return;
        }
        if (params.stream().allMatch(p -> p instanceof String)) {
            Set<String> channels = params.stream().map(p -> (String) p).collect(Collectors.toSet());
            EventDisruptor.unsubscribe(conn, channels);
            sendResponse(new ClientSuccessResponse(id, null), conn);
            return;
        }
        sendError(id, ClientError.INVALID_STRING_TYPE, conn);
    }

    private Pair<ClientRequest, RequestMethodType> validateClientRequest(String requestMessage, NettyConnectionHolder connectionHolder) {
        ClientRequest clientRequest;
        try {
            clientRequest = parseRequest(requestMessage);
        } catch (JsonProcessingException|JacksonException e) {
            sendError(null, ClientError.INVALID_JSON, connectionHolder);
            return Pair.of(null, null);
        }

        if (clientRequest.getMethod() == null) {
            sendError(clientRequest.getId(), ClientError.INVALID_REQUEST_MISSING_METHOD, connectionHolder);
            return Pair.of(null, null);
        }

        if (clientRequest.getId() < 0) {
            sendError(clientRequest.getId(), ClientError.INVALID_REQUEST_BAD_REQUEST_ID, connectionHolder);
            return Pair.of(null, null);
        }

        RequestMethodType requestMethod;
        try {
            requestMethod = RequestMethodType.valueOf(clientRequest.getMethod());
        } catch (Exception e) {
            sendError(clientRequest.getId(), ClientError.INVALID_REQUEST_UNKNOWN_VARIANT, connectionHolder);
            return Pair.of(null, null);
        }
        return Pair.of(clientRequest, requestMethod);
    }

    private ClientRequest parseRequest(String request) throws JsonProcessingException {
        return JacksonUtil.from(request, ClientRequest.class);
    }
}
