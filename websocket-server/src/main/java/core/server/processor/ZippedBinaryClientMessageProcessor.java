package core.server.processor;

import com.supercode.master.utils.json.JacksonUtil;
import core.common.enums.ClientError;
import core.common.response.ClientSuccessResponse;
import core.server.NettyConnectionHolder;

/**
 * 用于接收和处理文本消息的客户端消息处理器，主要用于将响应或错误发送回连接持有者
 *
 * @author jonathan.ji
 */
public class ZippedBinaryClientMessageProcessor extends ClientMessageAbstractProcessor {

    public ZippedBinaryClientMessageProcessor() {
        super(true);
    }

    @Override
    public void sendResponse(ClientSuccessResponse clientSuccessResponse, NettyConnectionHolder connectionHolder) {
        String response = JacksonUtil.toJsonStr(clientSuccessResponse);
        connectionHolder.pushGzippedTextMessage(response);
    }

    @Override
    public void sendError(Long id, ClientError clientErr, NettyConnectionHolder connectionHolder) {
        String error = clientErr.toJson(id);
        connectionHolder.pushGzippedTextMessage(error);
    }
}
