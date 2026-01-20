package core.server.processor;

import com.supercode.master.utils.json.JacksonUtil;
import core.server.NettyConnectionHolder;
import core.common.enums.ClientError;
import core.common.response.ClientSuccessResponse;

/**
 * 用于接收和处理文本消息的客户端消息处理器，主要用于将响应或错误发送回连接持有者
 *
 * @author jonathan.ji
 */
public class TextClientMessageProcessor extends ClientMessageAbstractProcessor {

    public TextClientMessageProcessor() {
        super(false);
    }

    @Override
    public void sendResponse(ClientSuccessResponse clientSuccessResponse, NettyConnectionHolder connectionHolder) {
        String response = JacksonUtil.toJsonStr(clientSuccessResponse);
        connectionHolder.pushTextMessage(response);
    }

    @Override
    public void sendError(Long id, ClientError clientErr, NettyConnectionHolder connectionHolder) {
        String error = clientErr.toJson(id);
        connectionHolder.pushTextMessage(error);
    }
}
