package core.server.handler;

import com.supercode.master.env.EnvUtil;
import core.common.enums.CloseReason;
import core.server.NettyConnectionHolder;
import core.common.constant.NettyConstant;
import core.server.disruptor.EventDisruptor;
import core.server.processor.ClientMessageAbstractProcessor;
import core.server.processor.ZippedBinaryClientMessageProcessor;
import core.utils.StringUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import core.server.processor.TextClientMessageProcessor;

import static core.common.constant.NettyConstant.WEBSOCKET_BINARY_OUTPUT;

/**
 * @author jonathan.ji
 */
public class TextClientHandler {
    private static final Logger LOGGER = LoggerFactory.getLogger(TextClientHandler.class);
    private final TextClientMessageProcessor textMessageProcessor;
    private final ZippedBinaryClientMessageProcessor zippedMessageProcessor;

    public TextClientHandler(TextClientMessageProcessor textMessageProcessor, ZippedBinaryClientMessageProcessor zippedMessageProcessor) {
        this.textMessageProcessor = textMessageProcessor;
        this.zippedMessageProcessor = zippedMessageProcessor;
    }

    public void handleMessage(NettyConnectionHolder conn, String requestText) {
        if (requestText.length() < NettyConstant.MIN_REQUEST_LEN || requestText.length() > NettyConstant.MAX_TEXT_REQUEST_LEN) {
            LOGGER.warn("TextClientHandler.handleMessage requestText length is illegal length is {}", requestText.length());
            EventDisruptor.unRegister(conn, CloseReason.ILLEGAL_REQUEST);
            return;
        }
        try {
            String forceBinaryFlag = EnvUtil.getProperty(WEBSOCKET_BINARY_OUTPUT, "true");
            boolean flag = StringUtil.forceBoolean(forceBinaryFlag);
            ClientMessageAbstractProcessor processor = flag ? zippedMessageProcessor : textMessageProcessor;
            LOGGER.debug("TextClientHandler.handleMessage.flag is {}", flag);
            processor.process(requestText, conn);
        } catch (Exception ex) {
            LOGGER.error("TextClientHandler.handleMessage.error from ip: {}, error: {}", conn.getIpAddress(), ex.getMessage(), ex);
        }
    }
}
