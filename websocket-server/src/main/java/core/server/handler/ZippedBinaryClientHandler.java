package core.server.handler;

import core.common.enums.CloseReason;
import core.common.constant.NettyConstant;
import core.server.disruptor.EventDisruptor;
import core.server.processor.ZippedBinaryClientMessageProcessor;
import core.utils.GzipUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import core.server.NettyConnectionHolder;

/**
 * @author jonathan.ji
 */
public class ZippedBinaryClientHandler {
    private static final Logger LOGGER = LoggerFactory.getLogger(ZippedBinaryClientHandler.class);
    private final ZippedBinaryClientMessageProcessor zippedBinaryClientMessageProcessor;

    public ZippedBinaryClientHandler(ZippedBinaryClientMessageProcessor clientMessageAbstractProcessor) {
        this.zippedBinaryClientMessageProcessor = clientMessageAbstractProcessor;
    }

    public void handleBinaryMessage(NettyConnectionHolder conn, byte[] binaryData) {
        if (binaryData.length < NettyConstant.MIN_REQUEST_LEN || binaryData.length > NettyConstant.MAX_BINARY_REQUEST_LEN) {
            LOGGER.warn("ZippedBinaryClientHandler.handleMessage binaryData length is illegal length is {}", binaryData.length);
            EventDisruptor.unRegister(conn, CloseReason.ILLEGAL_REQUEST);
            return;
        }
        try {
            String requestText = GzipUtil.decompress(binaryData);
            zippedBinaryClientMessageProcessor.process(requestText, conn);
        } catch (Exception ex) {
            LOGGER.warn(String.format("ZippedBinaryClientHandler.handleMessage.error request from ip: %s", conn.getIpAddress()), ex);
        }
    }
}
