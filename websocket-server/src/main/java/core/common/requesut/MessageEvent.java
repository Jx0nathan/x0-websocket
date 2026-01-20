package core.common.requesut;

import core.server.NettyConnectionHolder;
import org.apache.logging.log4j.util.Constants;

/**
 * @author jonathan.ji
 */
public class MessageEvent {
    private byte[] data;
    private NettyConnectionHolder connectionHolder;

    public MessageEvent() {
        this.data = Constants.EMPTY_BYTE_ARRAY;
        this.connectionHolder = null;
    }

    public void clean() {
        this.data = Constants.EMPTY_BYTE_ARRAY;
        this.connectionHolder = null;
    }

    public byte[] getData() {
        return data;
    }

    public void setData(byte[] data) {
        this.data = data;
    }

    public NettyConnectionHolder getConnectionHolder() {
        return connectionHolder;
    }

    public void setConnectionHolder(NettyConnectionHolder connectionHolder) {
        this.connectionHolder = connectionHolder;
    }
}
