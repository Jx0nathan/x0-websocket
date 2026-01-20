package core.server.disruptor;

import core.common.requesut.ClientOperation;
import core.server.NettyConnectionHolder;

/**
 * @author jonathan.ji
 */
public class OperationElement {
    private NettyConnectionHolder connectionHolder;
    private ClientOperation clientOperation;

    public OperationElement() {
        this.connectionHolder = null;
        this.clientOperation = null;
    }

    public void clean() {
        this.connectionHolder = null;
        this.clientOperation = null;
    }

    public NettyConnectionHolder getConnectionHolder() {
        return connectionHolder;
    }

    public void setConnectionHolder(NettyConnectionHolder connectionHolder) {
        this.connectionHolder = connectionHolder;
    }

    public ClientOperation getClientOperation() {
        return clientOperation;
    }

    public void setClientOperation(ClientOperation clientOperation) {
        this.clientOperation = clientOperation;
    }
}
