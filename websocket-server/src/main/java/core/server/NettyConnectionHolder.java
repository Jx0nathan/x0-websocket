package core.server;

import com.google.common.collect.Sets;
import com.google.common.hash.HashCode;
import com.supercode.master.env.EnvUtil;
import core.common.constant.NettyConstant;
import core.common.enums.CloseReason;
import core.common.requesut.MessageEvent;
import core.server.disruptor.EventDisruptor;
import core.utils.GzipUtil;
import core.utils.StringUtil;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.EventLoop;
import io.netty.handler.codec.http.websocketx.*;
import lombok.Data;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import core.server.processor.ClientMessageAbstractProcessor;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import static core.common.constant.NettyConstant.WEBSOCKET_BINARY_OUTPUT;

/**
 * @author jonathan.ji
 */
@Data
public class NettyConnectionHolder {
    private static final Logger LOGGER = LoggerFactory.getLogger(ClientMessageAbstractProcessor.class);
    private static final Random random = new Random();
    private Long sessionId;
    private Set<String> subscribedChannels;
    private String reqIp;
    private long connectTime;
    private String ipAddress;
    private long pongLastAckTime;
    private boolean deflate;
    private boolean onClose = false;
    /**
     * 信息是否可以组合 <br>
     * - 使用/ws ("原始信息流")进行连接时，combined属性设置为false <br>
     * - 使用/stream 将属性设置为true <br>
     */
    private boolean combined;
    private ChannelHandlerContext ctx;
    private EventLoop nioEventLoop;
    private Channel nettyChannel;
    private ByteBufAllocator allocator;
    private int messageRingBufferIndex;
    private TreeSet<Long> reqTimeSet;

    public NettyConnectionHolder(Long sessionId, Set<String> subscribedChannels, ChannelHandlerContext ctx, boolean combined, String reqIp) {
        this.sessionId = sessionId;
        this.subscribedChannels = subscribedChannels;
        this.combined = combined;
        this.reqIp = reqIp;
        this.connectTime = System.currentTimeMillis();
        this.pongLastAckTime = System.currentTimeMillis();
        this.messageRingBufferIndex = sessionId == null ? 0 : (int) (sessionId % NettyConstant.MESSAGE_RINGBUFFER_COUNT);
        this.reqTimeSet = Sets.newTreeSet();

        this.ctx = ctx;
        this.nettyChannel = ctx.channel();
        this.nioEventLoop = nettyChannel.eventLoop();
        this.allocator = nettyChannel.alloc();
        this.ipAddress = reqIp.isEmpty() ?
                ((InetSocketAddress) nettyChannel.remoteAddress()).getAddress().getHostAddress() : reqIp;

        // 为什么没法导入这两个类？先写死吧
        this.deflate = ctx.pipeline().get("io.netty.handler.codec.http.websocketx.extensions.compression.PerMessageDeflateDecoder") != null ||
                ctx.pipeline().get("io.netty.handler.codec.http.websocketx.extensions.compression.PerFrameDeflateDecoder") != null;
    }

    public boolean recordReqTime() {
        long now = System.currentTimeMillis();
        long reqMark = now * 10000 + random.nextInt(10000);
        long waterMark = (now - 1000) * 10000;

        reqTimeSet.add(reqMark);
        while (!reqTimeSet.isEmpty() && reqTimeSet.first() < waterMark) {
            reqTimeSet.remove(reqTimeSet.first());
        }
        return reqTimeSet.size() <= NettyConstant.REQUEST_FREQUENCY_LIMIT_PER_SEC;
    }

    public boolean pushMessage(MessageEvent event) {
        byte[] byteArray = event.getData();
        try {
            nioEventLoop.submit(() -> {
                if (nettyChannel.isWritable()) {
                    ByteBuf byteBuf = wrapByteArray(byteArray);
                    String forceBinaryFlag = EnvUtil.getProperty(WEBSOCKET_BINARY_OUTPUT, "true");
                    boolean flag = StringUtil.forceBoolean(forceBinaryFlag);
                    WebSocketFrame frame = flag ? new BinaryWebSocketFrame(byteBuf) : new TextWebSocketFrame(byteBuf);
                    ctx.writeAndFlush(frame);
                } else {
                    EventDisruptor.unRegister(this, CloseReason.SLOW_CONNECTION);
                }
            });
            return true;
        } catch (Exception e) {
            LOGGER.error("NettyConnectionHolder.pushMessage.error", e);
            return false;
        }
    }

    public void pushTextMessage(String message) {
        try {
            nioEventLoop.submit(() -> {
                if (nettyChannel.isWritable()) {
                    ctx.writeAndFlush(new TextWebSocketFrame(message));
                }
            });
        } catch (Exception exception) {
            LOGGER.error("NettyConnectionHolder.pushMessage.error message is {}", message, exception);
        }
    }

    public void pushGzippedTextMessage(String text) {
        try {
            nioEventLoop.submit(() -> {
                if (nettyChannel.isWritable()) {
                    try {
                        ctx.writeAndFlush(new BinaryWebSocketFrame(wrapByteArray(GzipUtil.compressText(text))));
                    } catch (IOException e) {
                        LOGGER.warn("NettyConnectionHolder.pushGzippedTextMessage.error", e);
                    }
                }
            });
        } catch (Exception e) {
            LOGGER.warn("Issue happened when try to send binary message , error: {}", e.getMessage(), e);
        }
    }

    public void pushPingFrame(PingWebSocketFrame pingWebSocketFrame) {
        try {
            nioEventLoop.submit(() -> {
                if (nettyChannel.isWritable()) {
                    ctx.writeAndFlush(pingWebSocketFrame.retain());
                }
            });
        } catch (Exception e) {
            LOGGER.warn("Issue happened when try to send ping message to ip: " + ipAddress + ", id: " + sessionId + ", error: " + e.getMessage());
        }
    }

    public void sendCloseFrame() {
        ctx.writeAndFlush(new CloseWebSocketFrame(WebSocketCloseStatus.SERVICE_RESTART)).addListener(ChannelFutureListener.CLOSE);
    }

    private ByteBuf wrapByteArray(byte[] data) {
        return allocator.directBuffer().writeBytes(data);
    }

    public boolean isSessionOpen() {
        return nettyChannel.isOpen();
    }

    public boolean isSessionClose() {
        return !isSessionOpen();
    }

    public void close(CloseReason closeReason) {
        LOGGER.info("close is called for ip-" + ipAddress + ",id-" + sessionId + "with reason-" + closeReason);
        nettyChannel.writeAndFlush(new CloseWebSocketFrame(closeReason.getCode(), closeReason.getMessage()))
                .addListener(ChannelFutureListener.CLOSE);
        ctx.close();
        if (!onClose) {
            onClose = true;
            if (deflate) {
                NettyConstant.CURRENT_DEFAULT_NUM.decrementAndGet();
            }
        }
    }

    public String toString() {
        return "[ip: " + ipAddress + ", id: " + sessionId + ", connectTime: " + connectTime + ", lastAckTime: " + pongLastAckTime + " , deflate: " + deflate + "]";

    }

    public boolean equals(Object other) {
//        return other != null && other instanceof NettyConnectionHolder ? Objects.equals(this.sessionId, ((NettyConnectionHolder) other).sessionId) : false;
        return other != null && other instanceof NettyConnectionHolder ? Objects.equals(this.ctx, ((NettyConnectionHolder) other).ctx) : false;
    }

    public int hashCode() {
        return this.ctx.hashCode();
    }
}
