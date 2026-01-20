package core.server;

import com.google.common.collect.Sets;
import com.supercode.master.utils.json.JacksonUtil;
import core.utils.RedisUtil;
import core.utils.StringUtil;
import core.utils.TokenUtil;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.*;
import io.netty.handler.codec.http.*;
import io.netty.handler.codec.http.websocketx.*;
import io.netty.util.AttributeKey;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import core.common.enums.CloseReason;
import core.common.constant.NettyConstant;
import core.server.disruptor.EventDisruptor;
import core.server.handler.TextClientHandler;
import core.server.handler.ZippedBinaryClientHandler;
import core.utils.WebSocketChannelUtil;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import static core.common.constant.NettyConstant.*;
import static io.netty.handler.codec.http.HttpHeaderNames.CONNECTION;
import static io.netty.handler.codec.http.HttpHeaderValues.CLOSE;
import static io.netty.handler.codec.http.HttpHeaderValues.KEEP_ALIVE;
import static io.netty.handler.codec.http.HttpResponseStatus.NOT_FOUND;
import static io.netty.handler.codec.http.HttpResponseStatus.UNAUTHORIZED;
import static io.netty.handler.codec.http.HttpVersion.HTTP_1_0;
import static io.netty.handler.codec.http.HttpVersion.HTTP_1_1;

/**
 * @author jonathan.ji
 */
public class WebSocketServerHandler extends SimpleChannelInboundHandler<Object> {
    private static final Logger LOGGER = LoggerFactory.getLogger(NettyWebSocketServer.class);
    private static final int CHANNEL_MAX_LENGTH = 128;
    private static final AttributeKey<NettyConnectionHolder> ATTRIBUTE_KEY = AttributeKey.valueOf("conn");
    private final TextClientHandler textClientHandler;
    private final ZippedBinaryClientHandler zippedBinaryClientHandler;

    public WebSocketServerHandler(TextClientHandler textClientHandler, ZippedBinaryClientHandler zippedBinaryClientHandler) {
        this.textClientHandler = textClientHandler;
        this.zippedBinaryClientHandler = zippedBinaryClientHandler;
    }

    @Override
    public void channelReadComplete(ChannelHandlerContext ctx) {
        ctx.flush();
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Object msg) {
        if (msg instanceof FullHttpRequest) {
            this.handleHttpRequest(ctx, (FullHttpRequest) msg);
        } else if (msg instanceof WebSocketFrame) {
            this.handleWebSocketFrame(ctx, (WebSocketFrame) msg);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        NettyConnectionHolder conn = ctx.channel().attr(ATTRIBUTE_KEY).get();
        if (conn != null) {
            LOGGER.warn("exception happened with conn {} ", conn, cause);
            EventDisruptor.unRegister(conn, CloseReason.INTERNAL_ERROR);
        } else {
            LOGGER.warn("exception happened with no connection holder ", cause);
            ctx.close();
        }
    }

    /**
     * 处理http的请求
     */
    private void handleHttpRequest(final ChannelHandlerContext ctx, final FullHttpRequest req) {
        if (FAVICON_FLAG.equals(req.uri())) {
            FullHttpResponse res = new DefaultFullHttpResponse(HTTP_1_1, NOT_FOUND, Unpooled.EMPTY_BUFFER);
            sendHttpResponse(ctx, req, res);
            return;
        }

        if (!validateCanHandShake(req)) {
            FullHttpResponse res = new DefaultFullHttpResponse(HTTP_1_1, UNAUTHORIZED, Unpooled.EMPTY_BUFFER);
            sendHttpResponse(ctx, req, res);
            return;
        }

        Channel channel = ctx.channel();
        WebSocketServerHandshakerFactory wsFactory = new WebSocketServerHandshakerFactory(this.getWebSocketLocation(req), null, true);
        WebSocketServerHandshaker handshake = wsFactory.newHandshaker(req);
        if (handshake == null) {
            LOGGER.warn("WebSocketServerHandler sendUnsupportedVersionResponse due to handshake is null and http status is {}", HttpResponseStatus.UPGRADE_REQUIRED);
            WebSocketServerHandshakerFactory.sendUnsupportedVersionResponse(channel);
        } else {
            // 进行WebSocket协议的握手操作，创建一个新的WebSocket连接，并触发WebSocket服务器事件的传播，将握手信息发送到客户端
            handshake.handshake(ctx.channel(), req)
                    .addListener(((ChannelFutureListener) future -> {
                        if (future.isSuccess()) {
                            handleNewConnection(req, ctx);
                        }
                    }));
        }
    }

    /**
     * 校验是否可连接
     */
    private boolean validateCanHandShake(FullHttpRequest req) {
        String type = StringUtil.pathType(getUrlPath(req.uri()));
        if (!StringUtils.contains(type, PRIVATE_SUBSCRIPTION)) {
            return true;
        }

        String token = TokenUtil.getToken(req);
        if (StringUtils.isEmpty(token)) {
            return false;
        }

        return getSessionId(req) == null ? false : true;
    }


    private Long getSessionId(FullHttpRequest req) {
        String token = TokenUtil.getToken(req);
        if (StringUtils.isNotEmpty(token)) {
            try {
                return Long.valueOf(RedisUtil.getUserId(token));
            } catch (Exception e) {
                LOGGER.error("validateCanHandShake token failed: ", e);
            }
        }
        return null;
    }

    /**
     * 处理WebSocketFrame的请求，在WebSocket通信中，客户端和服务器通过发送不同类型的帧来交换信息。 <br>
     * - PingWebSocketFrame代表一个心跳包 <br>
     * - CloseWebSocketFrame代表一个关闭消息 <br>
     * - TextWebSocketFrame代表一个文本消息 <br>
     * - BinaryWebSocketFrame代表一个二进制消息 <br>
     */
    private void handleWebSocketFrame(ChannelHandlerContext ctx, WebSocketFrame frame) {
        NettyConnectionHolder conn = ctx.channel().attr(ATTRIBUTE_KEY).get();
        if (conn != null) {
            if (frame instanceof PingWebSocketFrame) {
                ctx.writeAndFlush(new PongWebSocketFrame(frame.content().retain()));
            } else if (frame instanceof PongWebSocketFrame) {
                conn.setPongLastAckTime(System.currentTimeMillis());
            } else if (frame instanceof TextWebSocketFrame) {
                textClientHandler.handleMessage(conn, ((TextWebSocketFrame) frame).text());
                if (!conn.recordReqTime()) {
                    EventDisruptor.unRegister(conn, CloseReason.REQ_FREQUENCY_EXCEEDS);
                }
            } else if (frame instanceof BinaryWebSocketFrame) {
                zippedBinaryClientHandler.handleBinaryMessage(conn, getArray((frame).content()));
                if (!conn.recordReqTime()) {
                    EventDisruptor.unRegister(conn, CloseReason.REQ_FREQUENCY_EXCEEDS);
                }
            } else if (frame instanceof CloseWebSocketFrame) {
                ctx.writeAndFlush(new CloseWebSocketFrame(WebSocketCloseStatus.NORMAL_CLOSURE));
                try {
                    handlerRemoved(ctx);
                } catch (Exception ex) {
                    LOGGER.error("WebSocketServerHandler.handlerRemoved error,", ex);
                }
            }
        }
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) throws Exception {
        NettyConnectionHolder conn = ctx.channel().attr(ATTRIBUTE_KEY).get();
        if (conn != null && !conn.isOnClose()) {
            EventDisruptor.unRegister(conn, CloseReason.CLIENT_CLOSE);
        }
    }

    private void handleNewConnection(FullHttpRequest req, ChannelHandlerContext ctx) {
        String path = this.getUrlPath(req.uri());
        Channel nettyChannel = ctx.channel();

        switch (StringUtil.pathType(path)) {
            case MORE_SUBSCRIPTION:
                moreSubscription(nettyChannel, path, req, ctx);
                break;
            case ONE_SUBSCRIPTION:
                oneSubscription(nettyChannel, path, req, ctx);
                break;
            case PRIVATE_SUBSCRIPTION:
                privateSubscription(nettyChannel, req, ctx);
                break;
            default:
                LOGGER.warn("WebSocketServerHandler.handleNewConnection.path.error path is {}", path);
                nettyChannel.close();
        }
    }

    /**
     * subscribe private channel
     *
     * @param nettyChannel
     * @param req
     * @param ctx
     */
    private void privateSubscription(Channel nettyChannel, FullHttpRequest req, ChannelHandlerContext ctx) {
        Long sessionId = getSessionId(req);

        if (Objects.isNull(sessionId)) {
            FullHttpResponse res = new DefaultFullHttpResponse(HTTP_1_1, UNAUTHORIZED, Unpooled.EMPTY_BUFFER);
            sendHttpResponse(ctx, req, res);
            return;
        }

        NettyConnectionHolder connectionHolder = new NettyConnectionHolder(sessionId, Sets.newHashSet(), ctx, false, getClientIp(req));
        nettyChannel.attr(ATTRIBUTE_KEY).set(connectionHolder);
        NettyConstant.CURRENT_DEFAULT_NUM.addAndGet(connectionHolder.isDeflate() ? 1 : 0);
        EventDisruptor.register(connectionHolder);
    }


    /**
     * subscribe one channel
     *
     * @param nettyChannel
     * @param path
     * @param req
     * @param ctx
     */
    private void oneSubscription(Channel nettyChannel, String path, FullHttpRequest req, ChannelHandlerContext ctx) {
        Set<String> channels = this.getExpectTopicsFromWss(path);
        NettyConnectionHolder connectionHolder = new NettyConnectionHolder(null, channels, ctx, false, getClientIp(req));
        nettyChannel.attr(ATTRIBUTE_KEY).set(connectionHolder);
        NettyConstant.CURRENT_DEFAULT_NUM.addAndGet(connectionHolder.isDeflate() ? 1 : 0);
        EventDisruptor.register(connectionHolder);
    }


    /**
     * subscribe more than one channels
     *
     * @param nettyChannel
     * @param path
     * @param req
     * @param ctx
     */
    private void moreSubscription(Channel nettyChannel, String path, FullHttpRequest req, ChannelHandlerContext ctx) {
        Set<String> topics = this.getExpectTopicsFromStream(path);
        boolean topicSpecification = topics.stream().allMatch(WebSocketChannelUtil::validChannelName);
        if (!topicSpecification) {
            LOGGER.warn("WebSocketServerHandler.handleNewConnection.topicSpecification.fail topics is {}", JacksonUtil.toJsonStr(topics));
        }
        if (topicSpecification) {
            NettyConnectionHolder connectionHolder = new NettyConnectionHolder(null, topics, ctx, true, getClientIp(req));
            // 保存连接状态到chanel上
            nettyChannel.attr(ATTRIBUTE_KEY).set(connectionHolder);
            NettyConstant.CURRENT_DEFAULT_NUM.addAndGet(connectionHolder.isDeflate() ? 1 : 0);
            EventDisruptor.register(connectionHolder);
        }
    }

    public String getUrlPath(String path) {
        String newPath = "";
        if (path.startsWith(SLASH_FLAG + MORE_SUBSCRIPTION) || path.startsWith(SLASH_FLAG + ONE_SUBSCRIPTION)
                || path.startsWith(SLASH_FLAG + PRIVATE_SUBSCRIPTION)) {
            newPath = path.substring(1);
        }
        return newPath;
    }

    public Set<String> getExpectTopicsFromStream(String path) {
        Set<String> topics = new HashSet<>();
        String query = (path.contains("?")) ? path.substring(path.indexOf("?") + 1) : null;
        if (query != null && query.startsWith(MORE_SUBSCRIPTION_EQUAL_FLAG)) {
            String[] splits = query.split(SLASH_FLAG);
            topics.add(splits[0].substring(MORE_SUBSCRIPTION_EQUAL_FLAG.length()).intern());
            for (int i = 1; i < splits.length; i++) {
                if (!splits[i].isEmpty() && splits[i].length() <= CHANNEL_MAX_LENGTH) {
                    topics.add(splits[i].intern());
                }
            }
        }
        return topics;
    }

    public Set<String> getExpectTopicsFromWss(String path) {
        Set<String> channels = new HashSet<>();
        if (path.length() > 3 && path.length() < (CHANNEL_MAX_LENGTH + 3)) {
            String channel = path.substring(3).intern();
            if (WebSocketChannelUtil.validChannelName(channel)) {
                channels.add(channel);
            }
        }
        return channels;
    }

    private static void sendHttpResponse(ChannelHandlerContext ctx, FullHttpRequest req, FullHttpResponse res) {
        // Send the response and close the connection if necessary.
        if (!HttpUtil.isKeepAlive(req) || res.status().code() != 200) {
            // Tell the client we're going to close the connection.
            res.headers().set(CONNECTION, CLOSE);
            LOGGER.warn("WebSocketServerHandler.sendHttpResponse.close.connection:{}", res);
            ctx.writeAndFlush(res).addListener(ChannelFutureListener.CLOSE);
        } else {
            if (req.protocolVersion().equals(HTTP_1_0)) {
                res.headers().set(CONNECTION, KEEP_ALIVE);
            }
            ctx.writeAndFlush(res);
        }
    }

    /**
     * @param req {@code GET /index.html HTTP/1.1 Host: www.example.com}
     * @return ws://example.com
     */
    private String getWebSocketLocation(FullHttpRequest req) {
        String location = req.headers().get(HttpHeaderNames.HOST);
        return "ws://" + location;
    }

    private String getClientIp(FullHttpRequest req) {
        if (req.headers().get(HEADER_IP_ADDRESS) == null || req.headers().get(HEADER_IP_ADDRESS).isEmpty()) {
            return "";
        } else {
            String[] ips = req.headers().get(HEADER_IP_ADDRESS).split(",");
            if (ips.length >= 2) {
                return ips[ips.length - 2].trim();
            } else {
                return ips[0].trim();
            }
        }
    }

    private byte[] getArray(ByteBuf buf) {
        if (buf.hasArray()) {
            return buf.array();
        }
        byte[] bytes = new byte[buf.readableBytes()];
        int readerIndex = buf.readerIndex();
        buf.getBytes(readerIndex, bytes);
        return bytes;
    }
}
