package core.server;

import core.common.constant.NettyConstant;
import core.common.threadFactory.WebSocketThreadFactory;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.channel.*;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.epoll.EpollServerSocketChannel;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.websocketx.extensions.compression.WebSocketServerCompressionHandler;
import io.netty.handler.logging.LogLevel;
import io.netty.handler.logging.LoggingHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import core.server.handler.TextClientHandler;
import core.server.handler.ZippedBinaryClientHandler;

public class NettyWebSocketServer {
    private static final Logger LOGGER = LoggerFactory.getLogger(NettyWebSocketServer.class);
    private static final String BAM_WEBSOCKET_SERVER = "Bam_WebSocket_Server";
    private static final int BOSSER_THREAD_NUM = 1;
    private static final int WORKER_THREAD_NUM = 16;
    private final EventLoopGroup bossGroup;
    private final EventLoopGroup workerGroup;
    private final int wsPort;
    private Channel serverChannel;

    public NettyWebSocketServer start(TextClientHandler textClientHandler, ZippedBinaryClientHandler zippedBinaryHandler) {
        ServerBootstrap bootstrap = new ServerBootstrap();
        bootstrap.group(bossGroup, workerGroup).option(ChannelOption.SO_BACKLOG, 1024)
                .childOption(ChannelOption.ALLOCATOR, new PooledByteBufAllocator(true))
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childOption(ChannelOption.SO_REUSEADDR, true)
                .childOption(ChannelOption.WRITE_BUFFER_WATER_MARK, new WriteBufferWaterMark(512 * 1024, 512 * 1024))
                .childOption(ChannelOption.SO_SNDBUF, 512 * 1024);

        //log
        LoggingHandler debugLogHandler = new LoggingHandler(LogLevel.DEBUG);
        LoggingHandler infoLogHandler = new LoggingHandler(LogLevel.INFO);

        bootstrap.childHandler(new ChannelInitializer<NioSocketChannel>() {
            @Override
            protected void initChannel(NioSocketChannel ch) throws Exception {
                ChannelPipeline pipeline = ch.pipeline();
                pipeline.addLast("debegLog", debugLogHandler);
                pipeline.addLast(new HttpServerCodec());
                pipeline.addLast(new HttpObjectAggregator(65536));
                // the compress operation is limited for avoid excessive use of CPU
                if (NettyConstant.CURRENT_DEFAULT_NUM.get() <= NettyConstant.DEFLATE_LIMIT) {
                    pipeline.addLast(new WebSocketServerCompressionHandler());
                }
                pipeline.addLast(new WebSocketServerHandler(textClientHandler, zippedBinaryHandler));
                pipeline.addLast("infolog", infoLogHandler);
            }
        });

        if (Epoll.isAvailable()) {
            bootstrap.channel(EpollServerSocketChannel.class);
        } else {
            bootstrap.channel(NioServerSocketChannel.class);
        }

        try {
            serverChannel = bootstrap.bind(this.wsPort).sync().channel();
            LOGGER.info("websocket started at port: " + this.wsPort);
            // Wait until the server socket is closed.
            serverChannel.closeFuture().sync();
        } catch (InterruptedException e) {
            LOGGER.error("websocket failed at port: {}", this.wsPort, e);
        } finally {
            this.bossGroup.shutdownGracefully();
            this.workerGroup.shutdownGracefully();
        }
        return this;
    }

    public NettyWebSocketServer() {
        //this.wsPort = Integer.parseInt(EnvUtil.getProperty("server.port", "8080"));
        this.wsPort = 8899;
        this.bossGroup = Epoll.isAvailable() ? new EpollEventLoopGroup(BOSSER_THREAD_NUM, new WebSocketThreadFactory(BAM_WEBSOCKET_SERVER, "Boss"))
                : new NioEventLoopGroup(BOSSER_THREAD_NUM, new WebSocketThreadFactory(BAM_WEBSOCKET_SERVER, "Boss"));

        this.workerGroup = Epoll.isAvailable() ? new EpollEventLoopGroup(WORKER_THREAD_NUM, new WebSocketThreadFactory(BAM_WEBSOCKET_SERVER, "Work"))
                : new NioEventLoopGroup(WORKER_THREAD_NUM, new WebSocketThreadFactory(BAM_WEBSOCKET_SERVER, "Work"));
    }
}
