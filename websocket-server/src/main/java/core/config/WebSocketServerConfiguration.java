package core.config;

import core.client.BinanceWebSocketClient;
import core.server.NettyWebSocketServer;
import core.server.disruptor.EventDisruptor;
import core.server.handler.TextClientHandler;
import core.server.handler.ZippedBinaryClientHandler;
import core.server.processor.TextClientMessageProcessor;
import core.server.processor.ZippedBinaryClientMessageProcessor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class WebSocketServerConfiguration {

    private NettyWebSocketServer nettyWebSocketServer;

    public BinanceWebSocketClient createBinanceWebSocketClient(){
       return new BinanceWebSocketClient();
    }

    @Bean
    public ZippedBinaryClientMessageProcessor zippedBinaryClientMessageProcessorConstructor() {
        return new ZippedBinaryClientMessageProcessor();
    }

    @Bean
    public TextClientHandler textClientHandlerConstructor(@Autowired ZippedBinaryClientMessageProcessor zippedBinaryProcessor) {
        return new TextClientHandler(new TextClientMessageProcessor(), zippedBinaryProcessor);
    }

    @Bean
    public ZippedBinaryClientHandler zippedBinaryClientHandlerConstructor(@Autowired ZippedBinaryClientMessageProcessor zippedBinaryProcessor) {
        return new ZippedBinaryClientHandler(zippedBinaryProcessor);
    }

    @Bean
    public CommandLineRunner webSocketServerCommandLineRunner(@Autowired TextClientHandler textClientHandler, @Autowired ZippedBinaryClientHandler zippedBinaryHandler) {
        EventDisruptor.start();
        NettyWebSocketServer nettyWebSocketServer = new NettyWebSocketServer();
        this.nettyWebSocketServer = nettyWebSocketServer;
        return args -> nettyWebSocketServer.start(textClientHandler, zippedBinaryHandler);
    }
}
