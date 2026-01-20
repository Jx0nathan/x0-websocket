package core;

import core.server.WebSocketServerHandler;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;


public class WebSocketServerHandlerTest {

    @Test
    public void getUrlPathTest() {
        WebSocketServerHandler webSocketServerHandler = new WebSocketServerHandler(null, null);

        String path1 = "/ws/btcusdt@bookTicker";
        String targetPath1 = webSocketServerHandler.getUrlPath(path1);
        Assertions.assertEquals("ws/btcusdt@bookTicker", targetPath1);

        String path2 = "/stream?streams=btcusdt@bookTicker/bnbbtc@bookTicker";
        String targetPath2 = webSocketServerHandler.getUrlPath(path2);
        Assertions.assertEquals("stream?streams=btcusdt@bookTicker/bnbbtc@bookTicker", targetPath2);
    }

    @Test
    public void getExpectTopicsTest() {
        WebSocketServerHandler webSocketServerHandler = new WebSocketServerHandler(null, null);

        Set<String> targetSet1 = new HashSet<>();
        targetSet1.add("btcusdt@bookTicker");
        targetSet1.add("bnbbtc@bookTicker");
        Set<String> topicSet1 = webSocketServerHandler.getExpectTopicsFromStream("stream?streams=btcusdt@bookTicker/bnbbtc@bookTicker");
        Assertions.assertEquals(targetSet1, topicSet1);

        Set<String> targetSet2 = new HashSet<>();
        targetSet2.add("btcusdt@bookTicker");
        Set<String> topicSet2 = webSocketServerHandler.getExpectTopicsFromStream("stream?streams=btcusdt@bookTicker/bnbbtc@bookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTickerbookTicker");
        Assertions.assertEquals(targetSet2, topicSet2);
    }

    @Test
    public void getExpectTopicsFromWssTest() {
        WebSocketServerHandler webSocketServerHandler = new WebSocketServerHandler(null, null);

        Set<String> targetSet1 = new HashSet<>();
        targetSet1.add("btcusdt@bookTicker");
        Set<String> topicSet1 = webSocketServerHandler.getExpectTopicsFromWss("ws/btcusdt@bookTicker");
        Assertions.assertEquals(targetSet1, topicSet1);
    }

}
