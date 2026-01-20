package core.server.schedule;

import io.netty.handler.codec.http.websocketx.PingWebSocketFrame;
import jakarta.annotation.PostConstruct;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import core.common.enums.CloseReason;
import core.server.NettyConnectionHolder;
import core.server.disruptor.EventDisruptor;
import core.common.threadFactory.NamedThreadFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Component
public class HeartbeatPinger {
    private static final Logger logger = LogManager.getLogger(EventDisruptor.class);
    private static final int CONNECTION_HEARTBEAT_TIMEOUT = 10 * 60;

    private final ScheduledExecutorService SCHEDULER = new ScheduledThreadPoolExecutor(1,
            new NamedThreadFactory("heartbeat-check", true));

    @PostConstruct
    public void start() {
        SCHEDULER.scheduleWithFixedDelay(HeartbeatPinger::connectionCheck, 3, 3, TimeUnit.MINUTES);
    }

    private static void connectionCheck() {
        Set<NettyConnectionHolder> connectionHolders = EventDisruptor.getConnectionHolders();

        long now = System.currentTimeMillis();
        long watermark = now - CONNECTION_HEARTBEAT_TIMEOUT * 1000;
        List<Integer> staleConnectionIds = new ArrayList<>();
        try {
            List<NettyConnectionHolder> staleConnections = connectionHolders.stream().filter(conn -> conn.getPongLastAckTime() < watermark).collect(Collectors.toList());
            for (NettyConnectionHolder conn : staleConnections) {
                staleConnectionIds.add(conn.hashCode());
            }
            staleConnections.forEach(conn -> {
                logger.info("disconnect connection for heartbeat timeout id: {}, ip: {}", conn, conn.getIpAddress());
                EventDisruptor.unRegister(conn, CloseReason.CLOSE_STATE);
            });
        } catch (Exception e) {
            logger.error("error to check connections, error: {}", e.getMessage(), e);
        }

        PingWebSocketFrame pingWebSocketFrame = new PingWebSocketFrame();
        connectionHolders.stream().filter(conn -> !staleConnectionIds.contains(conn.hashCode())).forEach(conn -> conn.pushPingFrame(pingWebSocketFrame));
    }
}
