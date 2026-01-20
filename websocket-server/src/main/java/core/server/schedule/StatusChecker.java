package core.server.schedule;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import core.common.enums.CloseReason;
import core.server.NettyConnectionHolder;
import core.common.constant.NettyConstant;
import core.server.disruptor.EventDisruptor;
import core.server.handler.TextClientHandler;
import core.common.threadFactory.NamedThreadFactory;

import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.stream.Collectors;

public class StatusChecker {
    private static final Logger LOGGER = LoggerFactory.getLogger(TextClientHandler.class);

    private static Set<NettyConnectionHolder> connectionHolders = EventDisruptor.getConnectionHolders();
    private static Map<String, ConcurrentHashMap.KeySetView<NettyConnectionHolder, Boolean>> channelRegistry = EventDisruptor.getConnectionRegistryChannelName();
    public static ConcurrentHashMap.KeySetView<NettyConnectionHolder, Boolean> connectionOnClose = ConcurrentHashMap.newKeySet();


    private final ScheduledExecutorService SCHEDULER = new ScheduledThreadPoolExecutor(1,
            new NamedThreadFactory("status-check", true));


    /**
     * 在statusCheck()方法中，分别进行以下三个检查：
     * <p>
     * checkStaleConnection()：检查长时间未活动或已经断开连接的Connection，将它们从连接池中删除；
     * checkIpSubscription()：检查当前IP的连接情况，并输出一些统计信息，例如IP对应的连接数以及IP对应的所有连接频道的总数；
     * checkChannels()：检查当前所有连接的所有频道的状态，并输出频道的名称以及订阅它的连接数。
     * 另外，start(listeners: List<KafkaMessageListener>)方法会在服务器启动时被调用，以传递KafkaMessageListener的列表，并且在执行检查前，会通过unregister()方法将长时间未活动或已经断开连接的Connection从连接池中删除。
     * <p>
     * 该单例对象还有一些成员变量（connectionHolders、channelRegistry等）以及常量（如Check的时间间隔）的定义。
     */
    public static void statusCheck() {
        LOGGER.info("Status check start at " + LocalDateTime.now());
        checkStaleConnection();
        checkIpSubscription();
        checkChannels();
        LOGGER.info("Status complete at " + LocalDateTime.now());
    }

    private static void checkStaleConnection() {
        List<NettyConnectionHolder> staleConnections =
                connectionHolders.stream().filter(c -> !c.isSessionOpen()).collect(Collectors.toList());
        LOGGER.info("Connection check: total connection count:" + connectionHolders.size() +
                ", stale connection count:" + staleConnections.size());
        staleConnections.forEach(c -> EventDisruptor.unRegister(c, CloseReason.CLOSE_STATE));

        if (!connectionOnClose.isEmpty()) {
            LOGGER.info("connections on close count- " + connectionOnClose.size());
            connectionOnClose.forEach(c -> EventDisruptor.unRegister(c, CloseReason.CLOSE_STATE));
            connectionOnClose.removeIf(NettyConnectionHolder::isSessionClose);
        }

        int deflateCount = (int) EventDisruptor.getConnectionHolders().stream().filter(NettyConnectionHolder::isDeflate).count();
        LOGGER.info("there are " + deflateCount + " connections opened deflate, current deflate limit is " + 20000);
        NettyConstant.CURRENT_DEFAULT_NUM.set(deflateCount);
    }

    private static void checkIpSubscription() {
        try {
            Map<String, List<NettyConnectionHolder>> connectionsByIp = connectionHolders.stream().collect(Collectors.groupingBy(NettyConnectionHolder::getIpAddress));
            if (connectionsByIp.isEmpty()) {
                LOGGER.info("No connection is hold");
                return;
            }

            PriorityQueue<String> connectionsByIpQueue =
                    new PriorityQueue<String>(connectionsByIp.size(), (ip1, ip2) -> {
                        int connections1 = connectionsByIp.get(ip1) == null ? 0 : connectionsByIp.get(ip1).size();
                        int connections2 = connectionsByIp.get(ip2) == null ? 0 : connectionsByIp.get(ip2).size();
                        return connections1 - connections2;
                    });

            PriorityQueue<String> topicsByIpQueue =
                    new PriorityQueue<String>(connectionsByIp.size(), (ip1, ip2) -> {
                        int channels1 = connectionsByIp.get(ip1) == null ? 0 :
                                connectionsByIp.get(ip1).stream()
                                        .map(NettyConnectionHolder::getSubscribedChannels).mapToInt(Set::size).sum();
                        int channels2 = connectionsByIp.get(ip2) == null ? 0 :
                                connectionsByIp.get(ip2).stream()
                                        .map(NettyConnectionHolder::getSubscribedChannels).mapToInt(Set::size).sum();
                        return channels2 - channels1;
                    });

            connectionsByIpQueue.addAll(connectionsByIp.keySet());
            topicsByIpQueue.addAll(connectionsByIp.keySet());

            for (int i = 1; i <= 10; i++) {
                if (!connectionsByIpQueue.isEmpty()) {
                    String ip = connectionsByIpQueue.poll();
                    LOGGER.info("connectionsByIpQueue rank " + i + ",ip: " + ip +
                            ", connectionCount:" + (connectionsByIp.get(ip) == null ? 0 : connectionsByIp.get(ip).size()));
                }
                if (!topicsByIpQueue.isEmpty()) {
                    String ip = topicsByIpQueue.poll();
                    LOGGER.info("topicsByIpQueue rank " + i + ",ip: " + ip +
                            ", topicsCount:" + (connectionsByIp.get(ip) == null ? 0 :
                            connectionsByIp.get(ip).stream().map(NettyConnectionHolder::getSubscribedChannels).mapToInt(Set::size).sum()));
                }
            }
        } catch (Exception e) {
            LOGGER.warn("Get exception when checkIpSubscription, error:", e);
        }
    }

    /**
     * 打印出按照channelRegistry的value降序排名前8个的信息。
     */
    private static void checkChannels() {
        List<Map.Entry<String, ConcurrentHashMap.KeySetView<NettyConnectionHolder, Boolean>>> sortedList = new ArrayList<>(channelRegistry.entrySet());
        sortedList.sort(Comparator.comparing((Map.Entry<String, ConcurrentHashMap.KeySetView<NettyConnectionHolder, Boolean>> entry) -> entry.getValue().size()).reversed());
        int index = 0;
        for (Map.Entry<String, ConcurrentHashMap.KeySetView<NettyConnectionHolder, Boolean>> entry : sortedList) {
            LOGGER.info("channel sub rank " + index++ + ", channel:" + entry.getKey() + " subCount:" + entry.getValue().size());
            if (index >= 8) {
                break;
            }
        }
    }
}

