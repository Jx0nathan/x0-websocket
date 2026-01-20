package core.server.disruptor;

import com.lmax.disruptor.*;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
import com.supercode.master.websocket.enums.PushMessageType;
import core.common.enums.ClientOperationType;
import core.common.enums.CloseReason;
import core.common.exception.LogExceptionHandler;
import core.common.requesut.ClientOperation;
import core.common.requesut.MessageEvent;
import core.server.NettyConnectionHolder;
import core.server.schedule.StatusChecker;
import core.common.threadFactory.DisruptorThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * @author jonathan.ji
 */
public class EventDisruptor {
    private static final Logger LOGGER = LoggerFactory.getLogger(EventDisruptor.class);
    private static final int DEFAULT_SUB_DISRUPTOR_BUFFER_SIZE = 512 * 1024;
    private static final int SUBSCRIBE_CHANNELS_LIMIT = 200;
    private static final int MESSAGE_RINGBUFFER_COUNT = 2;
    private static final Disruptor<OperationElement> ELEMENT_DISRUPTOR = new Disruptor<>(
            OperationElement::new,
            DEFAULT_SUB_DISRUPTOR_BUFFER_SIZE,
            new DisruptorThreadFactory("event-disruptor"),
            ProducerType.MULTI,
            new BlockingWaitStrategy()
    );
    private static final RingBuffer<OperationElement> ELEMENT_DISRUPTOR_RING_BUFFER = ELEMENT_DISRUPTOR.getRingBuffer();

    private static final List<RingBuffer<MessageEvent>> MESSAGE_PUSH_RING_BUFFER = new ArrayList<>(MESSAGE_RINGBUFFER_COUNT);

    /**
     * 以channelName的纬度管理连接持有者，并且可以将连接持有者添加或者从中删除
     */
    private static final Map<String, ConcurrentHashMap.KeySetView<NettyConnectionHolder, Boolean>> CONNECTION_REGISTRY_CHANNEL_NAME = new ConcurrentHashMap<>();

    /**
     * 以sessionId的纬度管理连接持有者，并且可以将连接持有者添加或者从中删除
     */
    private static final Map<Long, NettyConnectionHolder> CONNECTION_REGISTRY_SESSION_ID = new ConcurrentHashMap<>();

    private static final ConcurrentHashMap.KeySetView<NettyConnectionHolder, Boolean> CONNECTION_HOLDERS = ConcurrentHashMap.newKeySet();

    public static void start() {
        initAndStartPushMsgToClientDisruptor();
        initAndStartServerDisruptor();
    }

    /**
     * create a set of Disruptor to push data to clients
     * this function can also encapsulate message data and compress it for transmission to improve performance.
     */
    private static void initAndStartPushMsgToClientDisruptor() {
        List<Disruptor<MessageEvent>> messagePushDisruptorList = new ArrayList<>();
        for (int index = 0; index < MESSAGE_RINGBUFFER_COUNT; index++) {
            messagePushDisruptorList.add(new Disruptor<>(
                    MessageEvent::new,
                    DEFAULT_SUB_DISRUPTOR_BUFFER_SIZE,
                    new DisruptorThreadFactory("push-client-disruptor-" + index),
                    ProducerType.MULTI,
                    new LiteBlockingWaitStrategy()
            ));
        }

        for (Disruptor<MessageEvent> messagePushDisruptor : messagePushDisruptorList) {
            MESSAGE_PUSH_RING_BUFFER.add(messagePushDisruptor.getRingBuffer());
            messagePushDisruptor.handleEventsWith((event, sequence, endOfBatch) -> {
                NettyConnectionHolder holder = event.getConnectionHolder();
                try {
                    // the logic is push message to client
                    if (!holder.isOnClose() && !holder.pushMessage(event)) {
                        unRegister(holder, CloseReason.CLOSE_STATE);
                    }
                } catch (Exception e) {
                    LOGGER.warn("issue happens when try to push message", e);
                    unRegister(holder, CloseReason.INTERNAL_ERROR);
                } finally {
                    event.clean();
                }
            });
            messagePushDisruptor.setDefaultExceptionHandler(new LogExceptionHandler<>());
            messagePushDisruptor.start();
        }
    }

    private static void initAndStartServerDisruptor() {
        ELEMENT_DISRUPTOR.handleEventsWith((event, sequence, endOfBatch) -> {
            NettyConnectionHolder connectionHolder = Objects.requireNonNull(event.getConnectionHolder());
            ClientOperation clientOperation = Objects.requireNonNull(event.getClientOperation());
            switch (clientOperation.getType()) {
                case REGISTER: {
                    LOGGER.info("register event ip: " + connectionHolder.getIpAddress() + ",session id: " + connectionHolder.getSessionId());
                    connectionHolder.getSubscribedChannels()
                            .forEach(channelName -> CONNECTION_REGISTRY_CHANNEL_NAME.compute(channelName, (k, v) -> v == null ? ConcurrentHashMap.newKeySet() : v).add(connectionHolder));

                    if (Objects.nonNull(connectionHolder.getSessionId())) {
                        CONNECTION_REGISTRY_SESSION_ID.put(connectionHolder.getSessionId(), connectionHolder);
                    }

                    CONNECTION_HOLDERS.add(connectionHolder);
                    break;
                }
                case UNREGISTER: {
                    connectionHolder.getSubscribedChannels().forEach(channel -> {
                        if (CONNECTION_REGISTRY_CHANNEL_NAME.containsKey(channel)) {
                            CONNECTION_REGISTRY_CHANNEL_NAME.get(channel).remove(connectionHolder);
                            if (CONNECTION_REGISTRY_CHANNEL_NAME.get(channel).isEmpty()) {
                                CONNECTION_REGISTRY_CHANNEL_NAME.remove(channel);
                            }
                        }
                    });
                    // session id maybe null
                    if (Objects.nonNull(connectionHolder.getSessionId())) {
                        CONNECTION_REGISTRY_SESSION_ID.remove(connectionHolder.getSessionId());
                    }
                    CONNECTION_HOLDERS.remove(connectionHolder);
                    break;
                }
                case SUBSCRIBE: {
                    // Subscribe处理客户端需要订阅某个消息频道时的操作。遍历客户端指定的所有频道，并将其添加到连接持有者的已订阅频道(subscribedChannels)中
                    clientOperation.getParams().forEach(channelName -> {
                        if (connectionHolder.getSubscribedChannels().add(channelName)) {
                            CONNECTION_REGISTRY_CHANNEL_NAME.compute(channelName, (k, v) -> v == null ? ConcurrentHashMap.newKeySet() : v).add(connectionHolder);
                            if (connectionHolder.getSubscribedChannels().size() > SUBSCRIBE_CHANNELS_LIMIT) {
                                // 如果此连接持有者的已订阅频道数量是否超过限制，解除注册(unregister)
                                unRegister(connectionHolder, CloseReason.SUBSCRIBED_CHANNELS_EXCEEDS);
                            }
                        }
                    });
                    break;
                }
                case UNSUBSCRIBE: {
                    // 将客户端取消订阅的频道(channel)从连接持有者的已订阅频道中删除，并删除该频道与连接持有者之间的映射关系
                    clientOperation.getParams().forEach(channel -> {
                        if (connectionHolder.getSubscribedChannels().remove(channel)) {
                            // 移出Channel注册表
                            ConcurrentHashMap.KeySetView<NettyConnectionHolder, Boolean> registry = CONNECTION_REGISTRY_CHANNEL_NAME.get(channel);
                            if (registry != null) {
                                registry.remove(connectionHolder);
                                if (registry.isEmpty()) {
                                    CONNECTION_REGISTRY_CHANNEL_NAME.remove(channel);
                                }
                            }
                        }
                    });
                    break;
                }
                default: {
                    break;
                }
            }
            event.clean();
        });
        ELEMENT_DISRUPTOR.start();
    }

    public static void pushMessage(PushMessageType messageType, String messageTarget, byte[] bm) {
        if (PushMessageType.CHANNEL.equals(messageType)) {
            CONNECTION_REGISTRY_CHANNEL_NAME.getOrDefault(messageTarget, ConcurrentHashMap.newKeySet())
                    .forEach(conn ->
                            MESSAGE_PUSH_RING_BUFFER.get(conn.getMessageRingBufferIndex())
                                    .publishEvent((event, sequence) -> {
                                        event.setConnectionHolder(conn);
                                        if (conn.isCombined()) {
                                            event.setData(("{\"stream\":\"" + messageTarget + "\",\"data\":" + new String(bm) + "}").getBytes());
                                        } else {
                                            event.setData(bm);
                                        }
                                    }));
        }

        if (PushMessageType.SESSION.equals(messageType)) {
            NettyConnectionHolder holder = CONNECTION_REGISTRY_SESSION_ID.get(Long.valueOf(messageTarget));
            if (Objects.nonNull(holder)) {
                MESSAGE_PUSH_RING_BUFFER.get(holder.getMessageRingBufferIndex())
                        .publishEvent((event, sequence) -> {
                            event.setConnectionHolder(holder);
                            event.setData(bm);
                        });
            }
        }
    }

    /**
     * 通过ringbuffer发布事件，将连接持有者注册到WebSocket
     */
    public static void register(NettyConnectionHolder conn) {
        ELEMENT_DISRUPTOR_RING_BUFFER.publishEvent((event, sequence, arg0, arg1) -> {
            event.setConnectionHolder(arg0);
            event.setClientOperation(arg1);
        }, conn, new ClientOperation(ClientOperationType.REGISTER, new HashSet<>()));
    }

    /**
     * 用于从WebSocket中注销连接持有者
     */
    public static void unRegister(NettyConnectionHolder conn, CloseReason closeReason) {
        try {
            conn.close(closeReason);
        } catch (Exception e) {
            StatusChecker.connectionOnClose.add(conn);
            LOGGER.warn("Get exception when try to close connection with ip-{}", conn.getIpAddress(), e);
        } finally {
            ELEMENT_DISRUPTOR_RING_BUFFER.publishEvent(EVENT_TRANSLATOR_TWO_ARG, conn, new ClientOperation(ClientOperationType.UNREGISTER, new HashSet<>()));
        }
    }

    /**
     * subscribe函数用于为特定连接持有者（NettyConnectionHolder）订阅特定频道
     */
    public static void subscribe(NettyConnectionHolder conn, Set<String> channels) {
        if (!channels.isEmpty()) {
            ELEMENT_DISRUPTOR_RING_BUFFER.publishEvent(
                    EVENT_TRANSLATOR_TWO_ARG,
                    conn,
                    new ClientOperation(ClientOperationType.SUBSCRIBE, channels)
            );
        }
    }

    /**
     * unsubscribe函数用于取消订阅特定频道
     */
    public static void unsubscribe(NettyConnectionHolder conn, Set<String> channels) {
        ELEMENT_DISRUPTOR_RING_BUFFER.publishEvent(
                EVENT_TRANSLATOR_TWO_ARG,
                conn,
                new ClientOperation(ClientOperationType.UNSUBSCRIBE, channels)
        );
    }

    /**
     * 发送连接关闭消息：sendCloseFrameToAll函数可以向所有连接持有者发送关闭帧
     */
    public void sendCloseFrameToAll() {
        for (NettyConnectionHolder conn : CONNECTION_HOLDERS) {
            conn.sendCloseFrame();
        }
    }

    /**
     * 禁止特定IP的连接持有者
     */
    public void banIps(Set<String> ips) {
        for (NettyConnectionHolder holder : CONNECTION_HOLDERS) {
            if (ips.contains(holder.getIpAddress())) {
                unRegister(holder, CloseReason.BANNED);
            }
        }
    }

    /**
     * getIpsInfo和ipChannels函数可以获取已连接IP的相关连接信息
     */
    public String getIpsInfo(Set<String> ips) {
        Map<String, List<NettyConnectionHolder>> connectionsByIp = CONNECTION_HOLDERS.stream()
                .filter(holder -> ips.contains(holder.getIpAddress()))
                .collect(Collectors.groupingBy(NettyConnectionHolder::getIpAddress));

        return ips.stream()
                .map(ip -> "Ip(" + ip + "): connectionCount=" +
                        (connectionsByIp.get(ip) != null ? connectionsByIp.get(ip).size() : 0) +
                        ",topicsSubscribe=" +
                        (connectionsByIp.get(ip) != null ?
                                connectionsByIp.get(ip).stream()
                                        .map(NettyConnectionHolder::getSubscribedChannels)
                                        .mapToInt(Set::size)
                                        .sum() : 0))
                .collect(Collectors.joining("|"));
    }

    public String ipChannels(String ip) {
        Set<String> subscribedChannels = CONNECTION_HOLDERS.stream()
                .filter(holder -> ip.equals(holder.getIpAddress()))
                .map(NettyConnectionHolder::getSubscribedChannels)
                .flatMap(Set::stream)
                .collect(Collectors.toSet());

        return String.join(",", subscribedChannels);
    }

    public String getIpsConnInfo(Set<String> ips) {
        return CONNECTION_HOLDERS.stream()
                .filter(holder -> ips.contains(holder.getIpAddress()))
                .map(NettyConnectionHolder::toString)
                .collect(Collectors.joining(","));
    }

    /**
     * getAllIps函数可以获取所有连接持有者所在的IP地址
     */
    public String getAllIps() {
        return CONNECTION_HOLDERS.stream()
                .map(NettyConnectionHolder::getIpAddress)
                .collect(Collectors.joining("|"));
    }

    private static final EventTranslatorTwoArg<OperationElement, NettyConnectionHolder, ClientOperation> EVENT_TRANSLATOR_TWO_ARG =
            (event, sequence, connectionHolder, clientOperation) -> {
                event.setConnectionHolder(connectionHolder);
                event.setClientOperation(clientOperation);
            };

    public static Set<NettyConnectionHolder> getConnectionHolders() {
        return new HashSet<>(CONNECTION_HOLDERS.getMap().keySet());
    }

    public static Map<String, ConcurrentHashMap.KeySetView<NettyConnectionHolder, Boolean>> getConnectionRegistryChannelName() {
        return CONNECTION_REGISTRY_CHANNEL_NAME;
    }
}
