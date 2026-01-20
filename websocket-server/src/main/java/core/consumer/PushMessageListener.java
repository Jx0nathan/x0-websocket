package core.consumer;

import com.supercode.master.utils.json.JacksonUtil;
import com.supercode.master.websocket.vo.PushMessageRequest;
import core.server.NettyWebSocketServer;
import core.server.disruptor.EventDisruptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * @author jonathan.ji
 */
@Component
public class PushMessageListener {

    private static final Logger LOGGER = LoggerFactory.getLogger(NettyWebSocketServer.class);

    @KafkaListener(groupId = "#{'group-' + T(com.supercode.master.utils.net.NetUtil).getLocalHost()}", topics = "wss-push-message")
    public void listen(String content, Acknowledgment acknowledgment) {
        LOGGER.info("PushMessageListener.listen record is {}", content);

        try {
            PushMessageRequest pushMessageRequest = JacksonUtil.from(content, PushMessageRequest.class);
            EventDisruptor.pushMessage(pushMessageRequest.getEventType(), pushMessageRequest.getWssTargetId(), pushMessageRequest.getDetail().getBytes());
        } catch (Exception e) {
            LOGGER.error("PushMessageListener.listen error", e);
        } finally {
            acknowledgment.acknowledge();
        }
    }
}
