package core.utils;

import org.springframework.beans.BeansException;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * @Author: Aaron Wu
 * @Date: 2023/3/29 17:02
 * @Desc:
 */
@Component
public class KafkaFactory implements ApplicationContextAware {

    private static KafkaTemplate<String, String> KAFKA_TEMPLATE;

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        KAFKA_TEMPLATE = applicationContext.getBean(KafkaTemplate.class);

    }

    public static KafkaTemplate<String, String> getKafkaTemplate() {
        return KAFKA_TEMPLATE;
    }

}
