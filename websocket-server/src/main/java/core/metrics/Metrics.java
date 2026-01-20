package core.metrics;

import core.server.disruptor.EventDisruptor;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.stereotype.Component;


@Component
public class Metrics implements MeterBinder {

    private static final String ONLINE_CLIENT = "websocket.online.client";

    @Override
    public void bindTo(MeterRegistry registry) {
        // websocket.online.client
        Gauge.builder(ONLINE_CLIENT, () -> EventDisruptor.getConnectionHolders().size())
                .description("current online client")
                .register(registry);

    }
}
