package core.common.threadFactory;

import jakarta.validation.constraints.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * @author jonathan.ji
 */
public class DisruptorThreadFactory implements ThreadFactory {
    private static final Logger log = LoggerFactory.getLogger(DisruptorThreadFactory.class);
    private final String prefix;
    private final AtomicInteger threadCount = new AtomicInteger(0);
    private static final Thread.UncaughtExceptionHandler UNCAUGHT_EXCEPTION_HANDLER = (t, e) -> log.error("Uncaught throwable in thread: {}", t.getName(), e);

    public DisruptorThreadFactory(String prefix) {
        this.prefix = prefix;
    }

    @Override
    public Thread newThread(@NotNull Runnable r) {
        Thread t = new Thread(r, prefix + threadCount.getAndIncrement());
        t.setUncaughtExceptionHandler(UNCAUGHT_EXCEPTION_HANDLER);
        return t;
    }
}
