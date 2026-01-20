package core.common.threadFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * @author jonathan.ji
 */
public class WebSocketThreadFactory implements ThreadFactory {
    private static final Logger log = LoggerFactory.getLogger(WebSocketThreadFactory.class);
    private final String name;
    private final String serverName;
    private final AtomicInteger threadCount = new AtomicInteger(0);
    private static final Thread.UncaughtExceptionHandler UNCAUGHT_EXCEPTION_HANDLER = (t, e) -> log.error("Uncaught throwable in thread: {}", t.getName(), e);

    public WebSocketThreadFactory(String name, String serverName) {
        this.serverName = serverName;
        this.name = name;
    }

    @Override
    public Thread newThread(Runnable r) {
        Thread t = new Thread(r, name + "-" + serverName + "-" + threadCount.getAndIncrement());
        t.setUncaughtExceptionHandler(UNCAUGHT_EXCEPTION_HANDLER);
        return t;
    }
}
