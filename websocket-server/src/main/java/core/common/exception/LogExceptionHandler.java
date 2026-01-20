package core.common.exception;

import com.lmax.disruptor.ExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * @author jonathan.ji
 */
public class LogExceptionHandler<T> implements ExceptionHandler<T> {
    private static final Logger LOGGER = LoggerFactory.getLogger(LogExceptionHandler.class);

    @Override
    public void handleEventException(Throwable ex, long sequence, T event) {
        LOGGER.error("error happened with event-{}, error: ", event, ex);
    }

    @Override
    public void handleOnStartException(Throwable ex) {
        LOGGER.error("error happened with start, error ", ex);
    }

    @Override
    public void handleOnShutdownException(Throwable ex) {
        LOGGER.error("error happened with shutdown, error ", ex);
    }
}
