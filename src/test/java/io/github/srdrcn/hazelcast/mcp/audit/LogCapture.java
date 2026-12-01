package io.github.srdrcn.hazelcast.mcp.audit;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.slf4j.LoggerFactory;

import java.util.List;

/** Captures what a logger (and its children) emits while a test runs. */
public final class LogCapture implements AutoCloseable {

    private final Logger logger;
    private final Level previousLevel;
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    private LogCapture(String loggerName, Level level) {
        this.logger = (Logger) LoggerFactory.getLogger(loggerName);
        this.previousLevel = logger.getLevel();
        if (level != null) {
            logger.setLevel(level);
        }
        appender.start();
        logger.addAppender(appender);
    }

    /** Capture one logger at its configured level. */
    public static LogCapture of(String loggerName) {
        return new LogCapture(loggerName, null);
    }

    /** Capture everything (root logger) at the given level, e.g. DEBUG to look for leaked secrets. */
    public static LogCapture everything(Level level) {
        return new LogCapture(org.slf4j.Logger.ROOT_LOGGER_NAME, level);
    }

    /** Formatted messages, including the text of attached exceptions. */
    public List<String> messages() {
        return List.copyOf(appender.list).stream().map(event -> {
            StringBuilder text = new StringBuilder(event.getFormattedMessage());
            var throwable = event.getThrowableProxy();
            while (throwable != null) {
                text.append(" | ").append(throwable.getClassName()).append(": ").append(throwable.getMessage());
                throwable = throwable.getCause();
            }
            return text.toString();
        }).toList();
    }

    @Override
    public void close() {
        logger.detachAppender(appender);
        logger.setLevel(previousLevel);
        appender.stop();
    }
}
