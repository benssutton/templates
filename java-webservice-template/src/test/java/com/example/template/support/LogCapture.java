package com.example.template.support;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.util.concurrent.TimeUnit;
import org.slf4j.LoggerFactory;

/**
 * Captures one logger's events for a test.
 *
 * <p>Every Micronaut context start resets logback, which detaches all appenders. So a test that
 * captures logs takes {@link #LOGBACK} in READ_WRITE mode with {@code @ResourceLock}, and every
 * class that starts a context takes it in READ mode: no context starts mid-capture.
 *
 * <p>Logback reads MDC and arguments lazily; each event is snapshotted on the logging thread, so a
 * probe's MDC is the one it logged under, not the test thread's.
 */
public final class LogCapture extends ListAppender<ILoggingEvent> implements AutoCloseable {

    public static final String LOGBACK = "logback";

    private final Logger logger;

    private LogCapture(Logger logger) {
        this.logger = logger;
    }

    public static LogCapture attach(String loggerName) {
        LogCapture capture = new LogCapture(logbackLogger(loggerName));
        capture.start();
        capture.logger.addAppender(capture);
        return capture;
    }

    /**
     * While SLF4J initialises on another test thread it hands out substitute loggers, which no
     * appender can attach to; wait for the real one.
     */
    private static Logger logbackLogger(String name) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        org.slf4j.Logger logger = LoggerFactory.getLogger(name);
        while (!(logger instanceof Logger) && System.nanoTime() < deadline) {
            Thread.onSpinWait();
            logger = LoggerFactory.getLogger(name);
        }
        return (Logger) logger;
    }

    public static LogCapture attach(Class<?> loggerClass) {
        return attach(loggerClass.getName());
    }

    @Override
    protected void append(ILoggingEvent e) {
        e.prepareForDeferredProcessing();
        super.append(e);
    }

    @Override
    public void close() {
        logger.detachAppender(this);
        stop();
    }
}
