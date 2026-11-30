package com.fourbytees.common.jms;

import com.fourbytees.common.config.Env;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.jms.Connection;
import javax.jms.DeliveryMode;
import javax.jms.Destination;
import javax.jms.JMSException;
import javax.jms.MessageProducer;
import javax.jms.Session;
import javax.jms.TextMessage;

public class JmsSupplier {
    private static final Logger log = LoggerFactory.getLogger(JmsSupplier.class);

    @FunctionalInterface
    public interface Sender {
        void send(String queue, String payload, boolean persistent) throws Exception;
    }

    private final String url;
    private final long redeliveryInitialDelayMs;
    private final double redeliveryBackoff;
    private final long redeliveryMaxDelayMs;
    private final int redeliveryMax;
    private Connection connection;

    public JmsSupplier(String url) {
        this(url,
                Env.getLong("JMS_REDELIVERY_INITIAL_DELAY_MS", 500),
                Env.getDouble("JMS_REDELIVERY_BACKOFF_MULTIPLIER", 2.0),
                Env.getLong("JMS_REDELIVERY_MAX_DELAY_MS", 10_000),
                Env.getInt("JMS_REDELIVERY_MAXIMUM_REDELIVERIES", -1));
    }

    public JmsSupplier(String url, long initialDelayMs, double backoff, long maxDelayMs, int maxRedeliveries) {
        this.url = url;
        this.redeliveryInitialDelayMs = initialDelayMs;
        this.redeliveryBackoff = backoff;
        this.redeliveryMaxDelayMs = maxDelayMs;
        this.redeliveryMax = maxRedeliveries;
    }

    public String url() {
        return url;
    }

    public synchronized Connection connection() throws JMSException {
        if (connection == null) {
            log.info("Connecting to ActiveMQ at {}", url);
            connection = JmsClientFactory.createConnection(url, redeliveryInitialDelayMs, redeliveryBackoff,
                    redeliveryMaxDelayMs, redeliveryMax);
        }
        return connection;
    }

    public synchronized void reset() {
        if (connection != null) {
            try {
                connection.close();
            } catch (Exception ignored) {
                // already broken
            }
            connection = null;
        }
    }

    public boolean isAvailable() {
        try {
            connection();
            return true;
        } catch (Exception e) {
            reset();
            return false;
        }
    }

    public Sender sender() {
        return (queue, payload, persistent) -> {
            try {
                Connection conn = connection();
                try (Session session = conn.createSession(false, Session.AUTO_ACKNOWLEDGE)) {
                    Destination destination = session.createQueue(queue);
                    try (MessageProducer producer = session.createProducer(destination)) {
                        producer.setDeliveryMode(persistent ? DeliveryMode.PERSISTENT : DeliveryMode.NON_PERSISTENT);
                        TextMessage message = session.createTextMessage(payload);
                        producer.send(message);
                    }
                }
            } catch (JMSException e) {
                reset();
                throw e;
            }
        };
    }

    public synchronized void close() {
        reset();
    }
}
