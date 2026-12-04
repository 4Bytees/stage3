package com.fourbytees.common.jms;

import com.fourbytees.common.config.Env;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.RedeliveryPolicy;

import javax.jms.Connection;
import javax.jms.JMSException;

public class JmsClientFactory {
    public static final int DEFAULT_SEND_TIMEOUT_MS = 5_000;
    public static final int DEFAULT_CLOSE_TIMEOUT_MS = 3_000;

    public static Connection createConnection(String brokerUrl) throws JMSException {
        return createConnection(brokerUrl, defaultSendTimeoutMs(), defaultCloseTimeoutMs());
    }

    public static Connection createConnection(String brokerUrl, int sendTimeoutMs, int closeTimeoutMs) throws JMSException {
        ActiveMQConnectionFactory factory = buildFactory(brokerUrl, sendTimeoutMs, closeTimeoutMs);
        Connection conn = factory.createConnection();
        conn.start();
        return conn;
    }

    public static Connection createConnection(
            String brokerUrl,
            long initialDelayMs,
            double backoffMultiplier,
            long maxDelayMs,
            int maximumRedeliveries) throws JMSException {
        return createConnection(brokerUrl, initialDelayMs, backoffMultiplier, maxDelayMs, maximumRedeliveries,
                defaultSendTimeoutMs(), defaultCloseTimeoutMs());
    }

    public static Connection createConnection(
            String brokerUrl,
            long initialDelayMs,
            double backoffMultiplier,
            long maxDelayMs,
            int maximumRedeliveries,
            int sendTimeoutMs,
            int closeTimeoutMs) throws JMSException {
        ActiveMQConnectionFactory factory = buildFactory(brokerUrl, sendTimeoutMs, closeTimeoutMs);

        RedeliveryPolicy policy = new RedeliveryPolicy();
        policy.setInitialRedeliveryDelay(initialDelayMs);
        policy.setRedeliveryDelay(initialDelayMs);
        policy.setUseExponentialBackOff(backoffMultiplier > 1.0);
        policy.setBackOffMultiplier(backoffMultiplier);
        policy.setMaximumRedeliveryDelay(maxDelayMs);
        policy.setMaximumRedeliveries(maximumRedeliveries);
        factory.setRedeliveryPolicy(policy);

        Connection conn = factory.createConnection();
        conn.start();
        return conn;
    }

    static ActiveMQConnectionFactory buildFactory(String brokerUrl, int sendTimeoutMs, int closeTimeoutMs) {
        ActiveMQConnectionFactory factory = new ActiveMQConnectionFactory(brokerUrl);
        factory.setAlwaysSyncSend(true);
        if (sendTimeoutMs > 0) {
            factory.setSendTimeout(sendTimeoutMs);
        }
        if (closeTimeoutMs > 0) {
            factory.setCloseTimeout(closeTimeoutMs);
        }
        return factory;
    }

    public static int defaultSendTimeoutMs() {
        return Env.getInt("JMS_SEND_TIMEOUT_MS", DEFAULT_SEND_TIMEOUT_MS);
    }

    public static int defaultCloseTimeoutMs() {
        return Env.getInt("JMS_CLOSE_TIMEOUT_MS", DEFAULT_CLOSE_TIMEOUT_MS);
    }
}
