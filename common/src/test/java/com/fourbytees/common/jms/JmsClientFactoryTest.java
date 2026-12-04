package com.fourbytees.common.jms;

import org.apache.activemq.ActiveMQConnectionFactory;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JmsClientFactoryTest {
    @Test
    void configuresAlwaysSyncSendAndExplicitSendAndCloseTimeouts() {
        ActiveMQConnectionFactory factory = JmsClientFactory.buildFactory("tcp://127.0.0.1:61616", 4_200, 1_800);
        assertTrue(factory.isAlwaysSyncSend());
        assertEquals(4_200, factory.getSendTimeout());
        assertEquals(1_800, factory.getCloseTimeout());
    }
}
