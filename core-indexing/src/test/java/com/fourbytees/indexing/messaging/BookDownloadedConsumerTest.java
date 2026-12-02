package com.fourbytees.indexing.messaging;

import com.fourbytees.common.constants.SystemConstants;
import com.fourbytees.common.jms.JmsSupplier;
import com.fourbytees.indexing.service.IndexingFixture;
import com.google.gson.Gson;
import org.apache.activemq.broker.BrokerService;
import org.junit.jupiter.api.Test;

import javax.jms.Connection;
import javax.jms.MessageProducer;
import javax.jms.Session;
import java.net.ServerSocket;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;

class BookDownloadedConsumerTest {
    @Test
    void reconnectsAndConsumesAfterBrokerRestarts() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        String brokerUrl = "tcp://127.0.0.1:" + port;
        BrokerService broker = startBroker(brokerUrl);
        IndexingFixture fixture = new IndexingFixture();
        fixture.downloaded(91, "ocean voyage");
        JmsSupplier jms = new JmsSupplier(brokerUrl, 50, 2.0, 500, -1);
        AtomicBoolean running = new AtomicBoolean(true);
        BookDownloadedHandler handler = new BookDownloadedHandler(fixture.orchestrator,
                fixture.coord.map(SystemConstants.MAP_BOOK_RETRIES), fixture.bookState, fixture.config);
        Thread consumerThread = new Thread(
                new BookDownloadedConsumer(jms, fixture.config, handler, running), "consumer-reconnect-test");
        consumerThread.start();

        try {
            jms.connection();
            broker.stop();
            broker.waitUntilStopped();
            Thread.sleep(1_200);
            broker = startBroker(brokerUrl);

            try (Connection producerConnection = new JmsSupplier(brokerUrl).connection();
                 Session session = producerConnection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                 MessageProducer producer = session.createProducer(session.createQueue(
                         SystemConstants.QUEUE_BOOKS_DOWNLOADED))) {
                producer.send(session.createTextMessage(new Gson().toJson(
                        new com.fourbytees.common.events.BookDownloaded("evt-91", 91, "document:91"))));
            }

            long deadline = System.currentTimeMillis() + 10_000;
            while (fixture.writer.writes.get() == 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(50);
            }
            assertEquals(1, fixture.writer.writes.get());
        } finally {
            running.set(false);
            consumerThread.interrupt();
            consumerThread.join(2_000);
            jms.close();
            broker.stop();
            broker.waitUntilStopped();
        }
    }

    private static BrokerService startBroker(String brokerUrl) throws Exception {
        BrokerService broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.addConnector(brokerUrl);
        broker.start();
        broker.waitUntilStarted();
        return broker;
    }

    @Test
    void reconnectDelayIncreasesAndIsBounded() {
        assertEquals(2_000L, BookDownloadedConsumer.nextReconnectDelay(1_000L));
        assertEquals(30_000L, BookDownloadedConsumer.nextReconnectDelay(20_000L));
    }
}
