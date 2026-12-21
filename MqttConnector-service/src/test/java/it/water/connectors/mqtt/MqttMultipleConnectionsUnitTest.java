package it.water.connectors.mqtt;

import it.water.connectors.mqtt.api.MqttMessageReceiver;
import it.water.connectors.mqtt.model.MqttConnectionConfiguration;
import it.water.connectors.mqtt.model.MqttMessage;
import it.water.connectors.mqtt.service.MqttConnectorSystemServiceImpl;
import it.water.connectors.mqtt.util.MqttConnectorConstants;
import it.water.core.api.bundle.ApplicationProperties;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class MqttMultipleConnectionsUnitTest {
    private static MqttConnectionConfiguration configuration(String clientId) {
        return MqttConnectionConfiguration.builder().brokerUrl("tcp://fixture:1883")
                .clientId(clientId).username("user-" + clientId).password("fixture-only")
                .reconnectDelayMs(20).build();
    }

    @Test
    void twoConnectionsUseIndependentCredentialsTopicsAndPublishes() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.open("device-a");
            fixture.open("device-b");
            Client a = fixture.clients.get("device-a");
            Client b = fixture.clients.get("device-b");
            assertEquals("user-device-a", a.options.getUserName());
            assertEquals("user-device-b", b.options.getUserName());
            CountDownLatch messages = new CountDownLatch(2);
            List<String> delivered = Collections.synchronizedList(new ArrayList<>());
            fixture.service.registerMessageReceiver("device-a", message -> {
                delivered.add("a:" + new String(message.getPayload())); messages.countDown();
            }, "a/#");
            fixture.service.registerMessageReceiver("device-b", message -> {
                delivered.add("b:" + new String(message.getPayload())); messages.countDown();
            }, "b/#");
            verify(a.client).subscribe("a/#", 1);
            verify(b.client).subscribe("b/#", 1);
            a.callback.messageArrived("a/update", new org.eclipse.paho.client.mqttv3.MqttMessage("one".getBytes()));
            b.callback.messageArrived("b/update", new org.eclipse.paho.client.mqttv3.MqttMessage("two".getBytes()));
            assertTrue(messages.await(2, TimeUnit.SECONDS));
            assertEquals(2, delivered.size());
            assertTrue(delivered.containsAll(List.of("a:one", "b:two")));
            byte[] payload = "out".getBytes();
            fixture.service.publish("device-a", "a/receive", payload);
            verify(a.client).publish("a/receive", payload, 1, false);
            verify(b.client, never()).publish(anyString(), any(byte[].class), anyInt(), anyBoolean());
            assertFalse(fixture.service.isConnected());
            assertTrue(fixture.service.isConnected("device-a"));
            assertTrue(fixture.service.isConnected("device-b"));
        }
    }

    @Test
    void reconnectNotificationsAndResubscriptionsStayOnTheirOwnConnection() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.open("device-a"); fixture.open("device-b");
            Client a = fixture.clients.get("device-a");
            Client b = fixture.clients.get("device-b");
            CountDownLatch notified = new CountDownLatch(3);
            List<String> states = Collections.synchronizedList(new ArrayList<>());
            fixture.service.registerMessageReceiver("device-a", new MqttMessageReceiver() {
                public void receive(MqttMessage message) { }
                public void onConnectionStateChanged(boolean connected, long sequence) {
                    states.add(connected + ":" + sequence); notified.countDown();
                }
            }, "a/#");
            MqttMessageReceiver other = mock(MqttMessageReceiver.class);
            fixture.service.registerMessageReceiver("device-b", other, "b/#");
            a.callback.connectComplete(false, "tcp://fixture:1883");
            a.connected.set(false);
            a.callback.connectionLost(new IllegalStateException("fixture"));
            a.connected.set(true);
            a.callback.connectComplete(true, "tcp://fixture:1883");
            assertTrue(notified.await(2, TimeUnit.SECONDS));
            assertEquals(List.of("true:1", "false:2", "true:3"), states);
            verify(a.client, times(3)).subscribe("a/#", 1);
            verify(b.client, times(1)).subscribe("b/#", 1);
            verifyNoInteractions(other);
            assertTrue(fixture.service.isConnected("device-b"));
        }
    }

    @Test
    void closeOneConnectionLeavesOtherAliveAndIdCanBeReopened() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.open("device-a"); fixture.open("device-b");
            Client a = fixture.clients.get("device-a");
            Client b = fixture.clients.get("device-b");
            fixture.service.closeConnection("device-a");
            fixture.service.closeConnection("device-a");
            assertFalse(fixture.service.isConnected("device-a"));
            assertTrue(fixture.service.isConnected("device-b"));
            verify(a.client).disconnectForcibly(1000, 1000);
            verify(a.client).close(true);
            verify(b.client, never()).close(anyBoolean());
            assertThrows(IllegalStateException.class, () -> fixture.service.publish("device-a", "a", new byte[0]));
            fixture.open("device-a");
            assertTrue(fixture.service.isConnected("device-a"));
        }
    }

    @Test
    void invalidDuplicateAndCollidingConnectionsAreRejectedWithoutReplacingExistingClient() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.open("device-a");
            assertThrows(IllegalStateException.class, () -> fixture.service.openConnection("device-a", configuration("new-client")));
            assertThrows(IllegalArgumentException.class, () -> fixture.service.openConnection("device-b", configuration("device-a")));
            assertThrows(IllegalArgumentException.class, () -> fixture.service.openConnection("default", configuration("x")));
            assertThrows(IllegalArgumentException.class, () -> fixture.service.closeConnection("default"));
            assertThrows(IllegalArgumentException.class, () -> fixture.service.openConnection(" ", configuration("x")));
            assertThrows(NullPointerException.class, () -> fixture.service.openConnection("x", null));
            assertThrows(IllegalArgumentException.class, () -> fixture.service.openConnection("x",
                    MqttConnectionConfiguration.builder().brokerUrl("tcp://fixture:1883").clientId("x").username("u").build()));
            assertThrows(IllegalArgumentException.class, () -> fixture.service.openConnection("x",
                    MqttConnectionConfiguration.builder().clientId("x").build()));
            assertThrows(IllegalArgumentException.class, () -> fixture.service.openConnection("x",
                    MqttConnectionConfiguration.builder().brokerUrl("tcp://fixture:1883").clientId("x").qos(3).build()));
            assertEquals(1, fixture.clients.size());
            assertTrue(fixture.service.isConnected("device-a"));
        }
    }

    @Test
    void deactivateClosesAllConnectionsAndRejectsNewOnes() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.open("device-a"); fixture.open("device-b");
            fixture.service.deactivate();
            for (Client client : fixture.clients.values()) verify(client.client).close(true);
            assertFalse(fixture.service.isConnected("device-a"));
            assertFalse(fixture.service.isConnected("device-b"));
            assertThrows(IllegalStateException.class, () -> fixture.service.openConnection("x", configuration("x")));
        }
    }

    @Test
    void unregisterOnOneConnectionDoesNotUnsubscribeTheOther() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.open("device-a"); fixture.open("device-b");
            MqttMessageReceiver receiver = mock(MqttMessageReceiver.class);
            fixture.service.registerMessageReceiver("device-a", receiver, "same/#");
            fixture.service.registerMessageReceiver("device-b", receiver, "same/#");
            fixture.service.unregisterMessageReceiver("device-a", receiver, "same/#");
            verify(fixture.clients.get("device-a").client).unsubscribe("same/#");
            verify(fixture.clients.get("device-b").client, never()).unsubscribe(anyString());
        }
    }

    @Test
    void failedFirstConnectIsRetriedWithoutBlockingAnotherConnection() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.service.openConnection("retry", configuration("retry"));
            Client retry = fixture.clients.get("retry");
            assertTrue(retry.failed.await(2, TimeUnit.SECONDS));
            fixture.open("device-b");
            assertTrue(fixture.service.isConnected("device-b"));
            assertTrue(retry.started.await(2, TimeUnit.SECONDS));
            assertTrue(fixture.service.isConnected("retry"));
            verify(retry.client, times(2)).connect(any(MqttConnectOptions.class));
        }
    }

    @Test
    void configurationDoesNotExposeCredentialsInToString() {
        var builder = MqttConnectionConfiguration.builder().password("secret-fixture");
        assertFalse(builder.toString().contains("secret-fixture"));
        assertFalse(builder.build().toString().contains("secret-fixture"));
    }

    @Test
    void existingDefaultMethodsStillWorkAlongsideNamedConnections() throws Exception {
        try (Fixture fixture = new Fixture(true)) {
            Client defaultClient = fixture.clients.get("default-client");
            assertTrue(defaultClient.started.await(2, TimeUnit.SECONDS));
            fixture.open("device-b");
            MqttMessageReceiver receiver = mock(MqttMessageReceiver.class);
            fixture.service.registerMessageReceiver(receiver, "default/#");
            byte[] payload = "fixture".getBytes();
            fixture.service.publish("default/out", payload);
            fixture.service.publish(MqttMessage.from("default/out", payload, 2, true));
            verify(defaultClient.client).subscribe("default/#", 1);
            verify(defaultClient.client).publish("default/out", payload, 1, false);
            verify(defaultClient.client).publish("default/out", payload, 2, true);
            assertTrue(fixture.service.isConnected());
            fixture.service.unregisterMessageReceiver(receiver, "default/#");
            verify(defaultClient.client).unsubscribe("default/#");
            assertThrows(IllegalArgumentException.class, () -> fixture.service.openConnection("duplicate",
                    configuration("default-client")));
            fixture.service.closeConnection("device-b");
            assertTrue(fixture.service.isConnected());
        }
    }

    @Test
    void sharedTopicReceiversAndDisconnectedUnregisterRemainIndependent() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.open("device-a");
            Client client = fixture.clients.get("device-a");
            MqttMessageReceiver first = mock(MqttMessageReceiver.class);
            MqttMessageReceiver second = mock(MqttMessageReceiver.class);
            fixture.service.registerMessageReceiver("device-a", first, "a/#");
            fixture.service.registerMessageReceiver("device-a", first, "a/#");
            fixture.service.registerMessageReceiver("device-a", second, "a/#");
            verify(client.client, times(1)).subscribe("a/#", 1);
            client.connected.set(false);
            fixture.service.registerMessageReceiver("device-a", second, "other/#");
            fixture.service.unregisterMessageReceiver("device-a", first, "a/#");
            fixture.service.unregisterMessageReceiver("device-a", second, "a/#");
            verify(client.client, never()).unsubscribe(anyString());
            client.callback.messageArrived("unmatched", new org.eclipse.paho.client.mqttv3.MqttMessage(new byte[0]));
            verifyNoInteractions(first, second);
            fixture.service.deactivate();
            client.callback.messageArrived("other/x", new org.eclipse.paho.client.mqttv3.MqttMessage(new byte[0]));
            client.callback.connectionLost(null);
            client.callback.connectComplete(true, "tcp://fixture:1883");
            verifyNoInteractions(first, second);
        }
    }

    @Test
    void anonymousConnectionWithBlankUsernameDoesNotSendCredentials() throws Exception {
        try (Fixture fixture = new Fixture()) {
            fixture.service.openConnection("anonymous", MqttConnectionConfiguration.builder()
                    .brokerUrl("tcp://fixture:1883").clientId("anonymous").username("").build());
            Client client = fixture.clients.get("anonymous");
            assertTrue(client.started.await(2, TimeUnit.SECONDS));
            assertNull(client.options.getUserName());
            assertNull(client.options.getPassword());
            assertTrue(fixture.service.isConnected("anonymous"));
        }
    }

    private static final class Client {
        final MqttClient client = mock(MqttClient.class);
        final AtomicBoolean connected = new AtomicBoolean();
        final CountDownLatch started = new CountDownLatch(1);
        final CountDownLatch failed = new CountDownLatch(1);
        final AtomicInteger attempts = new AtomicInteger();
        volatile MqttCallbackExtended callback;
        volatile MqttConnectOptions options;

        Client(boolean failFirst) throws MqttException {
            doAnswer(call -> { callback = call.getArgument(0); return null; }).when(client).setCallback(any());
            when(client.isConnected()).thenAnswer(call -> connected.get());
            doAnswer(call -> {
                if (attempts.incrementAndGet() == 1 && failFirst) {
                    failed.countDown(); throw new MqttException(MqttException.REASON_CODE_SERVER_CONNECT_ERROR);
                }
                options = call.getArgument(0); connected.set(true); started.countDown(); return null;
            }).when(client).connect(any(MqttConnectOptions.class));
            doAnswer(call -> { connected.set(false); return null; }).when(client).close(anyBoolean());
        }
    }

    private static final class Fixture implements AutoCloseable {
        final ConcurrentHashMap<String, Client> clients = new ConcurrentHashMap<>();
        final MqttConnectorSystemServiceImpl service = new MqttConnectorSystemServiceImpl() {
            @Override
            protected MqttClient createClient(MqttConnectionConfiguration configuration) throws MqttException {
                Client client = new Client(configuration.getClientId().equals("retry"));
                clients.put(configuration.getClientId(), client);
                return client.client;
            }
        };

        Fixture() { this(false); }

        Fixture(boolean defaultEnabled) {
            ApplicationProperties properties = mock(ApplicationProperties.class, CALLS_REAL_METHODS);
            if (defaultEnabled) {
                when(properties.getProperty(MqttConnectorConstants.WATER_MQTT_BROKER_URL)).thenReturn("tcp://fixture:1883");
                when(properties.getProperty(MqttConnectorConstants.WATER_MQTT_CLIENT_ID)).thenReturn("default-client");
                when(properties.getProperty(MqttConnectorConstants.WATER_MQTT_USERNAME)).thenReturn("user-default-client");
                when(properties.getProperty(MqttConnectorConstants.WATER_MQTT_PASSWORD)).thenReturn("fixture-only");
            }
            service.activate(properties);
        }

        void open(String id) throws InterruptedException {
            service.openConnection(id, configuration(id));
            assertTrue(clients.get(id).started.await(2, TimeUnit.SECONDS));
        }

        public void close() { service.deactivate(); }
    }
}
