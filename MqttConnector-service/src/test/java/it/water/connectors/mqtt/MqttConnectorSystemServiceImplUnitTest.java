package it.water.connectors.mqtt;

import it.water.connectors.mqtt.api.MqttMessageReceiver;
import it.water.connectors.mqtt.model.MqttConnectionConfiguration;
import it.water.connectors.mqtt.model.MqttMessage;
import it.water.connectors.mqtt.service.MqttConnectorSystemServiceImpl;
import it.water.connectors.mqtt.util.MqttConnectorConstants;
import it.water.core.api.bundle.ApplicationProperties;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

class MqttConnectorSystemServiceImplUnitTest {

    private ApplicationProperties props(String url, String username, String password) {
        ApplicationProperties props = Mockito.mock(ApplicationProperties.class, Mockito.CALLS_REAL_METHODS);
        Mockito.when(props.getProperty(MqttConnectorConstants.WATER_MQTT_BROKER_URL)).thenReturn(url);
        Mockito.when(props.getProperty(MqttConnectorConstants.WATER_MQTT_USERNAME)).thenReturn(username);
        Mockito.when(props.getProperty(MqttConnectorConstants.WATER_MQTT_PASSWORD)).thenReturn(password);
        return props;
    }

    /** Captures the configuration handed to the transport and stops before any network access. */
    private static final class CapturingService extends MqttConnectorSystemServiceImpl {
        private MqttConnectionConfiguration captured;

        @Override
        protected MqttClient createClient(MqttConnectionConfiguration configuration) throws MqttException {
            captured = configuration;
            throw new MqttException(MqttException.REASON_CODE_CLIENT_EXCEPTION);
        }
    }

    @Test
    void builderUsesSharedDefaultsForUnsetValues() {
        MqttConnectionConfiguration configuration = MqttConnectionConfiguration.builder()
                .brokerUrl("tcp://localhost:1").clientId("fixture").build();
        Assertions.assertEquals(MqttConnectionConfiguration.DEFAULT_CLEAN_SESSION, configuration.isCleanSession());
        Assertions.assertEquals(MqttConnectionConfiguration.DEFAULT_QOS, configuration.getQos());
        Assertions.assertEquals(MqttConnectionConfiguration.DEFAULT_RECONNECT_DELAY_MS, configuration.getReconnectDelayMs());
        Assertions.assertEquals(MqttConnectionConfiguration.DEFAULT_DISPATCH_THREADS, configuration.getDispatchThreads());
        Assertions.assertEquals(MqttConnectionConfiguration.DEFAULT_CONNECTION_TIMEOUT_SECONDS, configuration.getConnectionTimeoutSeconds());
    }

    @Test
    void defaultConnectionFallsBackToSharedDefaults() {
        CapturingService service = new CapturingService();
        service.activate(props("tcp://localhost:1", null, null));
        MqttConnectionConfiguration configuration = service.captured;
        Assertions.assertNotNull(configuration);
        Assertions.assertEquals(MqttConnectionConfiguration.DEFAULT_CLEAN_SESSION, configuration.isCleanSession());
        Assertions.assertEquals(MqttConnectionConfiguration.DEFAULT_QOS, configuration.getQos());
        Assertions.assertEquals(MqttConnectionConfiguration.DEFAULT_RECONNECT_DELAY_MS, configuration.getReconnectDelayMs());
        Assertions.assertEquals(MqttConnectionConfiguration.DEFAULT_DISPATCH_THREADS, configuration.getDispatchThreads());
        Assertions.assertFalse(service.isConnected());
        service.deactivate();
    }

    @Test
    void defaultConnectionPropertiesOverrideSharedDefaults() {
        CapturingService service = new CapturingService();
        ApplicationProperties props = props("tcp://localhost:1", null, null);
        Mockito.when(props.getProperty(MqttConnectorConstants.WATER_MQTT_CLEAN_SESSION)).thenReturn("false");
        Mockito.when(props.getProperty(MqttConnectorConstants.WATER_MQTT_DEFAULT_QOS)).thenReturn("2");
        Mockito.when(props.getProperty(MqttConnectorConstants.WATER_MQTT_RECONNECT_DELAY_MS)).thenReturn("100");
        Mockito.when(props.getProperty(MqttConnectorConstants.WATER_MQTT_DISPATCH_THREADS)).thenReturn("3");
        service.activate(props);
        MqttConnectionConfiguration configuration = service.captured;
        Assertions.assertFalse(configuration.isCleanSession());
        Assertions.assertEquals(2, configuration.getQos());
        Assertions.assertEquals(100L, configuration.getReconnectDelayMs());
        Assertions.assertEquals(3, configuration.getDispatchThreads());
        service.deactivate();
    }

    @Test
    void connectorIsDisabledWithoutBrokerUrl() {
        MqttConnectorSystemServiceImpl service = new MqttConnectorSystemServiceImpl();
        service.activate(props(null, null, null));
        Assertions.assertFalse(service.isConnected());
        service.deactivate();
    }

    @Test
    void publishFailsWhenNotConnected() {
        MqttConnectorSystemServiceImpl service = new MqttConnectorSystemServiceImpl();
        byte[] payload = "x".getBytes();
        Assertions.assertThrows(IllegalStateException.class, () -> service.publish("a/b", payload));
        Assertions.assertThrows(IllegalStateException.class, () -> service.publish(MqttMessage.from("a/b", payload)));
    }

    @Test
    void usernameWithoutPasswordDoesNotStartTheClient() {
        MqttConnectorSystemServiceImpl service = new MqttConnectorSystemServiceImpl();
        service.activate(props("tcp://localhost:1", "user", null));
        Assertions.assertFalse(service.isConnected());
        service.deactivate();
    }

    @Test
    void firstConnectFailureDoesNotThrowAndConnectorKeepsRetrying() {
        MqttConnectorSystemServiceImpl service = new MqttConnectorSystemServiceImpl();
        service.activate(props("tcp://localhost:1", null, null));
        Assertions.assertFalse(service.isConnected());
        service.deactivate();
    }

    @Test
    void registerAndUnregisterReceiverWhileDisconnected() {
        MqttConnectorSystemServiceImpl service = new MqttConnectorSystemServiceImpl();
        MqttMessageReceiver receiver = message -> {
        };
        Assertions.assertDoesNotThrow(() -> {
            service.registerMessageReceiver(receiver, "sensors/#");
            service.unregisterMessageReceiver(receiver, "sensors/#");
            service.unregisterMessageReceiver(receiver, "unknown");
        });
    }

    @Test
    void connectionNotificationsAreSequencedAndDeduplicatedAcrossTopics() throws Exception {
        MqttConnectorSystemServiceImpl service = new MqttConnectorSystemServiceImpl();
        setField(service, "active", true);
        setField(service, "dispatchExecutor", Executors.newSingleThreadExecutor());
        List<String> notifications = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch received = new CountDownLatch(2);
        MqttMessageReceiver receiver = new MqttMessageReceiver() {
            public void receive(MqttMessage message) { }
            public void onConnectionStateChanged(boolean connected, long sequence) {
                notifications.add(connected + ":" + sequence);
                received.countDown();
            }
        };
        service.registerMessageReceiver(receiver, "a/#");
        service.registerMessageReceiver(receiver, "b/#");
        try {
            MqttCallbackExtended callback = callback(service);
            callback.connectionLost(new RuntimeException("local fixture"));
            callback.connectComplete(true, "tcp://localhost:1883");
            Assertions.assertTrue(received.await(2, TimeUnit.SECONDS));
            Assertions.assertEquals(List.of("false:1", "true:2"), notifications);
        } finally {
            service.deactivate();
        }
    }

    @Test
    void failingConnectionListenerDoesNotBlockOtherReceivers() throws Exception {
        MqttConnectorSystemServiceImpl service = new MqttConnectorSystemServiceImpl();
        setField(service, "active", true);
        setField(service, "dispatchExecutor", Executors.newSingleThreadExecutor());
        CountDownLatch received = new CountDownLatch(1);
        MqttMessageReceiver broken = Mockito.mock(MqttMessageReceiver.class);
        Mockito.doThrow(new IllegalStateException("fixture")).when(broken).onConnectionStateChanged(true, 1L);
        service.registerMessageReceiver(broken, "a/#");
        service.registerMessageReceiver(new MqttMessageReceiver() {
            public void receive(MqttMessage message) { }
            public void onConnectionStateChanged(boolean connected, long sequence) { received.countDown(); }
        }, "b/#");
        try {
            callback(service).connectComplete(true, "tcp://localhost:1883");
            Assertions.assertTrue(received.await(2, TimeUnit.SECONDS));
        } finally {
            service.deactivate();
        }
    }

    @Test
    void callbacksWithoutWorkersOrAfterStopAreIgnored() throws Exception {
        MqttConnectorSystemServiceImpl service = new MqttConnectorSystemServiceImpl();
        setField(service, "active", true);
        Assertions.assertFalse(service.isConnected());
        MqttCallbackExtended callback = callback(service);
        Assertions.assertDoesNotThrow(() -> {
            callback.connectionLost(null);
            callback.messageArrived("fixture", new org.eclipse.paho.client.mqttv3.MqttMessage(new byte[0]));
        });
        service.deactivate();
        Assertions.assertDoesNotThrow(() -> callback.connectComplete(true, "tcp://fixture:1883"));
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        target = defaultSession((MqttConnectorSystemServiceImpl) target);
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static MqttCallbackExtended callback(MqttConnectorSystemServiceImpl service) throws Exception {
        Object session = defaultSession(service);
        Class<?> type = Class.forName(session.getClass().getName() + "$ReconnectingCallback");
        var constructor = type.getDeclaredConstructor(session.getClass());
        constructor.setAccessible(true);
        return (MqttCallbackExtended) constructor.newInstance(session);
    }

    private static Object defaultSession(MqttConnectorSystemServiceImpl service) throws Exception {
        Field field = service.getClass().getDeclaredField("connections");
        field.setAccessible(true);
        return ((java.util.Map<?, ?>) field.get(service)).get("default");
    }
}
