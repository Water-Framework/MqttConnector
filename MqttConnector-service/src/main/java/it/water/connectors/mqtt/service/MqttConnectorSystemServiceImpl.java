package it.water.connectors.mqtt.service;

import it.water.connectors.mqtt.api.MqttConnectorSystemApi;
import it.water.connectors.mqtt.api.MqttMessageReceiver;
import it.water.connectors.mqtt.model.MqttConnectionConfiguration;
import it.water.connectors.mqtt.model.MqttMessage;
import it.water.connectors.mqtt.util.MqttConnectorConstants;
import it.water.core.api.bundle.ApplicationProperties;
import it.water.core.api.interceptors.OnActivate;
import it.water.core.api.interceptors.OnDeactivate;
import it.water.core.interceptors.annotations.FrameworkComponent;
import it.water.core.service.BaseSystemServiceImpl;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.persist.MemoryPersistence;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Owns the lifecycle of MQTT connections. Existing methods use the property-configured default
 * connection; named connections have independent credentials, subscriptions and retry state.
 */
@FrameworkComponent
public class MqttConnectorSystemServiceImpl extends BaseSystemServiceImpl implements MqttConnectorSystemApi {
    private static final String DEFAULT_CONNECTION = "default";
    private final Map<String, MqttConnectionSession> connections = new HashMap<>();
    private final Map<String, MqttConnectionConfiguration> configurations = new HashMap<>();
    private boolean active;

    public MqttConnectorSystemServiceImpl() {
        // Receivers may register before the Water activation callback.
        connections.put(DEFAULT_CONNECTION, new MqttConnectionSession(DEFAULT_CONNECTION));
    }

    @OnActivate
    public synchronized void activate(ApplicationProperties properties) {
        if (active) return;
        active = true;
        connections.computeIfAbsent(DEFAULT_CONNECTION, MqttConnectionSession::new);
        String url = properties.getPropertyOrDefault(MqttConnectorConstants.WATER_MQTT_BROKER_URL, "");
        if (url.isBlank()) {
            getLog().info("Default MQTT connection disabled: broker URL not set");
            return;
        }
        String clientId = properties.getPropertyOrDefault(MqttConnectorConstants.WATER_MQTT_CLIENT_ID, "");
        if (clientId.isBlank())
            clientId = "water-mqtt-" + properties.getPropertyOrDefault("it.water.node.id", "default");
        try {
            MqttConnectionConfiguration configuration = MqttConnectionConfiguration.builder()
                    .brokerUrl(url).clientId(clientId)
                    .username(properties.getPropertyOrDefault(MqttConnectorConstants.WATER_MQTT_USERNAME, ""))
                    .password(properties.getPropertyOrDefault(MqttConnectorConstants.WATER_MQTT_PASSWORD, ""))
                    .cleanSession(properties.getPropertyOrDefault(MqttConnectorConstants.WATER_MQTT_CLEAN_SESSION,
                            MqttConnectionConfiguration.DEFAULT_CLEAN_SESSION))
                    .qos((int) properties.getPropertyOrDefault(MqttConnectorConstants.WATER_MQTT_DEFAULT_QOS,
                            (long) MqttConnectionConfiguration.DEFAULT_QOS))
                    .reconnectDelayMs(properties.getPropertyOrDefault(MqttConnectorConstants.WATER_MQTT_RECONNECT_DELAY_MS,
                            MqttConnectionConfiguration.DEFAULT_RECONNECT_DELAY_MS))
                    .dispatchThreads((int) properties.getPropertyOrDefault(MqttConnectorConstants.WATER_MQTT_DISPATCH_THREADS,
                            (long) MqttConnectionConfiguration.DEFAULT_DISPATCH_THREADS))
                    .build();
            configuration.validate();
            start(DEFAULT_CONNECTION, configuration, connections.get(DEFAULT_CONNECTION));
        } catch (Exception error) {
            connections.get(DEFAULT_CONNECTION).close();
            getLog().error("Default MQTT connection activation failed", error);
        }
    }

    @Override
    public synchronized void openConnection(String connectionId, MqttConnectionConfiguration configuration) {
        validateNamedId(connectionId);
        if (!active) throw new IllegalStateException("MQTT connector is not active");
        Objects.requireNonNull(configuration, "configuration").validate();
        if (connections.containsKey(connectionId))
            throw new IllegalStateException("MQTT connection already exists: " + connectionId);
        boolean collision = configurations.values().stream().anyMatch(existing ->
                existing.getBrokerUrl().equals(configuration.getBrokerUrl())
                        && existing.getClientId().equals(configuration.getClientId()));
        if (collision) throw new IllegalArgumentException("MQTT broker/client id already in use");
        MqttConnectionSession session = new MqttConnectionSession(connectionId);
        try {
            start(connectionId, configuration, session);
            connections.put(connectionId, session);
        } catch (RuntimeException error) {
            session.close();
            throw error;
        }
    }

    private void start(String id, MqttConnectionConfiguration configuration, MqttConnectionSession session) {
        try {
            session.start(createClient(configuration), configuration);
            configurations.put(id, configuration);
        } catch (MqttException error) {
            throw new IllegalStateException("Cannot create MQTT connection: " + id, error);
        }
    }

    /** Transport construction seam, also used by isolated connector tests. */
    protected MqttClient createClient(MqttConnectionConfiguration configuration) throws MqttException {
        return new MqttClient(configuration.getBrokerUrl(), configuration.getClientId(), new MemoryPersistence());
    }

    @Override
    public synchronized void closeConnection(String connectionId) {
        validateNamedId(connectionId);
        MqttConnectionSession session = connections.remove(connectionId);
        configurations.remove(connectionId);
        if (session != null) session.close();
    }

    private static void validateNamedId(String id) {
        if (id == null || id.isBlank() || DEFAULT_CONNECTION.equals(id))
            throw new IllegalArgumentException("A non-default MQTT connection id is required");
    }

    private synchronized MqttConnectionSession connection(String id) {
        MqttConnectionSession session = connections.get(id);
        if (session == null) throw new IllegalStateException("Unknown MQTT connection: " + id);
        return session;
    }

    @OnDeactivate
    public synchronized void deactivate() {
        active = false;
        connections.values().forEach(MqttConnectionSession::close);
        connections.clear();
        configurations.clear();
    }

    @Override
    public void registerMessageReceiver(String id, MqttMessageReceiver receiver, String topic) {
        connection(id).registerMessageReceiver(receiver, topic);
    }

    @Override
    public void unregisterMessageReceiver(String id, MqttMessageReceiver receiver, String topic) {
        connection(id).unregisterMessageReceiver(receiver, topic);
    }

    @Override
    public void publish(String id, MqttMessage message) {
        connection(id).publish(message);
    }

    @Override
    public void publish(String id, String topic, byte[] payload) {
        connection(id).publish(topic, payload);
    }

    @Override
    public synchronized boolean isConnected(String id) {
        MqttConnectionSession session = connections.get(id);
        return session != null && session.isConnected();
    }

    @Override
    public void registerMessageReceiver(MqttMessageReceiver receiver, String topic) {
        registerMessageReceiver(DEFAULT_CONNECTION, receiver, topic);
    }

    @Override
    public void unregisterMessageReceiver(MqttMessageReceiver receiver, String topic) {
        unregisterMessageReceiver(DEFAULT_CONNECTION, receiver, topic);
    }

    @Override
    public void publish(MqttMessage message) {
        publish(DEFAULT_CONNECTION, message);
    }

    @Override
    public void publish(String topic, byte[] payload) {
        publish(DEFAULT_CONNECTION, topic, payload);
    }

    @Override
    public boolean isConnected() {
        return isConnected(DEFAULT_CONNECTION);
    }
}
