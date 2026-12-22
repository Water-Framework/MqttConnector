package it.water.connectors.mqtt.service;

import it.water.connectors.mqtt.api.MqttMessageReceiver;
import it.water.connectors.mqtt.model.MqttMessage;
import it.water.connectors.mqtt.model.MqttConnectionConfiguration;
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken;
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended;
import org.eclipse.paho.client.mqttv3.MqttClient;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.Objects;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * MQTT connector based on Eclipse Paho.
 * <p>
 * The first connection is retried in background until it succeeds, subscriptions are re-established on
 * every (re)connection and received messages are dispatched to the registered receivers on a worker pool.
 */
final class MqttConnectionSession {

    private static final Logger LOG = LoggerFactory.getLogger(MqttConnectionSession.class);
    private final String connectionId;
    private final Map<String, CopyOnWriteArrayList<MqttMessageReceiver>> messageReceivers = new ConcurrentHashMap<>();

    private volatile MqttClient mqttClient;
    private MqttConnectOptions connectOptions;
    private ScheduledExecutorService connectExecutor;
    private ExecutorService dispatchExecutor;
    // Values of the started connection, assigned in start() from its configuration.
    private int defaultQos;
    private long reconnectDelayMs;
    private volatile boolean active;
    private final AtomicLong connectionSequence = new AtomicLong();

    MqttConnectionSession(String connectionId) {
        this.connectionId = connectionId;
    }

    void start(MqttClient client, MqttConnectionConfiguration configuration) {
        this.mqttClient = client;
        this.defaultQos = configuration.getQos();
        this.reconnectDelayMs = configuration.getReconnectDelayMs();
        this.connectOptions = new MqttConnectOptions();
        connectOptions.setCleanSession(configuration.isCleanSession());
        connectOptions.setAutomaticReconnect(true);
        connectOptions.setConnectionTimeout(configuration.getConnectionTimeoutSeconds());
        if (configuration.getUsername() != null && !configuration.getUsername().isBlank()) {
            connectOptions.setUserName(configuration.getUsername());
            connectOptions.setPassword(configuration.getPassword().toCharArray());
        }
        client.setCallback(new ReconnectingCallback());
        dispatchExecutor = Executors.newFixedThreadPool(configuration.getDispatchThreads());
        connectExecutor = Executors.newSingleThreadScheduledExecutor();
        active = true;
        LOG.info("MQTT connection {} starting, clientId {}", connectionId, configuration.getClientId());
        connectExecutor.execute(this::connectWithRetry);
    }

    void close() {
        active = false;
        if (connectExecutor != null) connectExecutor.shutdownNow();
        try {
            if (mqttClient != null) {
                try {
                    if (mqttClient.isConnected()) mqttClient.disconnectForcibly(1000, 1000);
                } finally {
                    mqttClient.close(true);
                }
            }
        } catch (MqttException error) {
            LOG.warn("MQTT connection {} close failed", connectionId, error);
        } finally {
            if (dispatchExecutor != null) dispatchExecutor.shutdownNow();
            messageReceivers.clear();
        }
    }

    /**
     * Paho's automatic reconnect does not apply to the very first connect, so it is retried here.
     */
    private void connectWithRetry() {
        if (!active || mqttClient.isConnected())
            return;
        try {
            // subscriptions are done in connectComplete
            mqttClient.connect(connectOptions);
        } catch (MqttException e) {
            LOG.warn("MQTT connection {} connect failed, retrying in {} ms", connectionId, reconnectDelayMs);
            if (active) {
                try {
                    connectExecutor.schedule(this::connectWithRetry, reconnectDelayMs, TimeUnit.MILLISECONDS);
                } catch (RejectedExecutionException stopped) {
                    if (active) LOG.warn("MQTT connection {} retry rejected", connectionId, stopped);
                }
            }
        }
    }

    private void subscribeAll() {
        messageReceivers.keySet().forEach(this::subscribe);
    }

    private void notifyConnectionState(boolean connected) {
        long sequence = connectionSequence.incrementAndGet();
        if (!active || dispatchExecutor == null) return;
        var receivers = messageReceivers.values().stream().flatMap(List::stream).distinct().toList();
        execute(() -> receivers.forEach(receiver -> {
                try {
                    receiver.onConnectionStateChanged(connected, sequence);
                } catch (Exception error) {
                    LOG.warn("MQTT connection listener {} failed: {}",
                            receiver.getClass().getName(), error.getMessage(), error);
                }
        }));
    }

    private void subscribe(String topic) {
        try {
            if (mqttClient != null && mqttClient.isConnected()) {
                mqttClient.subscribe(topic, defaultQos);
                LOG.info("MQTT subscribed to topic: {}", topic);
            }
        } catch (MqttException e) {
            LOG.error("MQTT subscribe to {} failed: {}", topic, e.getMessage(), e);
        }
    }

    private void dispatch(String receivedTopic, org.eclipse.paho.client.mqttv3.MqttMessage message) {
        if (!active || dispatchExecutor == null) return;
        MqttMessage msg = MqttMessage.from(receivedTopic, message.getPayload(), message.getQos(), message.isRetained());
        messageReceivers.forEach((filter, receivers) -> {
            if (MqttTopic.isMatched(filter, receivedTopic))
                receivers.forEach(receiver -> execute(() -> {
                    try {
                        receiver.receive(msg);
                    } catch (Exception e) {
                        LOG.error("MQTT receiver {} failed on topic {}: {}", receiver.getClass().getName(), receivedTopic, e.getMessage(), e);
                    }
                }));
        });
    }


    private void execute(Runnable task) {
        try {
            dispatchExecutor.execute(() -> { if (active) task.run(); });
        } catch (RejectedExecutionException stopped) {
            if (active) LOG.warn("MQTT connection {} dispatch rejected", connectionId, stopped);
        }
    }

    public synchronized void registerMessageReceiver(MqttMessageReceiver receiver, String topic) {
        Objects.requireNonNull(receiver, "receiver");
        MqttTopic.validate(topic, true);

        //Thread safe
        CopyOnWriteArrayList<MqttMessageReceiver> receivers =
                messageReceivers.computeIfAbsent(topic, key -> new CopyOnWriteArrayList<>());
        boolean firstOnTopic = receivers.isEmpty();
        // addIfAbsent: registering the same receiver twice on a topic must not duplicate it (atomic check+add)
        receivers.addIfAbsent(receiver);
        if (firstOnTopic)
            subscribe(topic);
    }

    public synchronized void unregisterMessageReceiver(MqttMessageReceiver receiver, String topic) {
        List<MqttMessageReceiver> receivers = messageReceivers.get(topic);
        if (receivers == null)
            return;
        receivers.remove(receiver);
        if (receivers.isEmpty() && messageReceivers.remove(topic, receivers)) {
            try {
                if (mqttClient != null && mqttClient.isConnected())
                    mqttClient.unsubscribe(topic);
            } catch (MqttException e) {
                LOG.warn("MQTT unsubscribe from {} failed: {}", topic, e.getMessage());
            }
        }
    }

    public void publish(MqttMessage message) {
        if (!isConnected())
            throw new IllegalStateException("MQTT connector is not connected to the broker");
        try {
            mqttClient.publish(message.getTopic(), message.getPayload(), message.getQos(), message.isRetained());
        } catch (MqttException e) {
            throw new IllegalStateException("MQTT publish on " + message.getTopic() + " failed: " + e.getMessage(), e);
        }
    }

    public void publish(String topic, byte[] payload) {
        publish(MqttMessage.from(topic, payload, defaultQos, false));
    }

    public boolean isConnected() {
        return active && mqttClient != null && mqttClient.isConnected();
    }

    private class ReconnectingCallback implements MqttCallbackExtended {

        @Override
        public void connectComplete(boolean reconnect, String serverURI) {
            if (!active) return;
            LOG.info("MQTT connection {} connected (reconnect={})", connectionId, reconnect);
            // with cleanSession=true the broker forgets subscriptions, so they must be redone on every connect
            subscribeAll();
            notifyConnectionState(true);
        }

        @Override
        public void connectionLost(Throwable cause) {
            LOG.warn("MQTT connection {} lost", connectionId);
            notifyConnectionState(false);
        }

        // Paho populate topic and message when someone publish on topic that the client is subscribed
        @Override
        public void messageArrived(String topic, org.eclipse.paho.client.mqttv3.MqttMessage message) {
            dispatch(topic, message);
        }

        @Override
        public void deliveryComplete(IMqttDeliveryToken token) {
            // nothing to do: publish is synchronous
        }
    }
}
