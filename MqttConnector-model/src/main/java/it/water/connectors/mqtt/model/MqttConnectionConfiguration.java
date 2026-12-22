package it.water.connectors.mqtt.model;

import lombok.Builder;
import lombok.Getter;

/** Immutable connection settings. Deliberately has no credential-bearing toString. */
@Getter
@Builder
public final class MqttConnectionConfiguration {
    /*
     * Single source of the connector's technical defaults. They apply to every connection whose
     * caller does not set the value: named connections through this builder, the default connection
     * through the fallbacks in MqttConnectorSystemServiceImpl.activate(). The env fallbacks in
     * it.water.application.properties must mirror these values.
     */
    public static final boolean DEFAULT_CLEAN_SESSION = true;
    public static final int DEFAULT_QOS = 1;
    public static final long DEFAULT_RECONNECT_DELAY_MS = 5000;
    /** One thread keeps per-connection message ordering. */
    public static final int DEFAULT_DISPATCH_THREADS = 1;
    public static final int DEFAULT_CONNECTION_TIMEOUT_SECONDS = 10;

    private final String brokerUrl;
    private final String clientId;
    private final String username;
    private final String password;
    @Builder.Default private final boolean cleanSession = DEFAULT_CLEAN_SESSION;
    @Builder.Default private final int qos = DEFAULT_QOS;
    @Builder.Default private final long reconnectDelayMs = DEFAULT_RECONNECT_DELAY_MS;
    @Builder.Default private final int dispatchThreads = DEFAULT_DISPATCH_THREADS;
    @Builder.Default private final int connectionTimeoutSeconds = DEFAULT_CONNECTION_TIMEOUT_SECONDS;

    public static class MqttConnectionConfigurationBuilder {
        @Override
        public String toString() { return "MqttConnectionConfigurationBuilder[credentials redacted]"; }
    }

    public void validate() {
        if (brokerUrl == null || brokerUrl.isBlank() || clientId == null || clientId.isBlank())
            throw new IllegalArgumentException("MQTT broker URL and client id are required");
        if (username != null && !username.isBlank() && (password == null || password.isBlank()))
            throw new IllegalArgumentException("MQTT username requires a password");
        if (qos < 0 || qos > 2 || reconnectDelayMs <= 0 || dispatchThreads <= 0 || connectionTimeoutSeconds <= 0)
            throw new IllegalArgumentException("Invalid MQTT QoS, retry delay, dispatch threads or connection timeout");
    }
}
