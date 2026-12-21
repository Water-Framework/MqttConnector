# MqttConnector Api Module

`MqttConnectorSystemApi` manages a property-configured default connection and
independent named connections. It owns transport only: tenant/device discovery,
credential storage, payload interpretation and browser streams belong to callers.

Existing methods without a connection id still use the default connection. A
missing default broker URL disables that connection, not named connections.

Configuration scope:

- The `it.water.connectors.mqtt.*` properties (`WATER_MQTT_*` env) configure only
  the default connection.
- A named connection takes every value from its `MqttConnectionConfiguration`.
  Values the caller does not set use the shared defaults declared once in
  `MqttConnectionConfiguration.DEFAULT_*`: clean session `true`, QoS `1`,
  initial-connect retry `5000` ms, `1` dispatch thread (keeps ordering),
  connection timeout `10` s. The default connection falls back to the same values.

```java
var configuration = MqttConnectionConfiguration.builder()
        .brokerUrl(brokerUrl)
        .clientId(uniqueRuntimeAndDeviceClientId)
        .username(deviceUsername)
        .password(devicePassword)
        .build();

mqtt.openConnection("device-49", configuration);
mqtt.registerMessageReceiver("device-49", device49Receiver, "/49/receive");
mqtt.openConnection("device-70", otherDeviceConfiguration);
mqtt.registerMessageReceiver("device-70", device70Receiver, "/70/receive");

mqtt.isConnected("device-49");
mqtt.closeConnection("device-49"); // device-70 remains connected
```

- Opening is asynchronous. A successful call means the client was created, not
  that broker authentication/subscriptions succeeded. Inspect state and callbacks.
- Each connection has its own Paho client, credentials, subscriptions, initial
  retry scheduler and dispatch pool. A failed connection does not stop another.
  Each costs threads/resources; callers must bound their device set and close
  removed/disabled connections. This is not a shared broker-side multiplexed identity.
- Duplicate connection ids and identical broker URL/client-id pairs are rejected
  within one connector. Client ids must also be unique across runtime replicas.
  Changing credentials/configuration requires close then open.
- `default` is reserved. Existing methods manage its subscriptions; only framework
  deactivation closes it. Deactivation closes all named connections too.
- Register a distinct receiver/wrapper per connection to retain the connection's
  origin in callbacks. Transition sequences are per connection lifetime, reset
  on close/reopen. No missed-message replay is promised by a reconnect.
- Credentials are held only in memory and are not included in configuration or
  builder `toString`. Do not expose this System API or credential settings as REST.
- No database migration or additional properties are needed. Deploy matching
  API/model/service artifacts, or the single Spring bundle; never mix split JARs
  and that bundle in the same runtime.
