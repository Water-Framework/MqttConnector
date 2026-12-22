# MqttConnector Spring runtime bundle

Runtime artifact: `it.water.connectors.mqtt:MqttConnector-service-spring:3.0.0`.
Generated as a custom inner module with `yo water:new-empty-module`; no new client
or second Spring application is introduced.

## Ownership and packaging

The portable service owns MQTT lifecycle and subscriptions. This module only
packages MqttConnector API/model/service and Eclipse Paho 1.2.5. Water Core,
SLF4J and Spring remain provided by Distribution. The bundle uses the standard
Water `implementationInclude` configuration and Java publication. The workspace
plugin merges ClassIndex descriptors and deduplicates identical classes.
Connector properties have a single source in the portable service. It must not be
loaded together with separate MqttConnector API/model/service or Paho jars.

The minimal alternative was listing four artifacts in WATER_MODULES. The bundle
is preferred because the container downloader does not resolve POM transitives.

## Build and verify

From the MqttConnector root:

```sh
gradle :MqttConnector-service-spring:build
gradle :MqttConnector-service-spring:publishToMavenLocal
```

Use the corrected workspace plugin (with isolated ClassIndex merging and class
deduplication). Run service unit tests as part of the normal module build.

## Configuration

The bundle resolves WATER_MQTT_BROKER_URL, WATER_MQTT_USERNAME,
WATER_MQTT_PASSWORD and WATER_MQTT_CLIENT_ID through Water ApplicationProperties.
When broker URL is absent it resolves to empty and the connector stays disabled.
Existing portable service defaults still control clean session, QoS, dispatch
threads and initial connection retry. Credentials must come from runtime secrets.
Use a distinct client ID for every concurrently running application instance.

## Release

Publish this artifact to the configured Water Nexus before deploying a manifest
that lists it in WATER_MODULES. Do not copy local probe jars or credentials to a
shared environment. This bundle does not provide ODT business endpoints.
