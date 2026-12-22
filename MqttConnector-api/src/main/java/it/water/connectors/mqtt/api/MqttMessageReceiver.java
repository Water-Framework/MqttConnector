/*
 * Copyright 2024 Aristide Cittadino
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package it.water.connectors.mqtt.api;

import it.water.connectors.mqtt.model.MqttMessage;
import it.water.core.api.service.Service;

/**
 * Callback invoked for every MQTT message received on a topic the receiver has been registered for.
 */
public interface MqttMessageReceiver extends Service {

    /**
     * Invoked on a connector worker thread (never on the MQTT client thread).
     *
     * @param message received message
     */
    void receive(MqttMessage message);

    /**
     * Connection notification dispatched on a connector worker, never the MQTT callback thread.
     * Receivers registered on multiple topics are notified once per transition.
     * With parallel dispatch, consumers must ignore notifications older than their last sequence.
     * This is a transport signal, not a guarantee that missed messages were replayed.
     * For multiple connections, register a separate receiver (or a wrapper) per connection:
     * callbacks and sequence numbers are scoped to that connection, not to the whole connector.
     *
     * @param connected whether MQTT is connected; subscriptions are attempted before a true notification
     * @param sequence increasing transition number for this connection instance, reset after close/reopen
     */
    default void onConnectionStateChanged(boolean connected, long sequence) {
        // Optional: existing message-only receivers remain compatible.
    }
}
