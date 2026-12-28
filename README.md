# corMqttBridge

The **MQTT bridge** for coraine: an `mqtt.so` that carries NGSI-LD over MQTT,
through libmosquitto. Until this repo, libmosquitto was linked into every broker;
now a broker started without `--bridges mqtt` never maps it.

## Notifications

A Subscription whose `notification.endpoint.uri` is `mqtt://` or `mqtts://`
(TS 104 243, *NGSI-LD MQTT Notification Binding*) is delivered by this plugin.
Everything about the delivery is in the Subscription, as NGSI-LD defines it:

| Where | What |
|---|---|
| `endpoint.uri` | `mqtt[s]://[<user>[:<pass>]@]<host>[:<port>]/<topic>[/<subtopic>]*` - default ports 1883 / 8883; an IPv6 address in brackets |
| `endpoint.notifierInfo` | `MQTT-QoS` (`0`, `1`, `2` - default `0`), `MQTT-Version` (`mqtt3.1.1`, `mqtt5.0` - default `mqtt5.0`) and `MQTT-Retain` (an extension: `true` publishes with the retain flag - default `false`) |
| `endpoint.receiverInfo` | copied into the message's `metadata` by the broker |

The message - the `{ "metadata": ..., "body": ... }` envelope - is built by the
broker; this plugin sends it as it is given. With `--insecureNotif`, an `mqtts://`
endpoint's self-signed certificate is accepted.

A notification is delivered when the server says so: with QoS 1 and 2 by its
acknowledgement - an MQTT 5 server that acknowledges with a refusal (a topic the
user may not write) has not taken it, and the notification has failed. MQTT 3.1.1
cannot say that.

Without `--bridges mqtt`, the broker refuses such a Subscription when it is
created or updated, rather than accepting it and failing every notification.

## Channels - a topic <-> an entity attribute

As for every bridge: a message on a Channel's topic becomes the attribute's
value, and a write to the attribute is published on the topic. The Bridge is one
connection, to `mqtt.server` in the `--bridgeConfig` file - a Subscription's MQTT
URI without the topic, plus the connection's `MQTT-Version`:

```json
{ "mqtt": { "server": { "uri": "mqtt://mosquitto:1883", "MQTT-Version": "mqtt5.0", "clientId": "coraine-plant" },
            "ngsild": { "topics": {
              "plant/tank1/level": { "entityId": "urn:ngsi-ld:Tank:T1", "entityType": "Tank", "attribute": "level",
                                     "channelInfo": [ { "key": "MQTT-QoS", "value": "1" } ] } } } } }
```

- A Channel's topic is exact - no `+` / `#`: a message finds its Channel by it.
- `channelInfo` uses `notifierInfo`'s vocabulary: `MQTT-QoS`.
- A JSON payload is the value as it is; anything else becomes a JSON string.
- The bridge's own publications do not come back as samples (MQTT 5 *no local*;
  on 3.1.1 the payloads published are remembered, and each is dropped once when it
  comes back).
- The connection has a thread of its own: a server that is not there - at the
  broker's start, or later - is tried again after 1 s, then 2, 4, ... 30 at most,
  and every inbound topic is subscribed again on each connect.

## More Bridges - over the broker's API

The file's Bridge (alias `mqtt`) is one server. Another server, or another client
of the same one, is a Bridge made over the broker's API (`POST
/ngsi-ld/ex/v1/bridges`, bridge ABI 17): its own connection and Channels, its
`bridgeOptions` the file's `mqtt.server` member as it is:

```json
{ "id": "urn:ngsi-ld:ContextBridge:site2", "plugin": "mqtt",
  "bridgeOptions": { "server": { "uri": "mqtt://site2:1883", "MQTT-Version": "mqtt5.0", "clientId": "coraine-site2" } } }
```

- `server` is mandatory - a Bridge made over the API is for Channels; one
  without, or a `uri` with a topic, is refused with the reason.
- A `clientId` another Bridge of the plugin has on the same server is refused:
  the server would drop one connection for the other, over and over.
- A `PATCH` connects anew with the new options - the new connection made first,
  so options that cannot be used leave the Bridge as it was - and the broker
  hands the Channels over again. A `DELETE` closes the connection.

The user documentation is coraine's
[doc/mqtt-bridge.md](https://github.com/SEAMWARE/coraine/blob/main/doc/mqtt-bridge.md).

## The contract

`corBridge` holds it: `BridgeDriver.h` is what this fills in - for notifications
`notifySchemes` and `notify()` (ABI 10), and for Channels `channelAddInfo`,
`channelDel` and `publish()`, with `sampleIn()` on the broker's side; for more
Bridges `bridgeAdd`, `bridgeUpdate`, `bridgeDel`, `instChannelAdd`,
`instChannelDel` and `instPublish` (ABI 17), each instance's samples sent with
its alias.

## Building

Needs libmosquitto (Debian/Ubuntu: `libmosquitto-dev`).

    make                  # mqtt.so, debug (traces compiled in)
    make BUILD=release
    make install          # to /opt/seamware/plugins/bridge (PLUGIN_DIR)
    make contract         # does it still satisfy BridgeDriver.h?

The sibling cor repos are expected beside this one (`COR_LIBS ?= ..`); the
corLibs umbrella clones and builds it with the rest.

## Testing

    make unit            # the unit tests: no broker, no MQTT server - test/unitTests/
    make unit-san        # ... under the address and undefined-behaviour sanitizers
    make unit-valgrind   # ... under valgrind
    make test            # the functional tests: a broker with this plugin, and a mosquitto
    make coverage        # both, and the lines that they ran

The unit tests register and drive the plugin as the broker does, with corBridge's
`bridgeTestBroker` on the broker's side and `fakeMosquitto.c` in libmosquitto's
place: every call is written down, and the test says what the server says, and when.
Together with the functional tests they reach every line; keep it so.

The functional tests (`test/funcTests/cases/*.test`, run by corTest) start `coraine`
from `PATH` on port 19151 with ramDB - no database server - and a `mosquitto` of
their own on 19152 (TLS on 19252); `tools/mqttPeer.c`, compiled by the tests, plays
the devices and the subscribers. `MQTT_BROKER`, `MQTT_PORT`, `MQTT_SERVER_PORT` and
`MQTT_TEST_DIR` override; the logs are in `/tmp/mqtt-bridge-test`. coraine's own suite
has tests of this bridge too (`bridge_mqtt*`, `subscription_*mqtt*`).
