# Security
<!-- agent-hint
covers: what protects the link, the broker access rules, and the limits of the transport
source: hivemind_mqtt_protocol/__init__.py
generated: no
verify: grep -q '_DEFAULT_IDLE_TIMEOUT = 300' hivemind_mqtt_protocol/__init__.py && grep -q '300 seconds' docs/security.md && grep -q 'def status_wildcard' hivemind_mqtt_protocol/__init__.py
see: reference.md
-->

This page states what protects the link, which broker rules you must add, and where the transport stops.

## Layers

- **Noise session.** HiveMind protocol v3 encrypts the payloads after the handshake. The broker sees topics, sizes, times and the handshake messages.
- **Broker.** A broker login, a client certificate and access rules decide who may publish and subscribe. TLS hides the traffic from the network.

## Broker access rules

The access key is a topic level. The key is an identifier, like a user name. But any broker client that can publish to the topics of a satellite can disturb that satellite:

- An `offline` payload on its `status` topic disconnects it.
- A frame on its `in` topic that the server cannot decode also disconnects it.

So give each satellite its own broker login, and limit each login to its own topics. In `/etc/mosquitto/acl`:

```
# the server
user hivemind-server
topic hivemind/#

# the satellite with access key "my-key"
user my-key
topic read hivemind/my-key/out
topic write hivemind/my-key/in
topic write hivemind/my-key/status
```

With `topic_namespace` set, the server needs `topic readwrite hivemind/<namespace>/#`. A satellite needs `write` on `c2s/<key>` and `status/<key>`, and `read` on `s2c/<key>`, under that base.

The server masks `broker_password` when it logs its configuration.

## What this transport cannot do

- **It does not survive an idle eviction.** After `idle_timeout` seconds of silence (300 seconds by default), the server drops the connection and sends nothing to the satellite. The next message of the satellite is lost, and the satellite stays without a session until it connects again. Set `idle_timeout` to `0`. This avoids [issue 29](https://github.com/JarbasHiveMind/hivemind-mqtt-protocol/issues/29).
- One access key is one connection. Two satellites cannot share a key.
- It does not queue messages for a satellite that is offline. The server publishes with no retention.
- It sends binary frames, such as audio, with QoS 0. The broker can drop them.
- A server restart ends each session. The satellite must connect again.
- It does not work with hivemind-bus-client, so `hivemind-client` commands do not apply.

---
[← Connect a client](connect.md) · [Home](index.md) · [Reference →](reference.md)
