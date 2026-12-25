# Security
<!-- agent-hint
covers: what protects the link, the broker access rules, and the limits of the transport
source: hivemind_mqtt_protocol/__init__.py
generated: no
verify: python3 docs/check_examples.py
see: reference.md
-->

This page states what protects the link, which broker rules you must add, and where the transport stops.

## Layers

- **Noise session.** HiveMind protocol v3 encrypts the payloads after the handshake. The broker sees topics, sizes, times and the handshake messages.
- **Broker.** A broker login, a client certificate and access rules decide who can publish and subscribe. TLS hides the traffic from the network.

## Broker access rules

The access key is a topic level. The key is an identifier, like a user name. Any broker client that can publish to the topics of a satellite can disturb that satellite:

- An `offline` payload on its `status` topic disconnects it.
- A payload on its `in` topic that is not a valid message of its connection disconnects it.

So give each satellite its own broker login, and limit each login to its own topics. In `/etc/mosquitto/acl`:

```
# the server
user hivemind-server
topic hivemind/#

# the satellite with access key "my-key"
user my-key
topic read hivemind/my-key/out
topic write hivemind/my-key/in
topic readwrite hivemind/my-key/status
```

Make the broker login of the satellite. Do not use `-c` here, because it overwrites the password file:

```bash
sudo mosquitto_passwd /etc/mosquitto/passwd my-key
sudo systemctl restart mosquitto
```

With `topic_namespace` set, the server needs `topic readwrite hivemind/<namespace>/#`. Under that base, a satellite needs `write` on `c2s/<key>`, `read` on `s2c/<key>`, and `readwrite` on `status/<key>`.

To learn of a server restart, a satellite also needs `read` on the status topic of the server.

The server masks `broker_password` when it logs its configuration.

## What this transport cannot do

- **It does not survive an idle eviction.** After `idle_timeout` seconds without a message from the satellite (300 by default), the server drops the connection. It sends nothing on the `out` topic. It publishes a retained `offline` on the status topic of the satellite. A satellite that keeps its old session loses its next message. Set `idle_timeout` to `0`. This avoids [issue 29](https://github.com/JarbasHiveMind/hivemind-mqtt-protocol/issues/29).
- **It gives no reason for a weak password.** A satellite whose stored password is below the strength policy of the server gets no answer. See [issue 34](https://github.com/JarbasHiveMind/hivemind-mqtt-protocol/issues/34).
- **After the handshake, the server sends each message with QoS 0.** The `qos` key does not change this. The broker can drop such a message. The satellite then cannot decrypt the messages that follow, and it must connect again.
- One access key is one connection. Two satellites cannot share a key.
- The server publishes frames with no retain flag. The broker keeps no frame for a satellite that subscribes later.
- A server restart ends each session. The satellite must connect again.
- hivemind-bus-client has no MQTT transport, so its `hivemind-client` commands do not reach this transport.

---
[← Connect a client](connect.md) · [Home](index.md) · [Reference →](reference.md)
