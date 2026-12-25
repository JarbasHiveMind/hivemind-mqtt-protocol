# Reference
<!-- agent-hint
covers: each configuration key and topic
source: hivemind_mqtt_protocol/__init__.py
generated: no
verify: python3 docs/check_examples.py
see: architecture.md
-->

This page lists the settings and the topics.

## Configuration keys

Keys go in the `hivemind-mqtt-plugin` block of `server.json`. Each key is optional.

| Key | Default | Effect |
| :--- | :--- | :--- |
| `broker_host` | `localhost` | Broker host. |
| `broker_port` | `1883` | Broker port. A TLS listener often uses `8883`. |
| `broker_username` | none | Broker login of the server. |
| `broker_password` | none | Broker password of the server. Used only with `broker_username`. |
| `tls` | `false` | Use TLS. |
| `tls_ca_certs` | none | CA bundle for the broker certificate. |
| `tls_certfile` | none | Client certificate. |
| `tls_keyfile` | none | Client key. |
| `tls_insecure` | `false` | Do not check the host name in the broker certificate. The certificate must still come from a trusted CA. |
| `health_file` | none | A file that the server writes on a broker connection and removes on a disconnect. |
| `reconnect_min_delay` | `1` | First delay before a reconnect, in seconds. The lowest value is 1. |
| `reconnect_max_delay` | `30` | Longest delay before a reconnect, in seconds. |
| `topic_prefix` | `hivemind` | First topic levels. |
| `topic_namespace` | none | One topic level under the prefix. |
| `client_id` | derived | Broker client id, used as written. |
| `client_id_suffix` | `$HOSTNAME`, else the machine name | Hashed into the derived client id. |
| `qos` | `1` | QoS of the inbound subscription, and of the messages before the Noise session. |
| `idle_timeout` | `300` | Seconds without a message from a satellite before the server drops it. `0` or less turns this off. |

The derived client id is `hivemind-<namespace or server name>-<hash of the suffix>`. The server name is the name of the node identity, or `unnamed-node` when the identity has no name.

## Topics

| Purpose | Without `topic_namespace` | With `topic_namespace` |
| :--- | :--- | :--- |
| Satellite to server | `<prefix>/<key>/in` | `<prefix>/<namespace>/c2s/<key>` |
| Server to satellite | `<prefix>/<key>/out` | `<prefix>/<namespace>/s2c/<key>` |
| Presence, retained | `<prefix>/<key>/status` | `<prefix>/<namespace>/status/<key>` |

The server publishes its own presence on a status topic, with the server name in place of the key. It publishes `online` when it connects. Its last will is `offline`, and it also publishes `offline` when it stops. It ignores its own echo.

## Quality of service

| Messages from the server | QoS |
| :--- | :--- |
| `online` and `offline` | 1 |
| HELLO and HANDSHAKE, before the Noise session | the `qos` key |
| Each message after the handshake, text and audio | 0 |

The satellite selects the QoS of the messages that it publishes.

---
[← Security](security.md) · [Home](index.md) · [Architecture →](architecture.md)
