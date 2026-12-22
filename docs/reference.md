# Reference
<!-- agent-hint
covers: each configuration key and topic
source: hivemind_mqtt_protocol/__init__.py
generated: no
verify: python3 -c "import re,sys;s=open('hivemind_mqtt_protocol/__init__.py').read();[sys.exit(k) for k in re.findall(r'^\| \x60([a-z_]+)\x60',open('docs/reference.md').read(),re.M) if chr(34)+k+chr(34) not in s]"
see: architecture.md
-->

This page lists the settings and the topics.

## Configuration keys

Keys go in the `hivemind-mqtt-plugin` block of `server.json`. Each key is optional.

| Key | Default | Effect |
| :--- | :--- | :--- |
| `broker_host` | `localhost` | Broker host. |
| `broker_port` | `1883` | Broker port. TLS brokers use `8883`. |
| `broker_username` | none | Broker login of the server. |
| `broker_password` | none | Broker password of the server. |
| `tls` | `false` | Use TLS. |
| `tls_ca_certs` | none | CA bundle for the broker certificate. |
| `tls_certfile` | none | Client certificate. |
| `tls_keyfile` | none | Client key. |
| `tls_insecure` | `false` | Do not check the broker certificate. |
| `health_file` | none | A file that exists only while the broker connection is up, for a readiness probe. |
| `reconnect_min_delay` | `1` | First delay before a reconnect, in seconds. |
| `reconnect_max_delay` | `30` | Longest delay before a reconnect, in seconds. |
| `topic_prefix` | `hivemind` | First topic levels. |
| `topic_namespace` | none | One topic level under the prefix. |
| `client_id` | derived | Broker client id, used as written. |
| `client_id_suffix` | `$HOSTNAME`, else the machine name | Hashed into the derived client id. |
| `qos` | `1` | QoS of text frames. |
| `idle_timeout` | `300` | Seconds of silence before the server drops a connection. `0` or less turns this off. |

The derived client id is `hivemind-<namespace or server name>-<hash of the suffix>`.

## Topics

| Purpose | Without `topic_namespace` | With `topic_namespace` |
| :--- | :--- | :--- |
| Satellite to server | `<prefix>/<key>/in` | `<prefix>/<namespace>/c2s/<key>` |
| Server to satellite | `<prefix>/<key>/out` | `<prefix>/<namespace>/s2c/<key>` |
| Presence, retained | `<prefix>/<key>/status` | `<prefix>/<namespace>/status/<key>` |

The server publishes its own presence on the status topic, with the name of its identity, or `master`, in place of the key. Its last will is `offline`. It ignores its own echo.

The quality of service is 1 for text frames and presence, and 0 for binary frames.

---
[← Security](security.md) · [Home](index.md) · [Architecture →](architecture.md)
