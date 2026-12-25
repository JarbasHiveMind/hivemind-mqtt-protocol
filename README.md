# hivemind-mqtt-protocol
<!-- agent-hint
covers: what the package is, how to install it, how to enable it, and the main configuration keys
source: hivemind_mqtt_protocol/__init__.py, pyproject.toml
generated: no
verify: python3 docs/check_examples.py
see: docs/index.md
-->

An MQTT transport for [hivemind-core](https://github.com/JarbasHiveMind/HiveMind-core). The server and each satellite connect to an MQTT broker as clients, so the server needs no inbound port. The entry point name is `hivemind-mqtt-plugin`.

## Install

```bash
uv pip install --prerelease=allow hivemind-core hivemind-mqtt-protocol
```

The command needs `--prerelease=allow`: this package has only prereleases, and so has hivemind-core 5, which it requires. Install both in the same environment, then restart the server.

## Quickstart

Run an MQTT broker on `127.0.0.1:1883` that accepts a client without a login. Put this block in `~/.config/hivemind-core/server.json`:

```json
{
  "network_protocol": {
    "hivemind-mqtt-plugin": {"broker_host": "127.0.0.1", "broker_port": 1883, "idle_timeout": 0}
  }
}
```

```bash
hivemind-core listen
```

The server log holds these two messages:

```text
[MQTT] listener started — broker=127.0.0.1:1883
[MQTT] Connected to broker
```

The server starts only the transports that `network_protocol` names. Set `idle_timeout` to `0`. See [Security](docs/security.md#what-this-transport-cannot-do).

## Satellite side

A satellite is an MQTT client that you write: hivemind-bus-client, the Python client library, has no MQTT transport. The satellite publishes on `hivemind/<access key>/in` and subscribes to `hivemind/<access key>/out`. [Connect a client](docs/connect.md) gives the steps and a reference satellite.

## Configuration keys

| Key | Default | Effect |
| :--- | :--- | :--- |
| `broker_host` | `localhost` | Broker host. |
| `broker_port` | `1883` | Broker port. |
| `broker_username` | none | Broker login of the server. |
| `broker_password` | none | Broker password of the server. |
| `tls` | `false` | Use TLS. |
| `tls_ca_certs` | none | CA bundle for the broker certificate. |
| `topic_prefix` | `hivemind` | First topic levels. |
| `topic_namespace` | none | One topic level under the prefix. |
| `idle_timeout` | `300` | Seconds without a satellite message before the server drops it. `0` turns this off. |

[Reference](docs/reference.md#configuration-keys) lists each key.

## Documentation

| Page | What you get there |
| :--- | :--- |
| [Configure](docs/configuration.md) | the `server.json` block, the broker, TLS and topic namespaces |
| [Connect a client](docs/connect.md) | the steps a satellite takes, and a reference satellite |
| [Security](docs/security.md) | broker access rules, and what the transport cannot do |
| [Reference](docs/reference.md) | each configuration key and topic |
| [Architecture](docs/architecture.md) | the connection lifecycle and the tests |
| [Transports, HiveMind community docs](https://jarbashivemind.github.io/HiveMind-community-docs/server/transports/) | the other transports of hivemind-core, and how to enable one |

## License

Apache-2.0. See [LICENSE](LICENSE).
