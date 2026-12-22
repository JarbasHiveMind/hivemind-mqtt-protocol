# hivemind-mqtt-protocol
<!-- agent-hint
covers: what the package is, how to install it and how to enable it
source: hivemind_mqtt_protocol/__init__.py, pyproject.toml
generated: no
verify: grep -q '"hivemind-mqtt-plugin"' pyproject.toml && sed '1,/-->/d' README.md | grep -q 'hivemind-mqtt-plugin'
see: docs/index.md
-->

An MQTT transport for [hivemind-core](https://github.com/JarbasHiveMind/HiveMind-core). The server and each satellite connect to an MQTT broker as clients, so the server needs no inbound port. The entry point name is `hivemind-mqtt-plugin`.

No released client library speaks this transport. A satellite needs its own MQTT code. [Connect a client](docs/connect.md) shows the steps.

## Install

```bash
uv pip install --prerelease=allow hivemind-core hivemind-mqtt-protocol
```

hivemind-core 5 needs Python 3.11 or later.

## Quickstart

With an MQTT broker on `127.0.0.1:1883`, put this block in `~/.config/hivemind-core/server.json`:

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

```text
... hivemind_mqtt_protocol:run - INFO - [MQTT] listener started — broker=127.0.0.1:1883
... hivemind_mqtt_protocol:_on_connect - INFO - [MQTT] Connected to broker
```

Set `idle_timeout` to `0`. See [Security](docs/security.md#what-this-transport-cannot-do).

## Documentation

| Page | What you get there |
| :--- | :--- |
| [Configure](docs/configure.md) | the `server.json` block, the broker, TLS and topic namespaces |
| [Connect a client](docs/connect.md) | the steps a satellite takes, and a reference satellite |
| [Security](docs/security.md) | broker access rules, and what the transport cannot do |
| [Reference](docs/reference.md) | each configuration key and topic |
| [Architecture](docs/architecture.md) | the connection lifecycle and the tests |

## License

Apache-2.0. See [LICENSE](LICENSE).
