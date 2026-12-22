# hivemind-mqtt-protocol documentation
<!-- agent-hint
covers: the reading order of the docs and one line for each page
source: docs/
generated: no
verify: diff <(ls docs/*.md | grep -v index.md | xargs -n1 basename | sort) <(grep -o '([a-z0-9-]*\.md)' docs/index.md | tr -d '()' | sort -u)
see: ../README.md
-->

Carry HiveMind traffic over an MQTT broker that you already run.

```mermaid
flowchart LR
    S[Satellite] -- publish / subscribe --> B[MQTT broker]
    C[hivemind-core] -- publish / subscribe --> B
```

## Quickstart

```bash
uv pip install --prerelease=allow hivemind-core hivemind-mqtt-protocol
```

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
... hivemind_mqtt_protocol:_on_connect - INFO - [MQTT] Connected to broker
```

## Pages

| Page | What you get there |
| :--- | :--- |
| [Configure](configure.md) | the `server.json` block, the broker, TLS and topic namespaces |
| [Connect a client](connect.md) | the steps a satellite takes, and a reference satellite |
| [Security](security.md) | broker access rules, and what the transport cannot do |
| [Reference](reference.md) | each configuration key and topic |
| [Architecture](architecture.md) | the connection lifecycle and the tests |
