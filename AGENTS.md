# AGENTS.md: hivemind-mqtt-protocol

An MQTT transport of hivemind-core: a `NetworkProtocol` plugin with the entry point name `hivemind-mqtt-plugin` in the group `hivemind.network.protocol`. The server and the satellites are clients of one MQTT broker.

## Map

| Path | Content |
| :--- | :--- |
| `hivemind_mqtt_protocol/__init__.py` | the whole plugin |
| `tests/test_mqtt_protocol.py` | unit tests with a mock paho client |
| `tests/e2e/` | a real server and satellite over an in-process broker |
| `docs/` | user and developer pages, start at `docs/index.md` |

## Setup and test

```bash
uv venv --python 3.11
uv pip install --prerelease=allow -e ".[e2e]"
uv run pytest tests/
```

## Rules that the code and tests enforce

- The topic layout is the wire. Do not rename a topic level or the entry point.
- `topic_namespace` is one literal topic level. A wildcard in it would widen the subscription.
- `broker_password` never goes to a log.
- The end-to-end tests need no broker and no network.
- This package is Apache-2.0.
