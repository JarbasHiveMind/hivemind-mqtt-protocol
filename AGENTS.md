# AGENTS.md: hivemind-mqtt-protocol

An MQTT transport of hivemind-core: a `NetworkProtocol` plugin with the entry point name `hivemind-mqtt-plugin` in the group `hivemind.network.protocol`. The server and the satellites are clients of one MQTT broker.

## Map

| Path | Content |
| :--- | :--- |
| `hivemind_mqtt_protocol/__init__.py` | the whole plugin |
| `hivemind_mqtt_protocol/version.py` | the version, written by the release workflows |
| `tests/test_mqtt_protocol.py` | unit tests with a mock paho client |
| `tests/e2e/` | the listener and a satellite over an in-process broker |
| `docs/` | user and developer pages, start at `docs/index.md` |
| `docs/check_examples.py` | compares the README and the pages with the source |

## Setup and test

```bash
uv venv --python 3.11
uv pip install --python .venv/bin/python --prerelease=allow -e ".[e2e]"
.venv/bin/python -m pytest tests/
uvx ruff check .
python3 docs/check_examples.py
```

- `.github/workflows/build-tests.yml` builds the package, installs it with the `e2e` extra and runs `pytest tests/`.
- `.github/workflows/coverage.yml` runs the same tests with coverage of `hivemind_mqtt_protocol`.
- `.github/workflows/lint.yml` runs ruff.
- `.github/workflows/license_check.yml` checks the licenses of the dependencies.

## Rules that the code and tests enforce

- The topic layout is the wire. Do not rename a topic level or the entry point.
- `topic_namespace` is one literal topic level. A wildcard in it would widen the subscription.
- `broker_password` never goes to a log or to the `repr` of the plugin.
- A key that the database does not hold makes no connection.
- An error in one message must not stop the listener.
- After `stop()`, no satellite connects.
- The end-to-end tests need no broker and no network.
- This package is Apache-2.0.
