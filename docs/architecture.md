# Architecture
<!-- agent-hint
covers: the life of one connection, the frame types and the tests
source: hivemind_mqtt_protocol/__init__.py
generated: no
verify: for f in _on_message _build_client_connection _disconnect_peer _coerce_payload _idle_sweep; do grep -q "def $f" hivemind_mqtt_protocol/__init__.py && grep -q $f docs/architecture.md || exit 1; done
see: index.md
-->

This page is for a developer of this transport.

`HiveMindMqttProtocol` is a `NetworkProtocol` plugin. `run()` makes one paho client, sets the last will, and blocks in `loop_forever()`. A failed DNS lookup, a refused connection or a TLS error leads to a retry, not to an end of the thread.

## One connection

1. `_on_message()` receives a frame on the inbound wildcard, `<prefix>/+/in` or `<prefix>/<namespace>/c2s/+`.
2. For an unknown key, `_build_client_connection()` calls `db.sync()`, reads the client, and calls `handle_new_client()`, which sends HELLO and HANDSHAKE on the outbound topic.
3. `_coerce_payload()` turns a payload that starts with `{` or `[` and is UTF-8 into text, before the Noise session exists. MQTT carries bytes only, and hivemind-core reads text and bytes in two different ways.
4. The connection decodes the frame, and `handle_message()` handles it.
5. `_disconnect_peer()` ends the connection on a status `offline`, on a disconnect from hivemind-core, or from `_idle_sweep()`.

## Tests

```bash
uv venv --python 3.11
uv pip install --prerelease=allow -e ".[e2e]"
uv run pytest tests/
```

`tests/test_mqtt_protocol.py` uses a mock paho client. `tests/e2e/` runs the real server and a real client protocol over an in-process broker (`tests/e2e/broker.py`), so no external broker is necessary.

## Unknown keys

A key that the database does not hold gets at most one database read in each second. The master drops the other frames of that key in that second.

## Stop

`HiveMindMqttProtocol.stop()` ends `run()` and the idle sweep. It publishes `offline` on the status topic of each connected satellite and on the status topic of the master. Then it leaves the broker.

To write another transport, see [the WebSocket transport](https://github.com/JarbasHiveMind/hivemind-websocket-protocol/blob/dev/docs/architecture.md#write-a-transport-plugin).

---
[← Reference](reference.md) · [Home](index.md)
