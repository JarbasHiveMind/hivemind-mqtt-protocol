# Architecture
<!-- agent-hint
covers: the life of one connection, the frame types, the stop and the tests
source: hivemind_mqtt_protocol/__init__.py
generated: no
verify: python3 docs/check_examples.py
see: index.md
-->

This page is for a developer of this transport.

`HiveMindMqttProtocol` is a `NetworkProtocol` plugin. `run()` makes one paho client, sets the last will, and blocks in `loop_forever()`. The first connection runs in that loop, so a failed connection leads to a retry, not to the end of the thread.

## One connection

```mermaid
sequenceDiagram
    participant Sat as Satellite
    participant Srv as Server
    Sat->>Srv: HELLO on the in topic
    Srv->>Sat: HELLO and HANDSHAKE on the out topic
    Sat->>Srv: Noise handshake
    Srv->>Sat: Noise handshake
    Sat->>Srv: encrypted messages
    Srv->>Sat: encrypted messages
```

1. `_on_message()` receives a frame on the inbound wildcard, `<prefix>/+/in` or `<prefix>/<namespace>/c2s/+`. `_handle_mqtt_message()` routes it.
2. For a key with no connection, `_build_client_connection()` calls `db.sync()`, reads the client record, and calls `handle_new_client()`. That call sends HELLO and HANDSHAKE on the outbound topic.
3. `_coerce_payload()` turns a payload that starts with `{` or `[` and is UTF-8 into text, before the Noise session exists. MQTT carries bytes only, and hivemind-core reads text and bytes in two different ways.
4. The connection decodes the frame, and `handle_message()` handles it. A part of a large Noise message gives no message until the last part arrives.
5. `_disconnect_peer()` ends the connection on a status `offline`, on a disconnect from hivemind-core, or from `_idle_sweep()`.

An error while the listener handles one message is logged, and the message is dropped. The listener continues.

## Unknown keys

A key that the database does not hold gets at most one database read in each second. For that read, the server logs the key and reports a refused connection. It drops the other frames of that key in that second. It remembers at most 1024 such keys.

## Stop

`stop()` ends `run()` and the idle sweep. It publishes a retained `offline` for each connected satellite and for the server. It waits at most 2 seconds for the broker to take the last message, and then it disconnects. A second call does nothing.

hivemind-core 5.4.19a1 and later versions call `stop()` when the server shuts down.

## Tests

```bash
uv venv --python 3.11
uv pip install --python .venv/bin/python --prerelease=allow -e ".[e2e]"
.venv/bin/python -m pytest tests/
```

`tests/test_mqtt_protocol.py` uses a mock paho client. `tests/e2e/` runs the listener protocol of hivemind-core and a real client protocol over an in-process broker (`tests/e2e/broker.py`). No external broker is necessary.

To write another transport, see [the WebSocket transport](https://github.com/JarbasHiveMind/hivemind-websocket-protocol/blob/dev/docs/architecture.md#authoring-a-transport-plugin).

---
[← Reference](reference.md) · [Home](index.md)
