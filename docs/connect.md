# Connect a client
<!-- agent-hint
covers: the steps a satellite takes over MQTT, and a reference satellite
source: tests/e2e/mqtt_satellite.py, hivemind_mqtt_protocol/__init__.py
generated: no
verify: python3 docs/check_examples.py
see: security.md
-->

hivemind-bus-client has no MQTT transport, so a satellite carries its own MQTT code. This page gives the steps and runs the reference satellite of the repository.

## Steps of a satellite

The server needs a client record with a password for the satellite. The topics below are for a server without `topic_namespace`. [Reference](reference.md#topics) gives both layouts.

1. Set a retained last will `offline` on `hivemind/<access key>/status`.
2. Connect to the broker, and publish a retained `online` on that topic.
3. Subscribe to `hivemind/<access key>/out`.
4. Publish a HiveMind HELLO to `hivemind/<access key>/in`, without the retain flag. MQTT has no connection event, so this first message makes the server create the connection.
5. The server answers on the `out` topic with HELLO and HANDSHAKE. Run the protocol v3 Noise handshake with the password. Do not start it before the server does.
6. After the handshake, each payload in both directions is a Noise transport message. A large message comes as several of them, and the receiver joins them.

Obey these rules too:

- When no answer arrives, publish the HELLO again. A message that arrives before the server subscribes is lost.
- Keep the Noise static key of the satellite across restarts. The server pins that key at the first handshake and refuses another one. `hivemind-core reset-noise-pin <node id>` removes the pin.
- The server publishes `offline` on the status topic of the satellite when it drops the connection. A satellite that subscribes to that topic learns of the drop, and can start again at step 2.
- The server publishes its own `online` and `offline` on `hivemind/<server name>/status`. A satellite that reads that topic learns of a restart.

## Run the reference satellite

Add the client on the server. `add-client` prints the node id of the client.

```bash
hivemind-core add-client --name my-satellite --access-key my-key \
    --password 'correct-horse-battery-staple-42' --allow recognizer_loop:utterance
```

Get the repository on the broker host, because the reference satellite is part of its tests:

```bash
git clone https://github.com/JarbasHiveMind/hivemind-mqtt-protocol
cd hivemind-mqtt-protocol
uv venv --python 3.11
uv pip install --python .venv/bin/python --prerelease=allow -e ".[e2e]"
```

Save this as `satellite.py` in the repository root:

```python
import time

import paho.mqtt.client as paho
from ovos_bus_client.message import Message
from tests.e2e.mqtt_satellite import MqttSatellite


class Broker:  # gives the test satellite a real paho client
    def make_client(self):
        client = paho.Client(paho.CallbackAPIVersion.VERSION2, client_id="docs-satellite")
        connect = client.connect

        def connect_and_loop(*args, **kwargs):
            connect("127.0.0.1", 1883)
            client.loop_start()

        client.connect = connect_and_loop
        return client


class Server:  # add the client with hivemind-core add-client instead
    def register_satellite(self, **kwargs):
        pass


satellite = MqttSatellite(Broker(), Server(), name="docs-mqtt")
satellite.api_key = "my-key"
satellite.node.identity.access_key = "my-key"
satellite.node.identity.password = "correct-horse-battery-staple-42"
satellite.node.internal_bus.on("speak", lambda m: print("satellite got:", m.data["utterance"]))
satellite.connect()
print("handshake:", satellite.node.shim.handshake_event.wait(40))
satellite.emit_bus(Message("recognizer_loop:utterance", {"utterances": ["first"]},
                           {"session": {"session_id": satellite.node.shim.session_id}}))
time.sleep(5)
satellite.disconnect()
```

```bash
.venv/bin/python satellite.py
```

The script uses a broker on `127.0.0.1:1883` without a login. For a broker with a login, call `client.username_pw_set()` in `make_client`.

The script prints `handshake: True` when the handshake completes in 40 seconds. It then prints `satellite got:` and the text of each `speak` message that the server sends back. The answer comes from the agent of the server. By default, that agent is OpenVoiceOS on the message bus at `127.0.0.1:8181`.

The script makes a different Noise key at each run, and the server pins the key of the first run. Before a second run, remove the pin with `hivemind-core reset-noise-pin <node id>`.

---
[← Configure](configuration.md) · [Home](index.md) · [Security →](security.md)
