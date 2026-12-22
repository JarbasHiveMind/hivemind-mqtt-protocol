# Connect a client
<!-- agent-hint
covers: the steps a satellite takes over MQTT, and a reference satellite
source: tests/e2e/mqtt_satellite.py, hivemind_mqtt_protocol/__init__.py
generated: no
verify: grep -q 'class MqttSatellite' tests/e2e/mqtt_satellite.py && python3 -c "import re,sys;t=open('docs/connect.md').read();[compile(b,'page','exec') for b in re.findall(r'\x60{3}python\n(.*?)\x60{3}',t,re.S)]"
see: security.md
-->

No released client library speaks MQTT, so a satellite carries its own MQTT code. This page gives the steps and runs the reference satellite of the repository.

## Steps of a satellite

The topics below are for a server without `topic_namespace`. [Reference](reference.md#topics) gives both layouts.

1. Set a retained last will `offline` on `hivemind/<access key>/status`.
2. Connect to the broker, and publish a retained `online` on that topic.
3. Subscribe to `hivemind/<access key>/out`.
4. Publish a HiveMind HELLO to `hivemind/<access key>/in`. MQTT has no connection event, so this first message makes the server create the connection.
5. The server answers on the `out` topic with HELLO and HANDSHAKE. Run the protocol v3 Noise handshake with the password. Do not start it before the server does.
6. After the handshake, each payload in both directions is a Noise transport message.

A satellite that publishes before the server has subscribed loses the message, because the server sets no retention on the `in` topic. Send the HELLO again when no answer arrives.

## Run the reference satellite

Add the client on the server:

```bash
hivemind-core add-client --name my-satellite --access-key my-key \
    --password 'correct-horse-battery-staple-42' --allow recognizer_loop:utterance
```

Get the repository on the satellite, because the reference satellite is part of its tests:

```bash
git clone https://github.com/JarbasHiveMind/hivemind-mqtt-protocol
cd hivemind-mqtt-protocol
uv venv --python 3.11
uv pip install --prerelease=allow -e ".[e2e]"
```

Save this as `satellite.py` in the repository root:

```python
import sys, time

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
satellite.node.internal_bus.on("speak", lambda m: print("satellite got:", Message.deserialize(m).data["utterance"]
                                                       if isinstance(m, str) else m.data["utterance"]))
satellite.connect()
print("handshake:", satellite.node.shim.handshake_event.wait(40))
satellite.emit_bus(Message("recognizer_loop:utterance", {"utterances": ["first"]},
                           {"session": {"session_id": satellite.node.shim.session_id}}))
time.sleep(5)
satellite.disconnect()
```

```bash
PYTHONPATH=. uv run python satellite.py
```

With an agent that answers each utterance with `you said <utterance>`, the output holds:

```text
handshake: True
satellite got: you said first
```

---
[← Configure](configure.md) · [Home](index.md) · [Security →](security.md)
