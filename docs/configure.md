# Configure the transport in hivemind-core
<!-- agent-hint
covers: how to set up the broker and the server.json block
source: hivemind_mqtt_protocol/__init__.py
generated: no
verify: python3 -c "import re,json,sys;s=open('hivemind_mqtt_protocol/__init__.py').read();[sys.exit(k) for b in re.findall(r'\x60{3}json\n(.*?)\x60{3}',open('docs/configure.md').read(),re.S) for k in json.loads(b)['network_protocol']['hivemind-mqtt-plugin'] if not (chr(34)+k+chr(34) in s)]"
see: connect.md
-->

This page shows the `server.json` block of the transport and the setup of a Mosquitto broker. Any MQTT broker that speaks MQTT 3.1.1 works.

## Example

The file is `~/.config/hivemind-core/server.json`.

```json
{
  "network_protocol": {
    "hivemind-mqtt-plugin": {
      "broker_host": "192.0.2.10",
      "broker_port": 1883,
      "broker_username": "hivemind-server",
      "broker_password": "a-broker-password",
      "idle_timeout": 0
    }
  }
}
```

Each key of `network_protocol` is the entry point name of a transport. hivemind-core starts each one. To run the WebSocket transport too, keep its `hivemind-websocket-plugin` key in the block. Do not add a `module` key: hivemind-core reads it as a transport named `module` and logs an error.

The broker does not need to be up when the server starts. The transport retries the connection, and waits 1 to 30 seconds between attempts.

## Mosquitto

On the broker host, install Mosquitto:

```bash
sudo apt install mosquitto mosquitto-clients
sudo systemctl enable mosquitto
sudo systemctl start mosquitto
```

Add `/etc/mosquitto/conf.d/hivemind.conf`:

```
listener 1883
allow_anonymous false
password_file /etc/mosquitto/passwd
acl_file /etc/mosquitto/acl
```

Make a broker user for the server:

```bash
sudo mosquitto_passwd -c /etc/mosquitto/passwd hivemind-server
```

Then write the access rules of [Security](security.md#broker-access-rules).

## TLS

Point the broker at its certificate:

```
listener 8883
cafile   /etc/mosquitto/ca.crt
certfile /etc/mosquitto/server.crt
keyfile  /etc/mosquitto/server.key
require_certificate false
```

```json
{
  "network_protocol": {
    "hivemind-mqtt-plugin": {
      "broker_host": "mqtt.example.com",
      "broker_port": 8883,
      "tls": true,
      "tls_ca_certs": "/etc/hivemind/ca.crt",
      "idle_timeout": 0
    }
  }
}
```

The transport checks the broker certificate. `tls_insecure` turns the check off; use it only in a test. For a client certificate, add `tls_certfile` and `tls_keyfile`.

## Topic namespace

When several servers share one broker, give each one a namespace. Its topics then stay under `<prefix>/<namespace>/`, and one access rule covers them.

```json
{
  "network_protocol": {
    "hivemind-mqtt-plugin": {
      "broker_host": "192.0.2.10",
      "topic_namespace": "kitchen"
    }
  }
}
```

The namespace must be one topic level. A value with `+`, `#`, `/` or a NUL character stops the transport when the server builds it.

## Several replicas

Two replicas of one server need two different broker client ids, or the broker disconnects one. The default id holds a hash of `client_id_suffix`, or of `$HOSTNAME`, or of the machine name. Set `client_id_suffix` when two replicas share a name.

## Home Assistant

The Mosquitto add-on of Home Assistant can serve as the broker. Use a separate `topic_prefix` and access rules, so HiveMind topics stay apart from the other topics.

---
[Home](index.md) · [Connect a client →](connect.md)
