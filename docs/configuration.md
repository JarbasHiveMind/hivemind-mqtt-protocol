# Configure the transport in hivemind-core
<!-- agent-hint
covers: how to set up the broker and the server.json block
source: hivemind_mqtt_protocol/__init__.py
generated: no
verify: python3 docs/check_examples.py
see: connect.md
-->

This page shows the `server.json` block of the transport and the setup of a Mosquitto broker. The transport is a client of the broker, through paho-mqtt.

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

The broker does not need to be up when the server starts. The transport retries the connection. It waits from `reconnect_min_delay` to `reconnect_max_delay` seconds between attempts, 1 to 30 by default.

The transport sends `broker_password` to the broker only when `broker_username` is set. [Reference](reference.md#configuration-keys) lists each key.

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
sudo chown mosquitto:mosquitto /etc/mosquitto/passwd
```

The broker runs as the user `mosquitto`, and that user must be able to read the file.

Then write the access rules of [Security](security.md#broker-access-rules), and restart the broker so that it reads the files:

```bash
sudo systemctl restart mosquitto
```

## TLS

To point the broker at its certificate, add these lines to `hivemind.conf`, then restart the broker:

```
listener 8883
cafile   /etc/mosquitto/ca.crt
certfile /etc/mosquitto/server.crt
keyfile  /etc/mosquitto/server.key
require_certificate false
```

The user `mosquitto` must be able to read these three files.

In `server.json`, point the transport at that listener:

```json
{
  "network_protocol": {
    "hivemind-mqtt-plugin": {
      "broker_host": "mqtt.example.com",
      "broker_port": 8883,
      "broker_username": "hivemind-server",
      "broker_password": "a-broker-password",
      "tls": true,
      "tls_ca_certs": "/etc/hivemind/ca.crt",
      "idle_timeout": 0
    }
  }
}
```

The `tls_` keys have an effect only when `tls` is `true`. The transport checks the broker certificate and the host name in it. `tls_insecure` turns off only the host name check; use it only in a test. For a private CA or a self-signed certificate, set `tls_ca_certs`; without that key, the transport trusts the CA certificates of the system. For a client certificate, add `tls_certfile` and `tls_keyfile`.

## Topic namespace

When several servers share one broker, give each one a namespace. Its topics then stay under `<prefix>/<namespace>/`, and one access rule covers them.

The block shows only the keys of this section. Keep the login keys and `idle_timeout` of the first example.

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

The namespace must be one topic level. The transport removes a `/` at the start and at the end. A `+`, a `#`, a NUL character or a `/` inside the value stops this transport when the server builds it.

## Several replicas

Give each replica its own `topic_namespace`, and let each satellite use the topics of one replica. Replicas that share topics all answer each satellite, and that breaks its session.

Each replica also needs its own broker client id, or the broker disconnects one. The default id holds the namespace and a hash of `client_id_suffix`, or of `$HOSTNAME`, or of the machine name. Set `client_id_suffix` when two replicas share a namespace and a machine name.

## Readiness probe

Set `health_file` to a path. The server writes that file when the broker accepts the connection, and removes it on a disconnect.

## A broker that you already run

A broker for other devices, such as the broker of Home Assistant, can carry HiveMind topics. Give HiveMind its own `topic_prefix` and access rules, so its topics stay apart from the other topics.

---
[Home](index.md) · [Connect a client →](connect.md)
