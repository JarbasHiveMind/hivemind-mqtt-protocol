"""
Implements the MQTT binding of HIVEMIND-TRANSPORT-1 §5. A binding MUST define
a topic scheme comprising a client-to-server topic, a server-to-client topic,
and a retained status topic per satellite. Disconnect detection MUST use the
broker's last-will mechanism.

HiveMind MQTT Network Protocol Plugin
====================================

Transports encrypted HiveMessage frames over an MQTT broker so that any
satellite — including embedded ESP32 devices — can ride an existing IoT/HA
MQTT bus rather than opening a dedicated WebSocket connection.

Topic layout
------------
Each satellite's api_key IS its topic identifier — it is unique per client,
and without the matching password/crypto key the payload ciphertext is useless.

    <prefix>/<api_key>/in      satellite → master  (master subscribes <prefix>/+/in)
    <prefix>/<api_key>/out     master → satellite
    <prefix>/<api_key>/status  retained LWT presence (online/offline)

With ``topic_namespace`` set, the topics are scoped to that namespace instead:

    <prefix>/<topic_namespace>/c2s/<api_key>     satellite → master
    <prefix>/<topic_namespace>/s2c/<api_key>     master → satellite
    <prefix>/<topic_namespace>/status/<api_key>  retained LWT presence

Crypto
------
The MQTT payload IS the same encrypted HiveMessage frame that the WebSocket
transport sends.  The broker only ever sees ciphertext.  No extra encryption
layer is added here; hivemind-core's AES-GCM / RSA / PAKE handshake runs
unchanged inside the payload bytes.

Auth
----
Two layers, consistent with the design doc:
  1. Broker-level: MQTT username/password or TLS client-cert (config keys
     ``broker_username`` / ``broker_password`` / ``tls`` / ``cert``).
  2. HiveMind-level: the HELLO/HANDSHAKE in-payload exchange, identical to
     the WebSocket path.  The api_key IS the MQTT topic segment, so the
     master knows which DB record to look up as soon as the first frame
     arrives.  No separate credential handshake is needed at the MQTT layer.
"""

import hashlib
import os
import socket
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Optional

import paho.mqtt.client as mqtt
from ovos_bus_client.session import Session
from ovos_utils.log import LOG
from poorman_handshake import PasswordHandShake

try:
    from hivemind_core.config import runtime_password_min_bits
except ImportError:  # released hivemind-core without the helper
    import os

    def runtime_password_min_bits():
        return 0.0 if os.environ.get("HIVEMIND_DISABLE_PASSWORD_STRENGTH_CHECK", "").strip().lower() in ("1", "true", "yes", "on") else 40.0

from hivemind_core.protocol import (
    HiveMindClientConnection,
    HiveMindListenerProtocol,
    HiveMindNodeType,
)
from hivemind_plugin_manager.protocols import ClientCallbacks, NetworkProtocol

_ONLINE = "online"
_OFFLINE = "offline"

_DEFAULT_IDLE_TIMEOUT = 300

#: Seconds in which a key that the database does not hold gets no second
#: database read and no second log line. It stays short, because a satellite
#: sends its first frame once. A frame that arrives in that second is dropped
#: too, so start a new client again if it does not connect.
_UNKNOWN_KEY_WINDOW = 1.0
#: Unknown keys remembered at a time; the oldest is forgotten first.
_UNKNOWN_KEY_MAX = 1024


#: Config keys whose values are credentials. They are replaced before the
#: config is logged, and the config is kept out of the dataclass repr, so a
#: usable broker password never reaches a log line.
_SECRET_CONFIG_KEYS = frozenset({"broker_password"})


#: Characters that make a topic level something other than one literal level:
#: the two MQTT wildcards, the level separator, and NUL (forbidden in topics).
_UNSAFE_TOPIC_LEVEL_CHARS = frozenset({"+", "#", "/", "\x00"})


def _validated_namespace(raw: Any) -> str:
    """Normalise a configured ``topic_namespace`` into one literal topic level.

    ``topic_namespace`` is interpolated into the subscription filters
    (``<prefix>/<topic_namespace>/c2s/+``), so it is the boundary that keeps a listener to its
    own namespace. A ``+`` or ``#`` in it would subscribe across every namespace, and
    an embedded ``/`` would move the boundary to another level; either way the
    subscription is wider than the namespace. Those values fail here, so the listener
    never starts with a broader scope than configured.

    Args:
        raw: the configured value. ``None``, empty or blank means "no namespace
            scope" and selects the unscoped ``<prefix>/<api_key>/in`` layout.
            Surrounding slashes are tolerated and removed.

    Returns:
        The single topic level, or ``""`` when no namespace is configured.

    Raises:
        ValueError: the value is set but is not exactly one literal level: it
            contains a wildcard, ``/`` or NUL, or nothing is left once the
            surrounding slashes are removed.
    """
    if raw is None:
        return ""
    text = str(raw).strip()
    if not text:
        return ""
    topic_namespace = text.strip("/")
    if not topic_namespace:
        raise ValueError(f"MQTT topic_namespace {raw!r} is empty once its slashes are removed")
    unsafe = sorted(_UNSAFE_TOPIC_LEVEL_CHARS.intersection(topic_namespace))
    if unsafe:
        raise ValueError(
            f"MQTT topic_namespace {raw!r} must be one literal topic level; "
            f"it contains {', '.join(repr(c) for c in unsafe)}")
    return topic_namespace


def _redacted_config(config: dict[str, Any]) -> dict[str, Any]:
    """A copy of ``config`` that is safe to log."""
    return {
        key: ("***" if key in _SECRET_CONFIG_KEYS and value else value)
        for key, value in config.items()
    }


#: Seconds that ``stop()`` waits for the broker to take the last message.
_STOP_TIMEOUT = 2.0


@dataclass
class HiveMindMqttProtocol(NetworkProtocol):
    """MQTT broker-mediated network protocol for hivemind-core.

    Config keys (all optional, with defaults shown):
        broker_host        (str)  "localhost"
        broker_port        (int)  1883
        broker_username    (str)  None  — MQTT broker username (not the HiveMind key)
        broker_password    (str)  None  — MQTT broker password
        tls                (bool) False — enable TLS
        tls_ca_certs       (str)  None  — path to CA bundle
        tls_certfile       (str)  None  — path to client cert (mTLS)
        tls_keyfile        (str)  None  — path to client key  (mTLS)
        tls_insecure       (bool) False — explicitly disable verification
        health_file        (str)  None  — broker-ready marker for probes
        reconnect_min_delay (int) 1    — initial reconnect delay
        reconnect_max_delay (int) 30   — maximum reconnect delay
        topic_prefix       (str)  "hivemind"
        topic_namespace             (str)  None  — optional topic namespace
        client_id          (str)  None  — exact broker client id override
        client_id_suffix   (str)  $HOSTNAME, else the machine hostname —
                                  replica-safe suffix source
        qos                (int)  1
        idle_timeout       (int)  300   — seconds of silence before eviction; 0 disables
    """

    config: Dict[str, Any] = field(default_factory=dict, repr=False)
    hm_protocol: Optional[HiveMindListenerProtocol] = None
    callbacks: ClientCallbacks = field(default_factory=ClientCallbacks)

    _peers: Dict[str, HiveMindClientConnection] = field(default_factory=dict, init=False, repr=False)
    _last_seen: Dict[str, float] = field(default_factory=dict, init=False, repr=False)
    _mqtt: Optional[mqtt.Client] = field(default=None, init=False, repr=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False, repr=False)
    _stopping: threading.Event = field(default_factory=threading.Event, init=False, repr=False)
    #: api_key -> time of its last database read that found no client
    _unknown_keys: Dict[str, float] = field(default_factory=dict, init=False, repr=False)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _cfg(self, key: str, default: Any = None) -> Any:
        return self.config.get(key, default)

    def _prefix(self) -> str:
        return str(self._cfg("topic_prefix") or "hivemind")

    def __post_init__(self) -> None:
        """Reject an unsafe ``topic_namespace`` when the listener is built.

        hivemind-core constructs each transport before running it and logs a
        constructor failure, so a bad value stops this listener at startup
        rather than subscribing it to a wider topic tree.

        Raises:
            ValueError: ``topic_namespace`` is not a single literal topic level.
        """
        self._namespace()

    def _namespace(self) -> str:
        """The configured topic namespace level, validated on every call.

        Every topic and filter is built through here, so a ``topic_namespace`` changed in
        the config after construction is still checked before it is used.

        Returns:
            The namespace level, or ``""`` when no namespace is configured.

        Raises:
            ValueError: see ``_validated_namespace``.
        """
        return _validated_namespace(self._cfg("topic_namespace"))

    def _topic_base(self) -> str:
        """The topic root every topic and filter of this listener sits under.

        Returns:
            ``<prefix>/<topic_namespace>`` with a namespace, otherwise ``<prefix>``,
            without leading or trailing slashes.
        """
        prefix = self._prefix().strip("/")
        topic_namespace = self._namespace()
        return f"{prefix}/{topic_namespace}" if topic_namespace else prefix

    def _qos(self, is_bin: bool = False) -> int:
        if is_bin:
            return 0
        v = self._cfg("qos")
        return int(v) if v is not None else 1

    def _health_file(self) -> Path | None:
        configured = str(self._cfg("health_file") or "").strip()
        return Path(configured) if configured else None

    def _set_broker_ready(self, ready: bool) -> None:
        marker = self._health_file()
        if marker is None:
            return
        try:
            if ready:
                marker.parent.mkdir(parents=True, exist_ok=True)
                marker.write_text("ready\n", encoding="utf-8")
            else:
                marker.unlink(missing_ok=True)
        except OSError as exc:
            LOG.warning(f"[MQTT] Failed to update broker readiness marker: {exc}")

    # topic builders ---------------------------------------------------

    def in_topic(self, api_key: str) -> str:
        """Inbound topic: satellite → master."""
        if self._namespace():
            return f"{self._topic_base()}/c2s/{api_key}"
        return f"{self._topic_base()}/{api_key}/in"

    def out_topic(self, api_key: str) -> str:
        """Outbound topic: master → satellite."""
        if self._namespace():
            return f"{self._topic_base()}/s2c/{api_key}"
        return f"{self._topic_base()}/{api_key}/out"

    def status_topic(self, api_key: str) -> str:
        """Retained LWT presence topic."""
        if self._namespace():
            return f"{self._topic_base()}/status/{api_key}"
        return f"{self._topic_base()}/{api_key}/status"

    def in_wildcard(self) -> str:
        """Subscription filter for every satellite's inbound topic.

        The only wildcard is the api_key level, so the filter never reaches
        outside this listener's base (and, with ``topic_namespace``, its namespace).

        Returns:
            ``<base>/c2s/+`` with a namespace, ``<prefix>/+/in`` without.
        """
        if self._namespace():
            return f"{self._topic_base()}/c2s/+"
        return f"{self._topic_base()}/+/in"

    def status_wildcard(self) -> str:
        """Subscription filter for every satellite's retained presence topic.

        Returns:
            ``<base>/status/+`` with a namespace, ``<prefix>/+/status`` without.
        """
        if self._namespace():
            return f"{self._topic_base()}/status/+"
        return f"{self._topic_base()}/+/status"

    def master_status_topic(self) -> str:
        """This listener's own presence topic, also used as its last will.

        Built like a satellite's status topic so that, with ``topic_namespace`` set, it
        stays inside a ``<prefix>/<topic_namespace>/#`` broker ACL.

        Returns:
            The status topic for this node's identity name, or ``master``.
        """
        return self.status_topic(self.identity.name or "master")

    def _broker_client_id(self) -> str:
        """The MQTT client id this listener connects with.

        Stable for one replica across restarts and distinct between replicas:
        ``hivemind-<topic_namespace or name>`` plus a short hash of the replica suffix
        (``client_id_suffix``, else ``$HOSTNAME``, else the machine hostname).
        The suffix is hashed so a hostname is not published as part of the id.

        Returns:
            ``client_id`` verbatim when configured, otherwise the derived id
            (without a suffix only when every source is empty).
        """
        explicit = self._cfg("client_id")
        if explicit:
            return str(explicit)
        base = f"hivemind-{self._namespace() or self.identity.name or 'master'}"
        suffix = self._cfg("client_id_suffix")
        if suffix is None:
            # $HOSTNAME is a shell variable, not always exported: systemd and
            # many service managers leave it unset. Without a suffix, replicas
            # on different machines share one id and the broker disconnects
            # the older connection each time the other connects.
            suffix = os.getenv("HOSTNAME") or socket.gethostname()
        if not suffix:
            return base
        digest = hashlib.sha1(str(suffix).encode("utf-8")).hexdigest()[:10]
        return f"{base}-{digest}"

    # api_key extraction -----------------------------------------------

    def _parse_topic(self, topic: str) -> tuple[str | None, str | None]:
        """Split a topic under this listener's base into (direction, api_key).

        The configured layout decides which segment is which. Guessing from
        the segment names misread a standalone satellite whose api_key is
        ``c2s``, ``s2c`` or ``status`` under a multi-level prefix:
        ``tenant/hm/c2s/in`` looked like the namespaced layout, with ``in`` as
        the key.

        Args:
            topic: the MQTT topic a message arrived on.

        Returns:
            (direction, api_key), or (None, None) for a topic outside this
            listener's layout.
        """
        base = self._topic_base()
        if base:
            if not topic.startswith(f"{base}/"):
                return None, None
            topic = topic[len(base) + 1:]
        parts = topic.split("/")
        if len(parts) != 2 or not all(parts):
            return None, None
        if self._namespace():
            direction, api_key = parts
            if direction not in {"c2s", "s2c", "status"}:
                return None, None
        else:
            api_key, direction = parts
        return direction, api_key

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    def _build_client_connection(self, api_key: str) -> Optional[HiveMindClientConnection]:
        read_at = self._unknown_keys.get(api_key)
        if read_at is not None and time.monotonic() - read_at < _UNKNOWN_KEY_WINDOW:
            return None

        mqttclient = self._mqtt
        qos_fn = self._qos
        out = self.out_topic(api_key)
        status = self.status_topic(api_key)

        def do_send(payload: Any, is_bin: bool = False) -> None:
            if isinstance(payload, str):
                payload = payload.encode()
            mqttclient.publish(out, payload, qos=qos_fn(is_bin))

        def do_disconnect(code: int = 1000, reason: str = "") -> None:
            LOG.debug(f"[MQTT] disconnecting {api_key!r} (code={code}, reason={reason!r})")
            mqttclient.publish(status, _OFFLINE, qos=1, retain=True)
            # the same teardown the broker's last-will path runs, so a
            # session core closes leaves core's client table too
            self._disconnect_peer(api_key)

        conn = HiveMindClientConnection(
            key=api_key,
            disconnect=do_disconnect,
            send_msg=do_send,
            sess=Session(session_id="default"),
            name=api_key,
            hm_protocol=self.hm_protocol,
        )

        self.hm_protocol.db.sync()
        user = self.hm_protocol.db.get_client_by_api_key(api_key)

        # a dict keeps insertion order, so the first key is the oldest
        self._unknown_keys.pop(api_key, None)
        if not user:
            if len(self._unknown_keys) >= _UNKNOWN_KEY_MAX:
                del self._unknown_keys[next(iter(self._unknown_keys))]
            self._unknown_keys[api_key] = time.monotonic()
            LOG.error(f"[MQTT] Invalid api_key in topic: {api_key!r}")
            self.hm_protocol.handle_invalid_key_connected(conn)
            return None

        conn.name = f"{api_key}::{user.client_id}::{user.name}"
        conn.allowed_types = user.allowed_types
        conn.can_broadcast = user.can_broadcast
        conn.can_propagate = user.can_propagate
        conn.can_escalate = user.can_escalate
        conn.is_admin = user.is_admin
        if user.password:
            conn.pswd_handshake = PasswordHandShake(user.password, min_bits=runtime_password_min_bits())

        conn.node_type = HiveMindNodeType.NODE

        with self._lock:
            self._peers[api_key] = conn
            self._last_seen[api_key] = time.monotonic()

        self.hm_protocol.handle_new_client(conn)
        LOG.info(f"[MQTT] New connection: {conn.name!r}")
        return conn

    def _disconnect_peer(self, api_key: str) -> None:
        with self._lock:
            conn = self._peers.pop(api_key, None)
            self._last_seen.pop(api_key, None)
        if conn is not None:
            LOG.info(f"[MQTT] Disconnecting peer {api_key!r}")
            self.hm_protocol.handle_client_disconnected(conn)

    # ------------------------------------------------------------------
    # paho callbacks
    # ------------------------------------------------------------------

    def _on_connect(self, client: mqtt.Client, userdata: Any, flags: Any, rc: int) -> None:
        if self._stopping.is_set():
            # stop() came while paho opened the connection
            client.disconnect()
            return
        if rc != 0:
            self._set_broker_ready(False)
            LOG.error(f"[MQTT] Broker connection failed, rc={rc}")
            return
        LOG.info("[MQTT] Connected to broker")
        client.subscribe(self.in_wildcard(), qos=self._qos())
        client.subscribe(self.status_wildcard(), qos=1)
        client.publish(self.master_status_topic(), _ONLINE, qos=1, retain=True)
        self._set_broker_ready(True)

    def _on_message(self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        """paho callback: handle one MQTT message.

        An error of a handler is logged and the message is dropped.

        Args:
            client: the paho client (unused; the listener keeps its own).
            userdata: paho user data (unused).
            msg: the received message.
        """
        if self._stopping.is_set():
            return
        try:
            self._handle_mqtt_message(msg)
        except Exception:
            LOG.exception(f"[MQTT] dropping a message on {msg.topic!r}")

    def _handle_mqtt_message(self, msg: mqtt.MQTTMessage) -> None:
        """Route one MQTT message to its satellite connection.

        A topic outside this listener's layout is logged and dropped. A status
        message disconnects a peer whose last will says ``offline`` (the listener's
        own presence echo is ignored). An inbound frame is decoded on the
        peer's connection, built on first contact, and handed to
        ``hm_protocol.handle_message``; a frame that does not decode is logged
        and dropped.

        Args:
            msg: the received message.
        """
        topic: str = msg.topic
        payload: bytes = msg.payload

        direction, api_key = self._parse_topic(topic)
        if not direction or not api_key:
            LOG.warning(f"[MQTT] Unexpected topic shape: {topic!r}")
            return

        if direction == "status":
            # The master publishes its own presence to
            # <prefix>/<master_name>/status, or <prefix>/<topic_namespace>/status/
            # <master_name> when topic_namespace is set, and that matches its own status
            # subscription. Ignore that self-echo so the master never tries to
            # treat itself as a satellite peer.
            if api_key == (self.identity.name or "master"):
                return
            status_val = payload.decode(errors="replace").strip()
            if status_val == _OFFLINE:
                LOG.info(f"[MQTT] LWT offline for {api_key!r}")
                self._disconnect_peer(api_key)
            return

        if direction not in {"in", "c2s"}:
            return

        with self._lock:
            conn = self._peers.get(api_key)
            if conn is not None:
                self._last_seen[api_key] = time.monotonic()

        if conn is None:
            conn = self._build_client_connection(api_key)
            if conn is None:
                return

        try:
            if conn.noise_transport is None:
                payload = self._coerce_payload(payload)
            message = conn.decode(payload)
        except Exception as e:
            LOG.warning(f"[MQTT] Failed to decode frame from {api_key!r}: {e}")
            return

        if message is None:
            # one chunk of a multi-frame Noise message; the transport is
            # still buffering and hands back the message with the last chunk
            return

        self.hm_protocol.handle_message(message, conn)

    @staticmethod
    def _coerce_payload(payload: bytes):
        """Return the payload typed the way ``HiveMindClientConnection.decode``
        expects.

        MQTT delivers every payload as ``bytes``, but ``decode`` treats any
        ``bytes`` value as a binary *bitstring* frame and any ``str`` value as
        a JSON frame (plaintext handshake or AES-GCM ciphertext-JSON). Text
        HiveMessage frames — the default, non-binarized path used by the
        handshake and ordinary BUS messages — are valid UTF-8 JSON objects, so
        decode them back to ``str``; anything that is not valid UTF-8 JSON is a
        genuine binary frame and is passed through as ``bytes``.
        """
        if not isinstance(payload, (bytes, bytearray)):
            return payload
        stripped = payload.lstrip()
        if stripped[:1] in (b"{", b"["):
            try:
                return payload.decode("utf-8")
            except UnicodeDecodeError:
                return bytes(payload)
        return bytes(payload)

    def _on_disconnect(self, client: mqtt.Client, userdata: Any, rc: int) -> None:
        self._set_broker_ready(False)
        if rc != 0:
            LOG.warning(f"[MQTT] Unexpected broker disconnect, rc={rc}")

    # ------------------------------------------------------------------
    # Idle-timeout sweep
    # ------------------------------------------------------------------

    def _idle_sweep(self, idle_timeout: float) -> None:
        while not self._stopping.wait(max(idle_timeout / 4, 30)):
            now = time.monotonic()
            with self._lock:
                stale = [k for k, ts in list(self._last_seen.items()) if (now - ts) > idle_timeout]
            for key in stale:
                LOG.info(f"[MQTT] Idle timeout for peer {key!r}")
                self._disconnect_peer(key)

    # ------------------------------------------------------------------
    # run() and stop()
    # ------------------------------------------------------------------

    def stop(self) -> None:
        """Close each satellite and leave the broker, so that ``run()`` returns.

        Publishes ``offline`` for each satellite and for this listener: the
        broker sends no last will after a clean disconnect. Safe from any
        thread, before ``run()``, and more than once.
        """
        if self._stopping.is_set():
            return
        self._stopping.set()
        if self._mqtt is None:
            return
        self._close_peers()
        info = self._mqtt.publish(self.master_status_topic(), _OFFLINE, qos=1, retain=True)
        if info.rc == mqtt.MQTT_ERR_SUCCESS:
            info.wait_for_publish(_STOP_TIMEOUT)
        self._mqtt.disconnect()

    def _close_peers(self) -> None:
        with self._lock:
            peers = list(self._peers.values())
        for conn in peers:
            try:
                conn.disconnect(1001, "server shutdown")
            except Exception:
                LOG.exception(f"[MQTT] could not disconnect {conn.key!r}")

    def run(self) -> None:
        """Connect to the broker and serve satellites until the loop ends.

        Sets the listener's ``offline`` last will and publishes ``online`` to the
        same retained topic, starts the idle sweep unless ``idle_timeout`` is
        0 or less, then blocks in paho's ``loop_forever``. The config is logged
        at debug level with the broker password masked.
        """
        if self._stopping.is_set():
            return
        LOG.debug("[MQTT] protocol config: %s", _redacted_config(self.config))

        broker_host: str = str(self._cfg("broker_host") or "localhost")
        broker_port: int = int(self._cfg("broker_port") or 1883)
        LOG.debug(
            f"[MQTT] protocol configured for broker={broker_host}:{broker_port}, "
            f"tls={bool(self._cfg('tls', False))}"
        )
        self._set_broker_ready(False)

        # One broker session per replica, and the same one after a restart.
        # A shared client id makes the broker treat every replica as the same
        # client reconnecting and they kick each other off; a random one fixes
        # that but changes on every restart, which loses the session and, on a
        # broker that authorises by client id, stops matching its ACL. This is
        # derived instead: stable for a given replica, distinct between
        # replicas, and overridable when an operator has to name it.
        self._mqtt = mqtt.Client(client_id=self._broker_client_id())

        username: Optional[str] = self._cfg("broker_username")
        password: Optional[str] = self._cfg("broker_password")
        if username:
            self._mqtt.username_pw_set(username, password)

        if self._cfg("tls", False):
            self._mqtt.tls_set(
                ca_certs=self._cfg("tls_ca_certs"),
                certfile=self._cfg("tls_certfile"),
                keyfile=self._cfg("tls_keyfile"),
            )
            if self._cfg("tls_insecure", False):
                LOG.warning("[MQTT] TLS certificate verification is explicitly disabled")
                self._mqtt.tls_insecure_set(True)

        reconnect_min = max(1, int(self._cfg("reconnect_min_delay", 1)))
        reconnect_max = max(reconnect_min, int(self._cfg("reconnect_max_delay", 30)))
        self._mqtt.reconnect_delay_set(min_delay=reconnect_min, max_delay=reconnect_max)

        master_status = self.master_status_topic()
        self._mqtt.will_set(master_status, _OFFLINE, qos=1, retain=True)

        self._mqtt.on_connect = self._on_connect
        self._mqtt.on_message = self._on_message
        self._mqtt.on_disconnect = self._on_disconnect

        self._mqtt.connect_async(broker_host, broker_port, keepalive=60)
        if self._stopping.is_set():
            # connect_async() clears an earlier disconnect() of stop()
            return

        # Missing/None → default; any value <= 0 disables the sweep entirely.
        raw_idle = self._cfg("idle_timeout")
        idle_timeout = float(raw_idle if raw_idle is not None else _DEFAULT_IDLE_TIMEOUT)
        if idle_timeout > 0:
            threading.Thread(
                target=self._idle_sweep, args=(idle_timeout,),
                daemon=True, name="mqtt-idle-sweep",
            ).start()

        LOG.info(f"[MQTT] listener started — broker={broker_host}:{broker_port}")
        try:
            self._mqtt.loop_forever(retry_first_connection=True)
        finally:
            self._set_broker_ready(False)
            if self._stopping.is_set():
                self._close_peers()  # one that connected during stop()
