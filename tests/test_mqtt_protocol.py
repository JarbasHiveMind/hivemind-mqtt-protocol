"""
Unit tests for hivemind_mqtt_protocol.HiveMindMqttProtocol.

All tests use mocked paho-mqtt and mocked hivemind-core objects — no live
broker is required.
"""

import os
import threading
import time
from unittest.mock import MagicMock, patch

import pytest

# These unit tests exercise the protocol's routing/topic/lifecycle logic in
# isolation, with a mocked ``hm_protocol`` and a mocked paho client. The real
# ``hivemind_mqtt_protocol`` (and its real dependencies) are imported normally;
# only the two collaborators that need real crypto/identity to construct — the
# ``HiveMindClientConnection`` and ``HiveMindNodeType`` references the module
# looks up by name — are swapped for lightweight fakes, and that swap is scoped
# to each test by the autouse ``_patch_connection`` fixture below so it never
# leaks into the end-to-end suite.

import hivemind_mqtt_protocol  # noqa: E402
from hivemind_mqtt_protocol import HiveMindMqttProtocol  # noqa: E402


class _FakeClientConnection:
    def __init__(self, **kwargs):
        for k, v in kwargs.items():
            setattr(self, k, v)
        self.peer = kwargs.get("name", "peer")
        self.noise_transport = None
        self.msg_blacklist = []
        self.allowed_types = []
        self.can_broadcast = True
        self.can_propagate = True
        self.can_escalate = True
        self.is_admin = False
        self.pswd_handshake = None
        self.node_type = None
        self._decode_result = MagicMock(name="HiveMessage")

    def decode(self, payload):
        return self._decode_result


class _FakeNodeType:
    NODE = "NODE"


@pytest.fixture(autouse=True)
def _patch_connection(monkeypatch):
    """Swap the heavyweight collaborators for fakes, per-test and restored.

    ``monkeypatch`` restores the originals at teardown, so the real classes
    are intact for the end-to-end suite that runs in the same session.
    """
    monkeypatch.setattr(hivemind_mqtt_protocol, "HiveMindClientConnection",
                        _FakeClientConnection)
    monkeypatch.setattr(hivemind_mqtt_protocol, "HiveMindNodeType",
                        _FakeNodeType)
    monkeypatch.setattr(hivemind_mqtt_protocol, "PasswordHandShake",
                        MagicMock(name="PasswordHandShake"))


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _make_protocol(config=None):
    """Return a protocol instance with a mocked hm_protocol and mqtt client."""
    hm = MagicMock(name="hm_protocol")
    hm.identity = MagicMock(name="identity")
    hm.identity.name = "testkey"
    # Always inject api_key via config so _api_key() doesn't go through the
    # identity property chain (MagicMock.name is a reserved attribute).
    base_config = {"api_key": "testkey"}
    if config:
        base_config.update(config)
    config = base_config

    # DB returns a valid user for any key.
    user = MagicMock(name="user")
    user.client_id = 42
    user.name = "testclient"
    user.message_blacklist = []
    user.allowed_types = []
    user.can_broadcast = True
    user.can_propagate = True
    user.can_escalate = True
    user.is_admin = False
    user.password = None
    hm.db.get_client_by_api_key.return_value = user

    p = HiveMindMqttProtocol(config=config or {}, hm_protocol=hm)
    p._peers = {}
    p._last_seen = {}
    p._lock = threading.Lock()
    mock_mqtt = MagicMock(name="mqtt_client")
    p._mqtt = mock_mqtt
    return p


# ---------------------------------------------------------------------------
# Topic build / parse tests
# ---------------------------------------------------------------------------


class TestTopics:
    def test_c2s_topic_default_prefix(self):
        p = _make_protocol()
        assert p.in_topic("sat1") == "hivemind/sat1/in"

    def test_s2c_topic_default_prefix(self):
        p = _make_protocol()
        assert p.out_topic("sat1") == "hivemind/sat1/out"

    def test_status_topic_default_prefix(self):
        p = _make_protocol()
        assert p.status_topic("sat1") == "hivemind/sat1/status"

    def test_custom_prefix_and_api_key(self):
        p = _make_protocol({"topic_prefix": "hm", "api_key": "mykey"})
        assert p.in_topic("x") == "hm/x/in"

    def test_namespaced_topics_match_sdk_layout(self):
        """With topic_namespace, topics follow the SDK's <prefix>/<namespace>/<direction>/<key> layout."""
        p = _make_protocol({"topic_prefix": "hm", "topic_namespace": "ns-1"})
        assert p.in_topic("sat1") == "hm/ns-1/c2s/sat1"
        assert p.out_topic("sat1") == "hm/ns-1/s2c/sat1"
        assert p.status_topic("sat1") == "hm/ns-1/status/sat1"

    def test_configured_broker_client_id_wins(self):
        """An explicit client_id is used verbatim, with no derived suffix."""
        p = _make_protocol({"client_id": "fixed-client"})
        assert p._broker_client_id() == "fixed-client"

    def test_broker_client_id_uses_hashed_replica_suffix(self):
        """Replicas get distinct ids, and the suffix appears only as a hash."""
        p = _make_protocol({"topic_namespace": "ns-1", "client_id_suffix": "pod-a"})
        other = _make_protocol({"topic_namespace": "ns-1", "client_id_suffix": "pod-b"})

        assert p._broker_client_id().startswith("hivemind-ns-1-")
        assert p._broker_client_id() != other._broker_client_id()
        assert "pod-a" not in p._broker_client_id()

    def test_namespaced_master_will_stays_inside_the_acl(self):
        """The master's status topic sits under <prefix>/<topic_namespace>/, which a namespace ACL grants."""
        p = _make_protocol({"topic_prefix": "hm", "topic_namespace": "ns-1"})

        assert p.master_status_topic() == "hm/ns-1/status/testkey"
        assert p.master_status_topic().startswith("hm/ns-1/")

    def test_c2s_wildcard(self):
        p = _make_protocol()
        assert p.in_wildcard() == "hivemind/+/in"

    def test_status_wildcard(self):
        p = _make_protocol()
        assert p.status_wildcard() == "hivemind/+/status"

    def test_namespaced_wildcards(self):
        """With topic_namespace, both filters wildcard only the api_key level inside the namespace."""
        p = _make_protocol({"topic_namespace": "ns-1"})
        assert p.in_wildcard() == "hivemind/ns-1/c2s/+"
        assert p.status_wildcard() == "hivemind/ns-1/status/+"

    def test_api_key_from_in_topic(self):
        """The unscoped layout reads <prefix>/<key>/in as (in, key)."""
        p = _make_protocol()
        assert p._parse_topic("hivemind/sat42/in") == ("in", "sat42")

    def test_api_key_from_status_topic(self):
        """The unscoped layout reads <prefix>/<key>/status as (status, key)."""
        p = _make_protocol()
        assert p._parse_topic("hivemind/sat99/status") == ("status", "sat99")

    def test_api_key_from_namespaced_topic(self):
        """The namespaced layout reads <prefix>/<namespace>/c2s/<key> as (c2s, key)."""
        p = _make_protocol({"topic_namespace": "ns-1"})
        assert p._parse_topic("hivemind/ns-1/c2s/sat99") == ("c2s", "sat99")

    def test_api_key_short_topic_returns_none(self):
        """A topic with too few levels parses to (None, None)."""
        assert _make_protocol()._parse_topic("bad") == (None, None)

    def test_a_standalone_key_named_like_a_direction_is_still_a_key(self):
        """Under a multi-level prefix, `tenant/hm/c2s/in` is satellite `c2s`
        sending in -- not the namespaced layout with `in` as the key."""
        p = _make_protocol({"topic_prefix": "tenant/hm"})
        for key in ("c2s", "s2c", "status"):
            assert p._parse_topic(f"tenant/hm/{key}/in") == ("in", key)
            assert p._parse_topic(f"tenant/hm/{key}/status") == ("status", key)

    def test_a_topic_outside_the_listeners_layout_is_rejected(self):
        """Another namespace, the other layout, or another prefix parse to (None, None)."""
        managed = _make_protocol({"topic_namespace": "ns-1"})
        assert managed._parse_topic("hivemind/ns-2/c2s/sat1") == (None, None)
        assert managed._parse_topic("hivemind/ns-1/sat1/in") == (None, None)
        assert _make_protocol()._parse_topic("other/sat1/in") == (None, None)

    def test_a_key_named_like_a_direction_is_routed_to_its_own_client(self):
        """A satellite whose key is ``c2s`` gets its own connection, not one for ``in``."""
        p = _make_protocol({"topic_prefix": "tenant/hm"})
        p._build_client_connection = MagicMock(return_value=None)

        msg = MagicMock(topic="tenant/hm/c2s/in", payload=b"payload")
        p._on_message(p._mqtt, None, msg)

        p._build_client_connection.assert_called_once_with("c2s")


# ---------------------------------------------------------------------------
# _coerce_payload: MQTT bytes → str/bytes the way decode() expects
# ---------------------------------------------------------------------------


class TestTopicNamespaceValidation:
    """``topic_namespace`` must be exactly one literal topic level, or the listener fails.

    It is interpolated into the subscription filters, so a wildcard or an extra
    level would widen what the listener subscribes to beyond its own namespace.
    """

    @pytest.mark.parametrize("topic_namespace", [
        "+", "#", "hub/+", "ns-1/#", "hub+1", "hub#1",
        "ns-1/c2s", "tenant/ns-1", "hub\x00",
        "/", "//", " / ",
    ])
    def test_an_unsafe_topic_namespace_is_rejected_at_construction(self, topic_namespace):
        """Wildcards, an embedded level, NUL, or nothing left after stripping."""
        with pytest.raises(ValueError, match="topic_namespace"):
            _make_protocol({"topic_namespace": topic_namespace})

    @pytest.mark.parametrize("topic_namespace", [None, "", "   "])
    def test_an_unset_topic_namespace_keeps_the_unscoped_layout(self, topic_namespace):
        """None, empty and blank all mean "no hub scope", as before."""
        p = _make_protocol({"topic_namespace": topic_namespace})
        assert p.in_wildcard() == "hivemind/+/in"

    def test_surrounding_slashes_are_still_tolerated(self):
        """``/ns-1/`` names the same single level as ``ns-1``."""
        p = _make_protocol({"topic_namespace": "/ns-1/"})
        assert p.in_wildcard() == "hivemind/ns-1/c2s/+"

    def test_a_topic_namespace_changed_after_construction_is_rejected_too(self):
        """The config dict is mutable; the filters re-check on every build."""
        p = _make_protocol({"topic_namespace": "ns-1"})
        p.config["topic_namespace"] = "#"
        with pytest.raises(ValueError, match="topic_namespace"):
            p.in_wildcard()


class TestCoercePayload:
    def test_json_object_bytes_become_str(self):
        out = HiveMindMqttProtocol._coerce_payload(b'{"msg_type": "ping"}')
        assert isinstance(out, str)
        assert out == '{"msg_type": "ping"}'

    def test_ciphertext_json_bytes_become_str(self):
        out = HiveMindMqttProtocol._coerce_payload(b'{"ciphertext": "abc"}')
        assert isinstance(out, str)

    def test_json_array_bytes_become_str(self):
        out = HiveMindMqttProtocol._coerce_payload(b'[1, 2, 3]')
        assert isinstance(out, str)

    def test_leading_whitespace_is_tolerated(self):
        out = HiveMindMqttProtocol._coerce_payload(b'   {"a": 1}')
        assert isinstance(out, str)

    def test_binary_bitstring_stays_bytes(self):
        # Non-JSON bytes (a binary frame) must pass through untouched.
        raw = bytes([0x00, 0x01, 0xFF, 0x10])
        out = HiveMindMqttProtocol._coerce_payload(raw)
        assert out == raw and isinstance(out, bytes)

    def test_invalid_utf8_that_looks_like_json_stays_bytes(self):
        # Starts with '{' but is not valid UTF-8 → treated as a binary frame.
        raw = b"{\xff\xfe"
        out = HiveMindMqttProtocol._coerce_payload(raw)
        assert out == raw and isinstance(out, bytes)

    def test_non_bytes_passthrough(self):
        # An already-decoded str is returned unchanged.
        assert HiveMindMqttProtocol._coerce_payload("already str") == "already str"


# ---------------------------------------------------------------------------
# Peer-map: new peer / known peer logic
# ---------------------------------------------------------------------------


class TestPeerMap:
    def test_new_peer_added_to_map(self):
        p = _make_protocol()
        conn = p._build_client_connection("sat1")
        assert "sat1" in p._peers
        assert conn is not None

    def test_known_peer_not_duplicated(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        first_conn = p._peers["sat1"]
        # Simulating message from known peer — we do NOT call _build again.
        assert p._peers["sat1"] is first_conn

    def test_invalid_key_not_added(self):
        p = _make_protocol()
        p.hm_protocol.db.get_client_by_api_key.return_value = None
        conn = p._build_client_connection("bad")
        assert conn is None
        assert "bad" not in p._peers

    def test_handle_new_client_called(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        p.hm_protocol.handle_new_client.assert_called_once()

    def test_invalid_key_triggers_invalid_key_handler(self):
        p = _make_protocol()
        p.hm_protocol.db.get_client_by_api_key.return_value = None
        p._build_client_connection("bad")
        p.hm_protocol.handle_invalid_key_connected.assert_called_once()


# ---------------------------------------------------------------------------
# send_msg publishes to the correct topic
# ---------------------------------------------------------------------------


class TestSendMsg:
    def test_send_msg_publishes_to_s2c(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        conn = p._peers["sat1"]

        payload = b"encrypted-frame"
        conn.send_msg(payload, False)

        expected_topic = p.out_topic("sat1")
        p._mqtt.publish.assert_called_with(expected_topic, payload, qos=1)

    def test_send_msg_bin_uses_qos0(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        conn = p._peers["sat1"]

        conn.send_msg(b"audio", True)

        # QoS 0 for binary.
        call_args = p._mqtt.publish.call_args
        assert call_args[1]["qos"] == 0 or (len(call_args[0]) >= 3 and call_args[0][2] == 0)

    def test_send_msg_str_payload_encoded(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        conn = p._peers["sat1"]

        conn.send_msg("string-payload", False)

        topic = p.out_topic("sat1")
        p._mqtt.publish.assert_called_with(topic, b"string-payload", qos=1)


# ---------------------------------------------------------------------------
# Disconnect: do_disconnect and _disconnect_peer
# ---------------------------------------------------------------------------


class TestMultiFrameChunks:
    def test_a_chunk_of_a_multi_frame_message_is_not_dispatched(self):
        """decode() returns None for every chunk but the last of a fragmented
        Noise message; only the assembled message may reach handle_message."""
        from types import SimpleNamespace
        p = _make_protocol()
        conn = p._build_client_connection("sat1")
        conn.noise_transport = object()  # a live Noise session
        conn.decode = lambda payload: None
        p.hm_protocol.handle_message.reset_mock()

        p._on_message(p._mqtt, None, SimpleNamespace(topic=p.in_topic("sat1"), payload=b"\x04chunk"))

        p.hm_protocol.handle_message.assert_not_called()


class TestDisconnect:
    def test_disconnect_removes_from_map(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        assert "sat1" in p._peers

        p._disconnect_peer("sat1")

        assert "sat1" not in p._peers

    def test_disconnect_calls_handle_client_disconnected(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        p.hm_protocol.handle_client_disconnected.reset_mock()

        p._disconnect_peer("sat1")

        p.hm_protocol.handle_client_disconnected.assert_called_once()

    def test_core_initiated_disconnect_reaches_the_protocol(self):
        """conn.disconnect() is how core closes a session (a bad frame, a
        failed handshake, a rejected message type); the peer must leave
        core's client table the same way the broker's last-will path does."""
        p = _make_protocol()
        conn = p._build_client_connection("sat1")
        p.hm_protocol.handle_client_disconnected.reset_mock()

        conn.disconnect(1008, "test")

        p.hm_protocol.handle_client_disconnected.assert_called_once_with(conn)
        assert "sat1" not in p._peers

    def test_do_disconnect_publishes_tombstone(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        conn = p._peers["sat1"]
        p._mqtt.publish.reset_mock()

        conn.disconnect()

        status_topic = p.status_topic("sat1")
        p._mqtt.publish.assert_called_with(status_topic, "offline", qos=1, retain=True)
        assert "sat1" not in p._peers

    def test_do_disconnect_accepts_a_close_code_and_reason(self):
        """hivemind-core calls client.disconnect(1008, reason) on handshake
        rejection; the callback wired in here must not TypeError on that call."""
        p = _make_protocol()
        p._build_client_connection("sat1")
        conn = p._peers["sat1"]

        conn.disconnect(1008, "invalid credentials")

        assert "sat1" not in p._peers

    def test_do_disconnect_escapes_newline_in_reason(self):
        """reason is attacker-influenced free text from hivemind-core's
        handshake rejection; a newline in it must not split the DEBUG log
        record into a forged second line."""
        p = _make_protocol()
        p._build_client_connection("sat1")
        conn = p._peers["sat1"]

        with patch.object(hivemind_mqtt_protocol.LOG, "debug") as mock_debug:
            conn.disconnect(1008, "rejected\nBcc: attacker@evil.test")

        mock_debug.assert_called_once()
        logged = mock_debug.call_args.args[0]
        assert "\nBcc: attacker@evil.test" not in logged
        assert "\\n" in logged

    def test_disconnect_unknown_peer_is_noop(self):
        p = _make_protocol()
        # Should not raise.
        p._disconnect_peer("ghost")
        p.hm_protocol.handle_client_disconnected.assert_not_called()


# ---------------------------------------------------------------------------
# LWT / status message handling
# ---------------------------------------------------------------------------


class TestLWT:
    def _make_msg(self, topic: str, payload: bytes) -> MagicMock:
        m = MagicMock()
        m.topic = topic
        m.payload = payload
        return m

    def test_lwt_offline_triggers_disconnect(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        p.hm_protocol.handle_client_disconnected.reset_mock()

        msg = self._make_msg("hivemind/sat1/status", b"offline")
        p._on_message(p._mqtt, None, msg)

        p.hm_protocol.handle_client_disconnected.assert_called_once()
        assert "sat1" not in p._peers

    def test_lwt_online_ignored(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        p.hm_protocol.handle_client_disconnected.reset_mock()

        msg = self._make_msg("hivemind/sat1/status", b"online")
        p._on_message(p._mqtt, None, msg)

        p.hm_protocol.handle_client_disconnected.assert_not_called()

    def test_master_self_status_offline_is_ignored(self):
        """The master's own status echo (<prefix>/<master_name>/status) must
        not be treated as a satellite going offline."""
        p = _make_protocol()  # identity.name == "testkey"
        # handle_client_disconnected only fires for a registered peer, so it
        # stays silent either way; the echo must not reach the peer path.
        p._disconnect_peer = MagicMock()

        msg = self._make_msg("hivemind/testkey/status", b"offline")
        p._on_message(p._mqtt, None, msg)

        p._disconnect_peer.assert_not_called()

    def test_managed_master_self_status_offline_is_ignored(self):
        """With topic_namespace set, the self-echo arrives on
        <prefix>/<topic_namespace>/status/<master_name> and is ignored too."""
        p = _make_protocol({"topic_namespace": "ns-1"})  # identity.name == "testkey"
        # handle_client_disconnected only fires for a registered peer, so it
        # stays silent either way; the echo must not reach the peer path.
        p._disconnect_peer = MagicMock()

        msg = self._make_msg("hivemind/ns-1/status/testkey", b"offline")
        p._on_message(p._mqtt, None, msg)

        p._disconnect_peer.assert_not_called()

    def test_c2s_message_routed_to_handle_message(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        p.hm_protocol.handle_message.reset_mock()

        msg = self._make_msg("hivemind/sat1/in", b"payload")
        p._on_message(p._mqtt, None, msg)

        p.hm_protocol.handle_message.assert_called_once()

    def test_namespaced_c2s_message_routed_to_handle_message(self):
        """A frame on <prefix>/<namespace>/c2s/<key> reaches hm_protocol.handle_message."""
        p = _make_protocol({"topic_namespace": "ns-1"})
        p._build_client_connection("sat1")
        p.hm_protocol.handle_message.reset_mock()

        msg = self._make_msg("hivemind/ns-1/c2s/sat1", b"payload")
        p._on_message(p._mqtt, None, msg)

        p.hm_protocol.handle_message.assert_called_once()

    def test_unknown_peer_auto_registered_on_c2s(self):
        p = _make_protocol()
        assert "newsat" not in p._peers

        msg = self._make_msg("hivemind/newsat/in", b"payload")
        p._on_message(p._mqtt, None, msg)

        assert "newsat" in p._peers

    def test_bad_topic_shape_ignored(self):
        p = _make_protocol()
        msg = self._make_msg("bad", b"x")
        p._on_message(p._mqtt, None, msg)
        p.hm_protocol.handle_message.assert_not_called()


# ---------------------------------------------------------------------------
# Idle-timeout sweep
# ---------------------------------------------------------------------------


class TestIdleSweep:
    def test_stale_peer_evicted(self):
        p = _make_protocol()
        p._build_client_connection("sat1")
        # Back-date last_seen to force eviction.
        p._last_seen["sat1"] = time.monotonic() - 9999

        p.hm_protocol.handle_client_disconnected.reset_mock()
        p._idle_sweep.__func__  # confirm it's a method

        # Run one cycle manually by calling _disconnect_peer for stale peers.
        now = time.monotonic()
        idle_timeout = 300
        stale = [sid for sid, ts in p._last_seen.items() if (now - ts) > idle_timeout]
        for sid in stale:
            p._disconnect_peer(sid)

        assert "sat1" not in p._peers
        p.hm_protocol.handle_client_disconnected.assert_called_once()


# ---------------------------------------------------------------------------
# QoS helpers
# ---------------------------------------------------------------------------


class TestQoS:
    def test_default_qos_is_1(self):
        p = _make_protocol()
        assert p._qos(False) == 1

    def test_binary_qos_is_0(self):
        p = _make_protocol()
        assert p._qos(True) == 0

    def test_custom_qos_from_config(self):
        p = _make_protocol({"qos": 0})
        assert p._qos(False) == 0


# ---------------------------------------------------------------------------
# version.py module
# ---------------------------------------------------------------------------


def test_version_module_exposes_constants_and_string():
    from hivemind_mqtt_protocol import version as v
    assert isinstance(v.VERSION_MAJOR, int)
    assert isinstance(v.VERSION_MINOR, int)
    assert isinstance(v.VERSION_BUILD, int)
    assert isinstance(v.VERSION_ALPHA, int)
    assert isinstance(v.__version__, str)
    assert v.__version__.startswith(
        f"{v.VERSION_MAJOR}.{v.VERSION_MINOR}.{v.VERSION_BUILD}"
    )


# ---------------------------------------------------------------------------
# _cfg / config helpers
# ---------------------------------------------------------------------------


class TestConfig:
    def test_default_prefix_fallback(self):
        p = _make_protocol({"topic_prefix": "myhive"})
        assert p._prefix() == "myhive"

    def test_default_prefix(self):
        p = _make_protocol()
        assert p._prefix() == "hivemind"

    def test_custom_prefix(self):
        p = _make_protocol({"topic_prefix": "iot"})
        assert p._prefix() == "iot"

    def test_missing_key_returns_default(self):
        p = _make_protocol()
        assert p._cfg("nonexistent", 42) == 42

    def test_hash_topics_false_by_default(self):
        p = _make_protocol()
        assert p._cfg("hash_topics", False) is False


# ---------------------------------------------------------------------------
# _on_connect subscribes to the right wildcards
# ---------------------------------------------------------------------------


class TestOnConnect:
    def test_on_connect_subscribes_c2s_and_status(self):
        p = _make_protocol()
        mock_client = MagicMock(name="client")
        p._on_connect(mock_client, None, {}, 0)

        calls = [c[0][0] for c in mock_client.subscribe.call_args_list]
        assert p.in_wildcard() in calls
        assert p.status_wildcard() in calls

    def test_on_connect_failed_rc_skips_subscribe(self):
        p = _make_protocol()
        mock_client = MagicMock(name="client")
        p._on_connect(mock_client, None, {}, 1)
        mock_client.subscribe.assert_not_called()


# ---------------------------------------------------------------------------
# Password handshake path (line 211)
# ---------------------------------------------------------------------------


class TestPasswordHandshake:
    def test_user_with_password_sets_pswd_handshake(self):
        """A client with a password gets a password handshake on its connection."""
        p = _make_protocol()
        user = p.hm_protocol.db.get_client_by_api_key.return_value
        user.password = "correct horse battery staple satellite 2026"
        conn = p._build_client_connection("sat1")
        assert conn is not None
        assert conn.pswd_handshake is not None

    def test_user_without_password_no_pswd_handshake(self):
        p = _make_protocol()
        user = p.hm_protocol.db.get_client_by_api_key.return_value
        user.password = None
        conn = p._build_client_connection("sat1")
        assert conn is not None
        assert conn.pswd_handshake is None


# ---------------------------------------------------------------------------
# _on_message edge cases
# ---------------------------------------------------------------------------


class TestOnMessageEdgeCases:
    def _make_msg(self, topic: str, payload: bytes) -> MagicMock:
        m = MagicMock()
        m.topic = topic
        m.payload = payload
        return m

    def test_unknown_segment_ignored(self):
        """Topic segment that is neither 'in' nor 'status' → returns early (line 278)."""
        p = _make_protocol()
        msg = self._make_msg("hivemind/testhub/other/sat1", b"data")
        p._on_message(p._mqtt, None, msg)
        p.hm_protocol.handle_message.assert_not_called()

    def test_auth_fail_drops_frame(self):
        """Auth failure on unknown satellite drops frame (line 301)."""
        p = _make_protocol()
        p.hm_protocol.db.get_client_by_api_key.return_value = None
        msg = self._make_msg("hivemind/newsat/in", b"data")
        p._on_message(p._mqtt, None, msg)
        p.hm_protocol.handle_message.assert_not_called()

    def test_decode_error_drops_frame(self):
        """conn.decode() raises → logs warning and drops frame (lines 305-307)."""
        p = _make_protocol()
        p._build_client_connection("sat1")
        conn = p._peers["sat1"]
        conn.decode = MagicMock(side_effect=ValueError("bad frame"))
        p.hm_protocol.handle_message.reset_mock()

        msg = self._make_msg("hivemind/sat1/in", b"garbage")
        p._on_message(p._mqtt, None, msg)

        p.hm_protocol.handle_message.assert_not_called()

    def test_an_error_in_the_handler_drops_only_that_message(self):
        """The message of the next satellite is handled."""
        p = _make_protocol()
        p.hm_protocol.handle_message.side_effect = [RuntimeError("boom"), None]

        p._on_message(p._mqtt, None, self._make_msg("hivemind/sat1/in", b"data"))
        p._on_message(p._mqtt, None, self._make_msg("hivemind/sat2/in", b"data"))

        assert [c.args[1].key for c in
                p.hm_protocol.handle_message.call_args_list] == ["sat1", "sat2"]

    def test_an_error_while_a_satellite_connects_drops_only_that_message(self):
        p = _make_protocol()
        p.hm_protocol.db.sync.side_effect = [OSError("disk"), None]

        p._on_message(p._mqtt, None, self._make_msg("hivemind/sat1/in", b"data"))
        p._on_message(p._mqtt, None, self._make_msg("hivemind/sat2/in", b"data"))

        assert list(p._peers) == ["sat2"]

    def test_known_peer_last_seen_updated(self):
        """Inbound c2s from known peer updates _last_seen timestamp."""
        p = _make_protocol()
        p._build_client_connection("sat1")
        old_ts = p._last_seen["sat1"] - 100
        p._last_seen["sat1"] = old_ts

        msg = self._make_msg("hivemind/sat1/in", b"payload")
        p._on_message(p._mqtt, None, msg)

        assert p._last_seen["sat1"] > old_ts


# ---------------------------------------------------------------------------
# _on_disconnect
# ---------------------------------------------------------------------------


class TestOnDisconnect:
    def test_clean_disconnect_no_warning(self):
        """rc=0 clean disconnect — no warning logged (line 312)."""
        p = _make_protocol()
        # Should not raise.
        p._on_disconnect(p._mqtt, None, 0)

    def test_unexpected_disconnect_logs_warning(self):
        """rc!=0 → warning branch executed (lines 312-313)."""
        p = _make_protocol()
        # Should not raise; just exercises the warning log path.
        p._on_disconnect(p._mqtt, None, 1)


# ---------------------------------------------------------------------------
# _idle_sweep (lines 321-332)
# ---------------------------------------------------------------------------


class TestIdleSweepDirect:
    def test_idle_sweep_evicts_stale_peer(self):
        """One pass of _idle_sweep, then a stop."""
        p = _make_protocol()
        p._build_client_connection("sat1")
        # Make the peer appear stale.
        p._last_seen["sat1"] = time.monotonic() - 9999
        p.hm_protocol.handle_client_disconnected.reset_mock()

        p._stopping = MagicMock()
        p._stopping.wait.side_effect = [False, True]  # one pass, then the stop
        p._idle_sweep(300)

        assert "sat1" not in p._peers
        p.hm_protocol.handle_client_disconnected.assert_called_once()

    def test_idle_sweep_keeps_fresh_peer(self):
        """Fresh peer must NOT be evicted."""
        p = _make_protocol()
        p._build_client_connection("sat1")
        p._last_seen["sat1"] = time.monotonic()  # fresh
        p.hm_protocol.handle_client_disconnected.reset_mock()

        p._stopping = MagicMock()
        p._stopping.wait.side_effect = [False, True]  # one pass, then the stop
        p._idle_sweep(300)

        assert "sat1" in p._peers
        p.hm_protocol.handle_client_disconnected.assert_not_called()


# ---------------------------------------------------------------------------
# run() — mocked mqtt.Client so no live broker needed (lines 339-388)
# ---------------------------------------------------------------------------


class TestRun:
    def _make_mock_mqtt_client(self):
        """Return a MagicMock that mimics paho.mqtt.Client."""
        mc = MagicMock(name="mqtt.Client")
        mc.loop_forever = MagicMock(return_value=None)
        return mc

    def test_run_basic(self):
        """run() sets up the client and calls loop_forever."""
        p = _make_protocol({"broker_host": "127.0.0.1", "broker_port": 1883})
        mock_client_instance = self._make_mock_mqtt_client()

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            p.run()

        mock_client_instance.connect_async.assert_called_once_with(
            "127.0.0.1", 1883, keepalive=60
        )
        mock_client_instance.loop_forever.assert_called_once_with(
            retry_first_connection=True
        )
        mock_client_instance.reconnect_delay_set.assert_called_once_with(
            min_delay=1,
            max_delay=30,
        )

    def _client_id_for(self, config=None):
        """Run a protocol built from ``config`` and return it with its client id."""
        import paho.mqtt.client as paho_mqtt
        p = _make_protocol(config or {})
        with patch.object(paho_mqtt, "Client",
                          return_value=self._make_mock_mqtt_client()) as client_cls:
            p.run()
        return p, client_cls.call_args.kwargs["client_id"]

    def test_run_gives_each_replica_its_own_client_id(self):
        """Two listeners for one identity must not share a broker client id:
        the broker treats a shared id as one client reconnecting, so replicas
        kick each other off and loop on reconnects.

        What separates one replica from another is its own hostname, which is
        what ``client_id_suffix`` stands in for here. Building two protocols in
        one process does not make two replicas -- they would share a hostname,
        and so share an id, which is the case this test exists to forbid.
        """
        _, first = self._client_id_for({"client_id_suffix": "replica-a"})
        p, second = self._client_id_for({"client_id_suffix": "replica-b"})
        name = p.identity.name or "master"
        assert first != second
        assert all(i.startswith(f"hivemind-{name}-") for i in (first, second))

    def test_the_machine_hostname_stands_in_when_hostname_is_unset(self):
        """$HOSTNAME is a shell variable and systemd does not export it.
        Without a suffix, replicas on different machines shared one id."""
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("HOSTNAME", None)
            with patch("socket.gethostname", return_value="machine-a"):
                a = _make_protocol({"topic_namespace": "ns-1"})._broker_client_id()
            with patch("socket.gethostname", return_value="machine-b"):
                b = _make_protocol({"topic_namespace": "ns-1"})._broker_client_id()
        assert a != b
        assert a.startswith("hivemind-ns-1-")

    def test_run_keeps_one_replica_on_the_same_client_id(self):
        """And the same replica keeps its id across a restart.

        A random id also stops replicas colliding, but it changes every time the
        process starts: the broker keeps the old session, and a broker that
        authorises by client id stops matching its ACL entry. Derived from the
        hostname, the id survives the restart.
        """
        _, before = self._client_id_for({"client_id_suffix": "replica-a"})
        _, after = self._client_id_for({"client_id_suffix": "replica-a"})
        assert before == after

    def test_run_uses_configured_client_id(self):
        """run() hands an explicit client_id to paho unchanged."""
        p = _make_protocol({"client_id": "hm-fixed"})
        mock_client_instance = self._make_mock_mqtt_client()

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance) as client_cls:
            p.run()

        client_cls.assert_called_once_with(client_id="hm-fixed")

    def test_run_keeps_the_broker_password_out_of_the_log(self):
        """run() logs its configuration at debug level; the password must not
        be in it, and it must still reach the broker unchanged."""
        secret = "s3cret-broker-pw"
        p = _make_protocol({"broker_username": "hub", "broker_password": secret})
        client = self._make_mock_mqtt_client()
        logged = []

        import paho.mqtt.client as paho_mqtt

        import hivemind_mqtt_protocol as module

        def capture(msg, *args, **kwargs):
            logged.append(msg % args if args else str(msg))

        with patch.object(paho_mqtt, "Client", return_value=client), \
                patch.object(module.LOG, "debug", side_effect=capture):
            p.run()

        assert logged, "run() no longer logs its configuration"
        assert not any(secret in line for line in logged), logged
        client.username_pw_set.assert_called_once_with("hub", secret)

    def test_the_protocol_repr_does_not_carry_the_broker_password(self):
        """A host that logs the loaded protocol object prints its repr."""
        p = _make_protocol({"broker_password": "s3cret-broker-pw"})
        assert "s3cret-broker-pw" not in repr(p)

    def test_run_sets_callbacks(self):
        """run() installs on_connect, on_message, on_disconnect."""
        p = _make_protocol()
        mock_client_instance = self._make_mock_mqtt_client()

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            p.run()

        assert mock_client_instance.on_connect == p._on_connect
        assert mock_client_instance.on_message == p._on_message
        assert mock_client_instance.on_disconnect == p._on_disconnect

    def test_run_with_broker_auth(self):
        """run() calls username_pw_set when broker_username is set."""
        p = _make_protocol({"broker_username": "user", "broker_password": "pass"})
        mock_client_instance = self._make_mock_mqtt_client()

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            p.run()

        mock_client_instance.username_pw_set.assert_called_once_with("user", "pass")

    def test_run_without_broker_auth(self):
        """run() skips username_pw_set when broker_username not set."""
        p = _make_protocol()
        mock_client_instance = self._make_mock_mqtt_client()

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            p.run()

        mock_client_instance.username_pw_set.assert_not_called()

    def test_run_tls_enabled(self):
        """run() calls tls_set when tls=True."""
        p = _make_protocol({
            "tls": True,
            "tls_ca_certs": "/ca.pem",
            "tls_certfile": "/client.crt",
            "tls_keyfile": "/client.key",
        })
        mock_client_instance = self._make_mock_mqtt_client()

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            p.run()

        mock_client_instance.tls_set.assert_called_once_with(
            ca_certs="/ca.pem",
            certfile="/client.crt",
            keyfile="/client.key",
        )
        mock_client_instance.tls_insecure_set.assert_not_called()

    def test_run_tls_disabled(self):
        """run() does not call tls_set when tls=False (default)."""
        p = _make_protocol()
        mock_client_instance = self._make_mock_mqtt_client()

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            p.run()

        mock_client_instance.tls_set.assert_not_called()
        mock_client_instance.tls_insecure_set.assert_not_called()

    def test_run_tls_insecure_requires_explicit_opt_in(self):
        p = _make_protocol({"tls": True, "tls_insecure": True})
        mock_client_instance = self._make_mock_mqtt_client()

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            p.run()

        mock_client_instance.tls_insecure_set.assert_called_once_with(True)

    def test_on_connect_publishes_hub_online(self):
        """A successful CONNACK publishes retained hub presence."""
        p = _make_protocol({"api_key": "testkey"})
        mock_client_instance = self._make_mock_mqtt_client()
        p._on_connect(mock_client_instance, None, {}, 0)

        publish_calls = mock_client_instance.publish.call_args_list
        topics_published = [c[0][0] for c in publish_calls]
        payloads_published = [c[0][1] for c in publish_calls]
        assert any("/status" in t for t in topics_published)
        assert "online" in payloads_published

    def test_run_will_set_offline_lwt(self):
        """run() sets a LWT will_set with 'offline' payload."""
        p = _make_protocol({"api_key": "testkey"})
        mock_client_instance = self._make_mock_mqtt_client()

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            p.run()

        mock_client_instance.will_set.assert_called_once()
        args = mock_client_instance.will_set.call_args[0]
        assert "/status" in args[0]
        assert args[1] == "offline"

    def test_run_namespaced_will_is_authorized_by_the_topic_tree(self):
        """With topic_namespace, the last will is set on the namespaced status topic."""
        p = _make_protocol({"topic_prefix": "hm", "topic_namespace": "ns-1"})
        mock_client_instance = self._make_mock_mqtt_client()

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            p.run()

        mock_client_instance.will_set.assert_called_once_with(
            "hm/ns-1/status/testkey", "offline", qos=1, retain=True
        )

    def test_run_idle_sweep_thread_started(self):
        """run() starts the idle-sweep daemon thread when idle_timeout > 0."""
        p = _make_protocol({"idle_timeout": 60})
        mock_client_instance = self._make_mock_mqtt_client()
        threads_started = []

        orig_thread_start = threading.Thread.start

        def _patched_start(self_t):
            threads_started.append(self_t.name)
            orig_thread_start(self_t)

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            with patch.object(threading.Thread, "start", _patched_start):
                p.run()

        assert "mqtt-idle-sweep" in threads_started

    def test_run_no_idle_sweep_when_disabled(self):
        """run() does NOT start the idle-sweep thread when idle_timeout is 0
        (or any non-positive value)."""
        p = _make_protocol({"idle_timeout": 0})
        mock_client_instance = self._make_mock_mqtt_client()
        threads_started = []

        orig_thread_start = threading.Thread.start

        def _patched_start(self_t):
            threads_started.append(self_t.name)
            orig_thread_start(self_t)

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            with patch.object(threading.Thread, "start", _patched_start):
                p.run()

        assert "mqtt-idle-sweep" not in threads_started

    def test_run_default_broker_host_and_port(self):
        """run() defaults to localhost:1883 when not configured."""
        p = _make_protocol()
        mock_client_instance = self._make_mock_mqtt_client()

        import paho.mqtt.client as paho_mqtt
        with patch.object(paho_mqtt, "Client", return_value=mock_client_instance):
            p.run()

        mock_client_instance.connect_async.assert_called_once_with(
            "localhost", 1883, keepalive=60
        )

    def test_broker_callbacks_control_health_marker(self, tmp_path):
        marker = tmp_path / "mqtt-ready"
        p = _make_protocol({"health_file": str(marker)})
        mock_client_instance = self._make_mock_mqtt_client()

        p._on_connect(mock_client_instance, None, {}, 0)
        assert marker.read_text(encoding="utf-8") == "ready\n"

        p._on_disconnect(mock_client_instance, None, 1)
        assert not marker.exists()


class TestUnknownKeyLimit:
    """Frames of a key that the database does not hold."""

    @staticmethod
    def _frame(key="nobody"):
        msg = MagicMock()
        msg.topic = f"hivemind/{key}/in"
        msg.payload = b"{}"
        return msg

    @staticmethod
    def _protocol(monkeypatch):
        clock = [1000.0]
        monkeypatch.setattr(hivemind_mqtt_protocol.time, "monotonic",
                            lambda: clock[0])
        p = _make_protocol()
        p.hm_protocol.db.get_client_by_api_key.return_value = None
        return p, clock

    def test_one_read_and_one_log_line_for_each_window(self, monkeypatch):
        p, clock = self._protocol(monkeypatch)
        with patch.object(hivemind_mqtt_protocol.LOG, "error") as log:
            for _ in range(20):
                p._handle_mqtt_message(self._frame())
                clock[0] += 0.04  # 0.8 seconds in total
            assert p.hm_protocol.db.sync.call_count == 1
            assert p.hm_protocol.db.get_client_by_api_key.call_count == 1
            assert log.call_count == 1

            clock[0] += 0.3
            p._handle_mqtt_message(self._frame())

        assert p.hm_protocol.db.sync.call_count == 2
        assert log.call_count == 2

    def test_a_client_that_was_added_connects_after_the_window(self, monkeypatch):
        p, clock = self._protocol(monkeypatch)
        p._handle_mqtt_message(self._frame())
        user = MagicMock(client_id=1, password=None, allowed_types=[])
        user.name = "late"
        p.hm_protocol.db.get_client_by_api_key.return_value = user

        clock[0] += 1.0
        p._handle_mqtt_message(self._frame())

        assert "nobody" in p._peers

    def test_the_number_of_remembered_keys_has_a_bound(self, monkeypatch):
        monkeypatch.setattr(hivemind_mqtt_protocol, "_UNKNOWN_KEY_MAX", 3)
        p, _ = self._protocol(monkeypatch)

        for key in "abcde":
            p._handle_mqtt_message(self._frame(key))

        assert list(p._unknown_keys) == ["c", "d", "e"]
