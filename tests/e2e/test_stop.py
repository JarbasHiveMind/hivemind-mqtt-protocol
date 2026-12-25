"""``stop()`` ends ``run()`` and the idle sweep, and leaves the broker."""
import socket
import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import paho.mqtt.client as paho
import pytest

from hivemind_mqtt_protocol import HiveMindMqttProtocol

from .broker import FakeMqttBroker


def _protocol(**config):
    node = MagicMock()
    node.identity.name = "M0"
    node.db.get_client_by_api_key.return_value = SimpleNamespace(
        client_id=1, name="S", password=None, allowed_types=[], can_broadcast=False,
        can_propagate=False, can_escalate=False, is_admin=False)
    # the core ends with client.disconnect()
    node.handle_client_disconnected.side_effect = lambda client: client.disconnect()
    return HiveMindMqttProtocol(config=config, hm_protocol=node)


def _run(protocol):
    thread = threading.Thread(target=protocol.run, daemon=True)
    thread.start()
    return thread


def _wait_for(condition):
    deadline = time.monotonic() + 5
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def _sweeps():
    return {t for t in threading.enumerate() if t.name == "mqtt-idle-sweep"}


@pytest.fixture
def broker(monkeypatch):
    broker = FakeMqttBroker()
    monkeypatch.setattr(paho, "Client", broker.make_client)
    return broker


def _gone(protocol):
    return [c.args[0].key for c in
            protocol.hm_protocol.handle_client_disconnected.call_args_list]


def test_stop_ends_each_thread_and_tells_the_satellites(broker):
    others = _sweeps()
    protocol = _protocol(idle_timeout=300)
    thread = _run(protocol)
    _wait_for(lambda: broker._subs)
    assert len(_sweeps() - others) == 1
    for key in ("sat1", "sat2"):
        protocol._build_client_connection(key)

    protocol.stop()
    protocol.stop()

    thread.join(5)
    assert not thread.is_alive()
    _wait_for(lambda: _sweeps() <= others)
    assert _gone(protocol) == ["sat1", "sat2"]
    for name in ("sat1", "sat2", "M0"):
        assert broker._retained[f"hivemind/{name}/status"][0] == b"offline"
    assert broker.published.count(("hivemind/M0/status", b"offline", True)) == 1


def test_one_satellite_that_can_not_be_closed_does_not_hold_the_stop(broker):
    protocol = _protocol()
    thread = _run(protocol)
    _wait_for(lambda: broker._subs)
    protocol._build_client_connection("sat1").disconnect = MagicMock(side_effect=OSError)
    protocol._build_client_connection("sat2")

    protocol.stop()

    thread.join(5)
    assert not thread.is_alive()
    assert _gone(protocol) == ["sat2"]


def test_no_satellite_is_admitted_after_the_stop(broker):
    protocol = _protocol()
    thread = _run(protocol)
    _wait_for(lambda: broker._subs)
    protocol.stop()
    thread.join(5)

    message = SimpleNamespace(topic="hivemind/sat1/in", payload=b"{}")
    protocol._on_message(protocol._mqtt, None, message)

    protocol.hm_protocol.handle_new_client.assert_not_called()


def test_a_satellite_that_connects_during_the_stop_is_closed(broker):
    protocol = _protocol()
    thread = _run(protocol)
    _wait_for(lambda: broker._subs)
    close = protocol._close_peers

    def close_then_admit():
        protocol._close_peers = close
        protocol._build_client_connection("late")

    protocol._close_peers = close_then_admit
    protocol.stop()

    thread.join(5)
    assert _gone(protocol) == ["late"]


def test_run_returns_at_once_after_a_stop(broker):
    protocol = _protocol()
    protocol.stop()

    thread = _run(protocol)
    thread.join(5)

    assert not thread.is_alive()
    assert protocol._mqtt is None


def test_a_stop_while_run_sets_up_the_client(broker, monkeypatch):
    protocol = _protocol()
    client = broker.make_client()
    client.connect_async = lambda *args, **kwargs: protocol.stop()
    client.loop_forever = MagicMock()
    monkeypatch.setattr(paho, "Client", lambda **kwargs: client)

    protocol.run()

    client.loop_forever.assert_not_called()


def test_a_connection_that_opens_after_the_stop_is_closed():
    protocol = _protocol()
    protocol.stop()
    client = MagicMock()

    protocol._on_connect(client, None, {}, 0)

    client.disconnect.assert_called_once()
    client.subscribe.assert_not_called()


def test_stop_when_the_broker_does_not_answer():
    """With the real client, which tries to connect again and again."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))  # bound and not listening: refuses
        protocol = _protocol(broker_host="127.0.0.1", broker_port=s.getsockname()[1])
        thread = _run(protocol)
        _wait_for(lambda: protocol._mqtt is not None)
        time.sleep(0.5)
        assert thread.is_alive()

        protocol.stop()
        thread.join(5)

    assert not thread.is_alive()
