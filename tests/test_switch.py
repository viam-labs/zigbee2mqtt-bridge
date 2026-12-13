import asyncio
import json
import threading
from datetime import datetime
from types import SimpleNamespace

import paho.mqtt.client as mqtt
import pytest
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.reasoncodes import ReasonCode
from viam.proto.app.robot import ComponentConfig
from viam.utils import dict_to_struct

from zigbee2mqtt_bridge import switch as switch_mod
from zigbee2mqtt_bridge.switch import OnOffSwitch

STATE_TOPIC = "zigbee2mqtt/mixer-plug"


def make_config(**attrs) -> ComponentConfig:
    base = {"mqtt_server": "mqtt://localhost", "device": "mixer-plug", "confirm_timeout_ms": 200}
    base.update(attrs)
    return ComponentConfig(name="mixer-power", attributes=dict_to_struct(base))


class FakeClient:
    """Stands in for paho; replies from a separate thread like paho's network loop does."""

    def __init__(self, callbacks, *, respond: bool = True) -> None:
        self.callbacks = callbacks
        self.respond = respond
        self.published: list[tuple[str, dict]] = []
        self.publish_rc = mqtt.MQTT_ERR_SUCCESS

    def connect(self) -> None:
        rc = ReasonCode(PacketTypes.CONNACK, "Success")
        self.callbacks["on_connect"](self, None, None, rc, None)

    def report(self, payload: dict | bytes, topic: str = STATE_TOPIC) -> None:
        raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        msg = SimpleNamespace(topic=topic, payload=raw)
        t = threading.Thread(target=self.callbacks["on_message"], args=(self, None, msg))
        t.start()
        t.join()

    def subscribe(self, topic, qos=0) -> None:
        pass

    def publish(self, topic, payload, qos=0):
        body = json.loads(payload)
        self.published.append((topic, body))
        if self.publish_rc == mqtt.MQTT_ERR_SUCCESS and self.respond:
            if topic.endswith("/set"):
                self.report({"state": body["state"], "power": 0})
            elif topic.endswith("/get"):
                self.report({"state": "OFF"})
        return SimpleNamespace(rc=self.publish_rc)

    def loop_stop(self) -> None:
        pass

    def disconnect(self) -> None:
        pass


@pytest.fixture
def make_switch(monkeypatch, tmp_path):
    clients: list[FakeClient] = []

    def build(*, respond: bool = True, connect: bool = True, **attrs):
        attrs.setdefault("state_path", str(tmp_path / "switch.json"))

        def fake_start_client(attrs_, **callbacks):
            client = FakeClient(callbacks, respond=respond)
            clients.append(client)
            return client

        monkeypatch.setattr(switch_mod, "start_client", fake_start_client)
        sw = OnOffSwitch.new(make_config(**attrs), {})
        if connect:
            clients[-1].connect()
        return sw, clients[-1]

    return build


async def settle() -> None:
    await asyncio.sleep(0)
    await asyncio.sleep(0)


async def test_set_position_publishes_and_waits_for_confirmation(make_switch):
    sw, client = make_switch()
    client.published.clear()

    await sw.set_position(1)
    await sw.set_position(0)

    assert client.published == [
        (f"{STATE_TOPIC}/set", {"state": "ON"}),
        (f"{STATE_TOPIC}/set", {"state": "OFF"}),
    ]
    assert await sw.get_position() == 0


async def test_set_position_times_out_when_device_silent(make_switch):
    sw, _ = make_switch(respond=False)

    with pytest.raises(TimeoutError, match="did not report state ON"):
        await sw.set_position(1)
    assert sw._waiters == []


async def test_set_position_ignores_other_states_while_waiting(make_switch):
    sw, client = make_switch(respond=False)

    task = asyncio.create_task(sw.set_position(1))
    await settle()
    client.report({"state": "OFF"})
    await settle()
    assert not task.done()
    client.report({"state": "ON"})
    await task


async def test_set_position_fails_fast_when_disconnected(make_switch):
    sw, client = make_switch(connect=False)

    with pytest.raises(ConnectionError, match="not connected"):
        await sw.set_position(1)
    assert client.published == []


async def test_set_position_surfaces_publish_errors(make_switch):
    sw, client = make_switch()
    client.publish_rc = mqtt.MQTT_ERR_NO_CONN

    with pytest.raises(ConnectionError, match="publish"):
        await sw.set_position(1)


@pytest.mark.parametrize("position", [-1, 2])
async def test_set_position_rejects_out_of_range(make_switch, position):
    sw, _ = make_switch()
    with pytest.raises(ValueError, match="0 \\(off\\) or 1 \\(on\\)"):
        await sw.set_position(position)


async def test_connect_requests_current_state(make_switch):
    sw, client = make_switch()
    await settle()

    assert client.published == [(f"{STATE_TOPIC}/get", {"state": ""})]
    assert await sw.get_position() == 0


async def test_get_position_tracks_unsolicited_reports(make_switch):
    sw, client = make_switch()
    client.report({"state": "ON", "power": 120.5})
    await settle()

    assert await sw.get_position() == 1


async def test_get_position_raises_when_state_unknown(make_switch):
    sw, _ = make_switch(respond=False)
    with pytest.raises(TimeoutError, match="did not report state any"):
        await sw.get_position()


async def test_ignores_other_topics_and_bad_payloads(make_switch):
    sw, client = make_switch(respond=False)
    client.report({"state": "ON"}, topic="zigbee2mqtt/other-plug")
    client.report(b"not json")
    client.report({"state": "TOGGLE"})
    client.report({"power": 3})
    await settle()

    assert sw._state is None


async def test_number_of_positions(make_switch):
    sw, _ = make_switch()
    assert await sw.get_number_of_positions() == (2, ["off", "on"])


@pytest.mark.parametrize(
    ("attrs", "match"),
    [
        ({"device": ""}, "`device` is required"),
        ({"device": "a/b"}, "`device` is required"),
        ({"mqtt_server": ""}, "`mqtt_server` is required"),
        ({"confirm_timeout_ms": 0}, "`confirm_timeout_ms`"),
        ({"topic_prefix": ""}, "`topic_prefix`"),
    ],
)
def test_validate_rejects_bad_config(attrs, match):
    with pytest.raises(ValueError, match=match):
        OnOffSwitch.validate(make_config(**attrs))


def test_validate_has_no_dependencies():
    assert OnOffSwitch.validate(make_config()) == ([], [])


def test_validate_rejects_malformed_seed_schedule():
    with pytest.raises(ValueError, match="`action`"):
        OnOffSwitch.validate(make_config(schedules=[{"time": "17:00", "action": "dim"}]))


# -- do_command: status / set ------------------------------------------


async def test_status_reports_kind_state_and_schedules(make_switch):
    sw, _ = make_switch()
    await settle()
    status = await sw.do_command({"command": "status"})
    assert status == {
        "kind": "switch",
        "mqtt_connected": True,
        "readings": {"state": "OFF"},
        "schedules": [],
    }


async def test_set_command_switches_and_returns_state(make_switch):
    sw, client = make_switch()
    client.published.clear()
    assert await sw.do_command({"command": "set", "on": True}) == {"ok": True, "state": "ON"}
    assert client.published == [(f"{STATE_TOPIC}/set", {"state": "ON"})]


async def test_set_command_rejects_non_bool(make_switch):
    sw, _ = make_switch()
    with pytest.raises(ValueError, match="`on` must be true or false"):
        await sw.do_command({"command": "set", "on": 1})


async def test_unknown_command(make_switch):
    sw, _ = make_switch()
    with pytest.raises(ValueError, match="Unknown command"):
        await sw.do_command({"command": "nope"})


# -- schedules ---------------------------------------------------------


def _row(**overrides) -> dict:
    return {"time": "17:00", "action": "on", "days_of_week": [], **overrides}


# A fixed past Monday, so "now" in tests is always after any real last_processed_at.
def _at(hh: int, mm: int) -> datetime:
    return datetime(2026, 1, 5, hh, mm).astimezone()


async def test_add_schedule_normalizes_and_persists(make_switch, tmp_path):
    sw, _ = make_switch()
    resp = await sw.do_command(
        {"command": "add_schedule", "schedule": _row(days_of_week=[4.0, 0.0])}
    )
    s = resp["schedule"]
    assert s["name"] == "On 17:00"
    assert s["days_of_week"] == [0, 4]
    assert s["enabled"] is True
    saved = json.loads((tmp_path / "switch.json").read_text())
    assert [r["id"] for r in saved["schedules"]] == [s["id"]]


async def test_add_schedule_rejects_bad_action(make_switch):
    sw, _ = make_switch()
    with pytest.raises(ValueError, match="`action`"):
        await sw.do_command({"command": "add_schedule", "schedule": _row(action="dim")})


async def test_modify_enable_delete_schedule(make_switch):
    sw, _ = make_switch()
    sid = (await sw.do_command({"command": "add_schedule", "schedule": _row()}))["schedule"]["id"]

    resp = await sw.do_command(
        {"command": "modify_schedule", "schedule": {"id": sid, "time": "23:30", "action": "off"}}
    )
    assert resp["schedule"]["time"] == "23:30"
    assert resp["schedule"]["action"] == "off"

    await sw.do_command({"command": "set_schedule_enabled", "id": sid, "enabled": False})
    assert (await sw.do_command({"command": "status"}))["schedules"][0]["enabled"] is False

    await sw.do_command({"command": "delete_schedule", "id": sid})
    assert (await sw.do_command({"command": "status"}))["schedules"] == []


async def test_seed_schedules_from_config(make_switch):
    sw, _ = make_switch(schedules=[_row(action="off", time="23:00")])
    schedules = (await sw.do_command({"command": "status"}))["schedules"]
    assert [(s["time"], s["action"]) for s in schedules] == [("23:00", "off")]


@pytest.mark.parametrize(("action", "state"), [("on", "ON"), ("off", "OFF")])
async def test_due_schedule_fires_once(make_switch, action, state):
    sw, client = make_switch()
    row = (await sw.do_command({"command": "add_schedule", "schedule": _row(action=action)}))[
        "schedule"
    ]
    client.published.clear()

    assert await sw._process_schedule(row, _at(17, 5)) is True
    assert client.published == [(f"{STATE_TOPIC}/set", {"state": state})]
    assert row["last_fired_at"]

    client.published.clear()
    assert await sw._process_schedule(row, _at(17, 6)) is False
    assert client.published == []


async def test_schedule_waits_for_time_and_day(make_switch):
    sw, client = make_switch()
    other_day = (_at(17, 5).weekday() + 1) % 7
    early = (await sw.do_command({"command": "add_schedule", "schedule": _row()}))["schedule"]
    wrong_day = (
        await sw.do_command({"command": "add_schedule", "schedule": _row(days_of_week=[other_day])})
    )["schedule"]
    client.published.clear()

    assert await sw._process_schedule(early, _at(16, 59)) is False
    assert await sw._process_schedule(wrong_day, _at(17, 5)) is False
    assert client.published == []


async def test_schedule_past_catch_up_window_is_skipped(make_switch):
    sw, client = make_switch()
    row = (await sw.do_command({"command": "add_schedule", "schedule": _row()}))["schedule"]
    client.published.clear()

    assert await sw._process_schedule(row, _at(18, 0)) is True
    assert client.published == []
    assert row["last_fired_at"] is None
    assert row["last_processed_at"]


async def test_disabled_schedule_never_fires(make_switch):
    sw, client = make_switch()
    row = (await sw.do_command({"command": "add_schedule", "schedule": _row(enabled=False)}))[
        "schedule"
    ]
    client.published.clear()
    assert await sw._process_schedule(row, _at(17, 5)) is False
    assert client.published == []
