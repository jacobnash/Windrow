"""
_tag_points/_publish_equip_membership in isolation - no live BACnet device,
broker, or asyncio poll task needed, just a fake mqtt client recording
publish() calls (same style as test_connection_manager_publish_policy.py's
pure-function testing of should_publish).
"""

import json

from windrow.connection_manager import ConnectionManager


class FakeMqttClient:
    def __init__(self):
        self.published: list[tuple[str, str]] = []

    def is_connected(self):
        return True

    def publish(self, topic, payload, qos=0, retain=True):
        self.published.append((topic, payload))


def _manager(tmp_path) -> tuple[ConnectionManager, FakeMqttClient]:
    client = FakeMqttClient()
    manager = ConnectionManager(app=None, mqtt_client=client, state_file=str(tmp_path / "connections.json"))
    return manager, client


def test_tag_points_publishes_one_tags_message_per_point(tmp_path):
    manager, client = _manager(tmp_path)
    points = [
        {"object_identifier": "analog-value,1", "label": "zone-temp"},
        {"object_identifier": "binary-value,1", "label": "fan-status"},
    ]

    manager._tag_points("fbf/ahu-3", points)

    topics = {topic for topic, _ in client.published}
    assert topics == {"fbf/ahu-3/zone-temp/tags", "fbf/ahu-3/fan-status/tags"}

    payload = dict(client.published)["fbf/ahu-3/zone-temp/tags"]
    tags = json.loads(json.loads(payload)["value"])
    # bacnetObjectType: raw evidence from the identifier itself (Windrow#19)
    assert tags == {"zone": True, "air": True, "temp": True, "sensor": True, "bacnetObjectType": "analog-value", "dis": "zone-temp"}


def test_tag_points_publishes_empty_dict_for_no_match(tmp_path):
    manager, client = _manager(tmp_path)
    manager._tag_points("fbf/ahu-3", [{"object_identifier": "network-port,1", "label": "NetworkPort-1"}])

    payload = dict(client.published)["fbf/ahu-3/NetworkPort-1/tags"]
    tags = json.loads(json.loads(payload)["value"])
    assert tags == {"bacnetObjectType": "network-port", "dis": "NetworkPort-1"}  # no tagger match: the raw type and its name


def test_publish_equip_membership_lists_every_point_label(tmp_path):
    manager, client = _manager(tmp_path)
    points = [
        {"object_identifier": "analog-value,1", "label": "zone-temp"},
        {"object_identifier": "binary-value,1", "label": "fan-status"},
    ]

    manager._publish_equip_membership("fbf/ahu-3", points)

    assert len(client.published) == 1
    topic, payload = client.published[0]
    assert topic == "fbf/ahu-3/equip/tags"
    data = json.loads(json.loads(payload)["value"])
    assert data == {"tags": {}, "points": ["zone-temp", "fan-status"]}


def test_tag_points_carries_bacnet_units_as_haystack_unit(tmp_path):
    manager, client = _manager(tmp_path)
    manager._tag_points("fbf/ahu-3", [
        {"object_identifier": "analog-value,1", "label": "zone-temp", "units": "degreesFahrenheit"},
        {"object_identifier": "analog-value,2", "label": "mystery", "units": "noUnits"},
    ])
    published = dict(client.published)
    temp = json.loads(json.loads(published["fbf/ahu-3/zone-temp/tags"])["value"])
    assert temp["unit"] == "°F" and temp["temp"] is True
    assert "unit" not in json.loads(json.loads(published["fbf/ahu-3/mystery/tags"])["value"])


def test_an_explicit_unit_overrides_the_learned_units(tmp_path):
    """Baler#82: a device that reports no (or the wrong) units."""
    manager, client = _manager(tmp_path)
    manager._tag_points("fbf/p", [
        {"object_identifier": "analog-value,1", "label": "zone-temp", "unit": "°C", "units": "degrees-fahrenheit"},
        {"object_identifier": "analog-value,2", "label": "zone-humidity", "units": None, "unit": "%RH"},
    ])
    tags = {t: json.loads(json.loads(p)["value"]) for t, p in client.published}
    assert tags["fbf/p/zone-temp/tags"]["unit"] == "°C"
    assert tags["fbf/p/zone-humidity/tags"]["unit"] == "%RH"


def test_every_point_carries_a_display_name(tmp_path):
    """Baler shows a point by its `dis`; without one it shows the topic's
    tail. A label is often a slug of the object name, so the caller can
    give the name to show."""
    manager, client = _manager(tmp_path)
    manager._tag_points("fbf/p", [
        {"object_identifier": "analog-value,1", "label": "Zone_Air_Temp", "dis": "Zone Air Temp"},
        {"object_identifier": "analog-value,2", "label": "DA-T"},
    ])
    tags = {t: json.loads(json.loads(p)["value"]) for t, p in client.published}
    assert tags["fbf/p/Zone_Air_Temp/tags"]["dis"] == "Zone Air Temp"
    assert tags["fbf/p/DA-T/tags"]["dis"] == "DA-T"


def test_a_stored_point_keeps_its_explicit_unit_and_name():
    """validate_points used to drop `unit`, so Baler#82's override only
    lasted until the connection was saved."""
    from windrow.connection_manager import validate_points

    [point] = validate_points([{"object_identifier": "analog-value,1", "label": "t", "unit": "°C", "dis": "Lab temp"}])
    assert point["unit"] == "°C" and point["dis"] == "Lab temp"


def test_the_mock_hospital_provisions_points_with_units_and_names():
    from windrow.mock_hospital import generate_site

    spec, equipment = generate_site()
    by_instance = {(o["object_type"], o["instance"]): o for o in spec}
    points = [p for e in equipment for p in e["points"]]
    assert all(p["dis"] for p in points)
    with_units = [p for p in points if p.get("units")]
    assert len(with_units) == sum(1 for o in spec if o.get("units"))
    p = with_units[0]
    kind, inst = p["object_identifier"].split(",")
    obj = by_instance[("binaryValue" if kind == "binary-value" else "analogValue", int(inst))]
    assert p["units"] == obj["units"] and p["dis"] == obj["object_name"]


def test_a_learned_object_name_becomes_a_safe_topic_label():
    """Devices name objects "Zone Air Temp"; a topic with a space can't become Baler's point
    id (a URI), so every message from it was lost. The name goes in dis."""
    from windrow.discovery import topic_label

    assert topic_label("Zone Air Temp") == "Zone_Air_Temp"
    assert topic_label("AHU-1 DA-T #2 <calc>") == "AHU-1_DA-T_2_calc_"
    assert topic_label("zone-temp") == "zone-temp"


def test_a_label_that_cant_be_a_topic_is_refused():
    import pytest

    from windrow.connection_manager import validate_points

    for bad in ("Zone Air Temp", "a+b", "x#", "q\"t"):
        with pytest.raises(ValueError, match="is a topic segment"):
            validate_points([{"object_identifier": "analog-value,1", "label": bad}])
    assert validate_points([{"object_identifier": "analog-value,1", "label": "ahu/zone-temp"}])
