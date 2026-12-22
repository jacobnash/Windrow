"""The mock device's simulation must not take over an operator's override: once the override is
relinquished, the point goes back to the controller's own value. (It used to set presentValue
every tick, which on a commandable object writes level 16 - so an override in force at a tick
became the mock's own value, and the read-back after a relinquish returned the override.)"""

import asyncio
import json
import socket
import subprocess
import sys
import time

import pytest
from bacpypes3.app import Application
from bacpypes3.argparse import SimpleArgumentParser
from bacpypes3.pdu import Address
from bacpypes3.primitivedata import Null, ObjectIdentifier

from windrow import mock_device

SPEC = [{"object_type": "analogValue", "instance": 1, "object_name": "zone-sp", "units": "degreesFahrenheit",
         "initial_value": 72.0, "behavior": "fixed"},
        {"object_type": "analogValue", "instance": 2, "object_name": "dat-sp", "units": "degreesFahrenheit",
         "initial_value": 55.0, "behavior": "setpoint"}]


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.mark.integration
def test_a_relinquished_override_goes_back_to_the_controllers_own_value(tmp_path):
    port = _free_udp_port()
    (tmp_path / "spec.json").write_text(json.dumps(SPEC))
    proc = subprocess.Popen([sys.executable, "-m", "windrow.mock_device", "--address", f"127.0.0.1/8:{port}",
                             "--instance", "3456", "--site-spec", str(tmp_path / "spec.json")])

    async def run():
        args = SimpleArgumentParser().parse_args(["--address", f"127.0.0.1/8:{_free_udp_port()}", "--instance", "999"])
        app = Application.from_args(args)
        dev = Address(f"127.0.0.1:{port}")
        out = {}
        try:
            await asyncio.sleep(0.5)
            for n, value in ((1, 65.0), (2, 50.0)):
                await app.write_property(dev, ObjectIdentifier(f"analog-value,{n}"), "present-value", value, priority=8)
            await asyncio.sleep(mock_device.INTERVAL * 2 + 1)  # simulation ticks while the overrides are in force
            for n in (1, 2):
                oid = ObjectIdentifier(f"analog-value,{n}")
                out[f"during {n}"] = float(await app.read_property(dev, oid, "present-value"))
                await app.write_property(dev, oid, "present-value", Null(()), priority=8)
                out[f"after {n}"] = float(await app.read_property(dev, oid, "present-value"))
            return out
        finally:
            app.close()

    try:
        time.sleep(2.5)
        got = asyncio.run(run())
    finally:
        proc.terminate()
        proc.wait(timeout=5)

    assert got["during 1"] == 65.0 and got["during 2"] == 50.0  # the overrides held through the ticks
    assert got["after 1"] == 72.0  # back to the fixed value, straight away (read back right after the relinquish)
    assert abs(got["after 2"] - 55.0) < 1.0, got  # back near its own drifting value, not the override's 50
