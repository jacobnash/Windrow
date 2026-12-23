"""windrow.haystack_source is a second command handler on cmd/<site>/<instance>/# (a Haystack source bridge
started with --site-id): it verifies signed commands exactly as windrow.api does (windrow.command_auth). Needs
openhay, windrow.haystack_source's own dependency."""

import base64
import hashlib
import hmac
import json
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

pytest.importorskip("openhay")

from windrow.command_auth import Verifier
from windrow.haystack_source import HaystackSource

# as in test_command_auth.py, which imports windrow.api (bacpypes3): kept apart so this runs where openhay is
SITE, INST = "site-a", "w1"
TOPIC = f"cmd/{SITE}/{INST}/point-write"
KEY = "ck_00000001.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
OTHER_SITE_KEY = "ck_0000000b." + base64.urlsafe_b64encode(bytes(range(100, 132))).decode().rstrip("=")


def sign(key_text, cmd, ctr, ts=None, topic=TOPIC, site=SITE, inst=INST):
    kid, _, b64 = key_text.partition(".")
    key = base64.urlsafe_b64decode(b64 + "=" * (-len(b64) % 4))
    ts = int(time.time() * 1000) if ts is None else ts
    body = json.dumps(cmd, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    head = "\n".join(["baler-cmd-v1", topic, site, inst, cmd["action"], kid, str(ctr), str(ts)]) + "\n"
    return {**cmd, "sig": {"v": 1, "kid": kid, "ctr": ctr, "ts": ts,
                           "mac": hmac.new(key, head.encode() + body, hashlib.sha256).hexdigest()}}


def write(value=65, request_id="r-1"):
    return {"action": "point_write", "topic": "fbf/site-a/ahu-1/zone-sp", "value": value, "priority": 8,
            "request_id": request_id, "expires_at": time.time() + 60}


def _source(tmp_path, **kw):
    wrote, published = [], []
    src = HaystackSource(None, None, "station", site_id=SITE, instance_id=INST, **kw)
    src.write_point = lambda topic, value, prio, exp: wrote.append((topic, value, prio)) or {"value": value}
    client = SimpleNamespace(publish=lambda t, p, qos=0: published.append((t, json.loads(p))))

    def send(payload, topic=TOPIC):
        src.on_command(client, None, SimpleNamespace(topic=topic, payload=json.dumps(payload).encode()))
        return published[-1][1] if published else None
    return send, wrote, published


def test_a_haystack_source_refuses_an_unsigned_point_write_and_runs_a_signed_one(tmp_path):
    send, wrote, published = _source(tmp_path, verifier=Verifier(KEY, str(tmp_path / "c.json"), SITE, INST))
    assert send(write(99))["refused"] == "unsigned"
    signed = sign(KEY, write(65), 1)
    out = send(signed)
    assert out["ok"] is True and out["request_id"] == "r-1"
    assert send(signed)["refused"] == "replayed"
    assert send(sign(OTHER_SITE_KEY, write(98), 2))["refused"] == "bad_mac"
    assert wrote == [("fbf/site-a/ahu-1/zone-sp", 65, 8)]
    assert {t for t, _ in published} == {f"cmd/{SITE}/{INST}/result"}


def test_a_haystack_source_without_a_verifier_runs_nothing(tmp_path):
    send, wrote, _ = _source(tmp_path)
    assert send(sign(KEY, write(97), 3))["refused"] == "no_key"
    assert send(write(97))["refused"] == "no_key"
    assert wrote == []


def test_a_haystack_source_ignores_its_own_results(tmp_path):
    """Its answers come back on the topic it subscribes to: never treated as a command (and so never answered,
    which would loop)."""
    send, wrote, published = _source(tmp_path, verifier=Verifier(KEY, str(tmp_path / "c.json"), SITE, INST))
    send({"ok": False, "action": "point_write", "refused": "unsigned"}, topic=f"cmd/{SITE}/{INST}/result")
    assert published == [] and wrote == []


def test_a_haystack_source_takes_the_same_command_options():
    out = subprocess.run([sys.executable, "-m", "windrow.haystack_source", "--help"], capture_output=True, text=True,
                         check=True).stdout
    for opt in ("--command-key", "--command-state-file", "--command-max-age", "--command-max-skew",
                "--allow-unsigned-commands"):
        assert opt in out, opt
