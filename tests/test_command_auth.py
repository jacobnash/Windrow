"""Signed commands (windrow.command_auth): the command channel runs only what Baler signed with this instance's
key, once, recently. Commands here are signed by a signer written in this file from the documented format
(Baler's baler.command_sign), and one test vector is shared with Baler's tests/test_single_signed_commands.py."""

import asyncio
import base64
import hashlib
import hmac
import json
import threading
import time
from types import SimpleNamespace

import pytest

from windrow.api import _make_on_command

SITE, INST = "site-a", "w1"
TOPIC = f"cmd/{SITE}/{INST}/point-write"
KEY = "ck_00000001.AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"  # key bytes 0..31
OTHER_SITE_KEY = "ck_0000000b." + base64.urlsafe_b64encode(bytes(range(100, 132))).decode().rstrip("=")
VECTOR_CMD = {"action": "point_write", "topic": "fbf/site-a/ahu-1/zone-sp", "value": 65, "priority": 8,
              "request_id": "r-1", "expires_at": 1797840060.5}
VECTOR_MAC = "16be11601cf6d997e4aa77936f0f4110c0bde5644aa40cfa7bd3de7c8d480355"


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


class FakeManager:
    def __init__(self):
        self.writes = []

    async def write_point(self, topic, value, priority, expires_at=None):
        self.writes.append((topic, value, priority))
        return {"topic": topic, "value": value, "present_value": value}


class FakeMqttClient:
    def __init__(self):
        self.published = []

    def publish(self, topic, payload, qos=0):
        self.published.append((topic, json.loads(payload)))


@pytest.fixture
def loop():
    lp = asyncio.new_event_loop()
    t = threading.Thread(target=lp.run_forever, daemon=True)
    t.start()
    yield lp
    lp.call_soon_threadsafe(lp.stop)
    t.join(timeout=2)


def verifier(tmp_path, key=KEY, **kw):
    from windrow.command_auth import Verifier

    return Verifier(key, str(tmp_path / "counter.json"), SITE, INST, **kw)


class Channel:
    def __init__(self, loop, ver):
        self.manager, self.client, self.verifier = FakeManager(), FakeMqttClient(), ver
        self.on = _make_on_command(self.manager, loop, SITE, INST, verifier=ver)

    def send(self, payload, topic=TOPIC):
        n = len(self.client.published)
        self.on(self.client, None, SimpleNamespace(topic=topic, payload=json.dumps(payload).encode()))
        got = self.client.published[n:]
        assert [t for t, _ in got] == [f"cmd/{SITE}/{INST}/result"]
        return got[0][1]


def test_the_mac_matches_the_vector_baler_signs():
    from windrow.command_auth import decode_key, mac

    kid, key = decode_key(KEY)
    assert mac(key, "cmd/site-a/w1/write", SITE, INST, "point_write", kid, 7, 1797840000123, VECTOR_CMD) == VECTOR_MAC
    assert sign(KEY, VECTOR_CMD, 7, 1797840000123, topic="cmd/site-a/w1/write")["sig"]["mac"] == VECTOR_MAC


def test_a_valid_signed_command_runs(loop, tmp_path):
    ch = Channel(loop, verifier(tmp_path))
    out = ch.send(sign(KEY, write(65), 1))
    assert out["ok"] is True, out
    assert ch.manager.writes == [("fbf/site-a/ahu-1/zone-sp", 65, 8)]
    assert ch.send(sign(KEY, write(66, "r-2"), 2))["ok"] is True
    assert len(ch.manager.writes) == 2


def test_an_unsigned_command_is_refused(loop, tmp_path):
    ch = Channel(loop, verifier(tmp_path))
    out = ch.send(write(50))
    assert out == {"ok": False, "error": "refused: unsigned (windrow.command_auth)", "refused": "unsigned",
                   "action": "point_write", "request_id": "r-1"}
    assert ch.manager.writes == []
    assert ch.verifier.refused["unsigned"] == 1


def test_a_replayed_command_is_refused_also_after_a_restart(loop, tmp_path):
    ch = Channel(loop, verifier(tmp_path))
    signed = sign(KEY, write(65), 5)
    assert ch.send(signed)["ok"] is True
    assert ch.send(signed)["refused"] == "replayed"
    assert ch.send(sign(KEY, write(64), 4))["refused"] == "replayed"  # a lower counter, freshly signed
    again = Channel(loop, verifier(tmp_path))  # restarted: the counter is on disk
    assert again.send(signed)["refused"] == "replayed"
    assert ch.manager.writes == [("fbf/site-a/ahu-1/zone-sp", 65, 8)] and again.manager.writes == []
    assert again.send(sign(KEY, write(63), 6))["ok"] is True
    assert ch.verifier.refused["replayed"] == 2 and again.verifier.refused["replayed"] == 1


def test_a_stale_or_future_command_is_refused(loop, tmp_path):
    ch = Channel(loop, verifier(tmp_path, max_age=60))
    now = int(time.time() * 1000)
    assert ch.send(sign(KEY, write(50), 1, ts=now - 120_000))["refused"] == "stale"
    assert ch.send(sign(KEY, write(50), 2, ts=now + 600_000))["refused"] == "stale"
    assert ch.manager.writes == []
    assert ch.send(sign(KEY, write(51), 3, ts=now - 5_000))["ok"] is True  # inside the window


def test_a_key_from_another_site_does_not_verify(loop, tmp_path):
    ch = Channel(loop, verifier(tmp_path))
    # signed by site-b's key, as if for site-a: wrong key
    assert ch.send(sign(OTHER_SITE_KEY, write(50), 1))["refused"] == "bad_mac"
    # signed with site-a's key for another instance or topic, then moved here: wrong topic/instance
    assert ch.send(sign(KEY, write(50), 2, topic="cmd/site-a/w2/point-write", inst="w2"))["refused"] == "bad_mac"
    assert ch.send(sign(KEY, write(50), 3, topic="cmd/site-b/w1/point-write", site="site-b"))["refused"] == "bad_mac"
    tampered = sign(KEY, write(50), 4)
    tampered["value"] = 99
    assert ch.send(tampered)["refused"] == "bad_mac"
    assert ch.manager.writes == [] and ch.verifier.refused["bad_mac"] == 4


def test_after_rotation_the_old_key_fails(loop, tmp_path):
    new = "ck_00000002." + base64.urlsafe_b64encode(bytes(range(32, 64))).decode().rstrip("=")
    ch = Channel(loop, verifier(tmp_path, key=new))
    assert ch.send(sign(KEY, write(50), 10))["refused"] == "bad_mac"
    assert ch.send(sign(new, write(51), 1))["ok"] is True  # the new key's counter starts afresh
    assert ch.manager.writes == [("fbf/site-a/ahu-1/zone-sp", 51, 8)]


def test_without_a_key_everything_is_refused_unless_unsigned_is_allowed(loop, tmp_path):
    ch = Channel(loop, verifier(tmp_path, key=None))
    assert ch.send(write(50))["refused"] == "no_key"
    assert ch.send(sign(KEY, write(50), 1))["refused"] == "no_key"
    assert ch.manager.writes == []
    open_ch = Channel(loop, verifier(tmp_path, key=None, allow_unsigned=True))
    assert open_ch.send(write(52))["ok"] is True


def test_a_refusal_is_logged_without_the_key(loop, tmp_path, capsys):
    ch = Channel(loop, verifier(tmp_path))
    ch.send(write(50))
    ch.send(sign(OTHER_SITE_KEY, write(50), 1))
    out = capsys.readouterr().out
    assert "command refused (unsigned)" in out and "command refused (bad_mac)" in out
    assert KEY.partition(".")[2] not in out and OTHER_SITE_KEY.partition(".")[2] not in out


def test_the_signature_is_not_passed_to_the_handler(loop, tmp_path):
    from windrow.api import command_body

    assert "sig" not in command_body("point_write", sign(KEY, write(50), 1))


def test_main_takes_the_key_from_the_environment(monkeypatch, tmp_path):
    """The key arrives with the broker password at enrolment (WINDROW_COMMAND_KEY), and unsigned commands are
    refused unless explicitly allowed."""
    import windrow.api as api

    seen = {}
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("WINDROW_COMMAND_KEY", KEY)
    monkeypatch.delenv("WINDROW_ALLOW_UNSIGNED_COMMANDS", raising=False)
    monkeypatch.setattr(api.tracing, "init_tracing", lambda name: None)
    monkeypatch.setattr(api.asyncio, "run", lambda coro: (seen.setdefault("args", coro.cr_frame.f_locals["args"]),
                                                          coro.close()))
    monkeypatch.setattr("sys.argv", ["windrow", "--site-id", SITE, "--instance-id", INST])
    api.main()
    args = seen["args"]
    assert args.command_key == KEY and args.allow_unsigned_commands is False
    assert args.command_state_file == "windrow-command-counter.json"
