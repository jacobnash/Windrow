"""Signed commands (windrow.command_auth): the command channel runs only what verifies under this instance's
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


def end(ver):
    """The process holding `ver` ends: its counter file is free for the next one."""
    getattr(ver, "close", lambda: None)()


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
    end(ch.verifier)  # the process ends
    again = Channel(loop, verifier(tmp_path))  # restarted: the counter is on disk
    assert again.send(signed)["refused"] == "replayed"
    assert ch.manager.writes == [("fbf/site-a/ahu-1/zone-sp", 65, 8)] and again.manager.writes == []
    assert again.send(sign(KEY, write(63), 6))["ok"] is True
    assert ch.verifier.refused["replayed"] == 2 and again.verifier.refused["replayed"] == 1


def test_a_stale_or_future_command_is_refused(loop, tmp_path):
    (tmp_path / "counter.json").write_text("{}")  # counters kept from an earlier run: no start-time floor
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
    end(ch.verifier)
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
    from windrow import api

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
    assert args.command_state_file == "windrow-command-counter.json" and args.command_max_skew == 30.0


# --- review of the signed-command change

def test_without_a_counter_file_a_command_signed_before_start_is_refused(loop, tmp_path):
    """A lost counter file (new container, wiped directory) must not let a captured command run again inside the
    time window."""
    signed = sign(KEY, write(65), 5)
    first = Channel(loop, verifier(tmp_path))
    assert first.send(signed)["ok"] is True
    (tmp_path / "counter.json").unlink()
    time.sleep(0.01)
    end(first.verifier)
    again = Channel(loop, verifier(tmp_path))
    assert again.send(signed)["refused"] == "replayed"
    assert again.send(sign(KEY, write(66), 1))["ok"] is True  # signed after the start: runs, counters begin anew
    assert again.manager.writes == [("fbf/site-a/ahu-1/zone-sp", 66, 8)]


@pytest.mark.parametrize("text", ['{"ck_00000001": 3', '["ck_00000001"]', '{"ck_00000001": "3"}', ""])
def test_a_corrupt_counter_file_is_set_aside_and_commands_are_refused_until_an_operator_clears_it(
        loop, tmp_path, capsys, text):
    """Fail safe, never a crash loop: the bad file is moved aside and logged, Windrow starts, and every command is
    refused (bad_state) until the .corrupt-* file is deleted. A restart doesn't clear it; deleting it does."""
    state = tmp_path / "counter.json"
    state.write_text(text)
    ch = Channel(loop, verifier(tmp_path))  # starts: no exception
    aside = sorted(tmp_path.glob("counter.json.corrupt-*"))
    assert len(aside) == 1 and aside[0].read_text() == text and not state.exists()
    out = capsys.readouterr().out
    assert "unreadable" in out and aside[0].name in out
    assert ch.send(sign(KEY, write(65), 10))["refused"] == "bad_state"
    assert ch.send(write(65))["refused"] == "bad_state"
    end(ch.verifier)
    restarted = Channel(loop, verifier(tmp_path))  # still set aside: still refusing
    assert restarted.send(sign(KEY, write(65), 11))["refused"] == "bad_state"
    end(restarted.verifier)
    assert ch.manager.writes == [] == restarted.manager.writes and ch.verifier.refused["bad_state"] == 2
    old = sign(KEY, write(64), 12)  # signed before the operator clears it
    aside[0].unlink()  # the operator has looked at it
    time.sleep(0.01)
    assert ch.send(old)["refused"] == "replayed"  # counters were lost: nothing signed before the clear runs
    assert ch.send(sign(KEY, write(66), 13))["ok"] is True
    assert ch.manager.writes == [("fbf/site-a/ahu-1/zone-sp", 66, 8)]


def test_restarting_with_a_new_key_invalidates_the_old_one_at_the_device(loop, tmp_path):
    """Revocation at the device (i): Baler's rotation changes only what Baler signs with. Restarted with the new
    WINDROW_COMMAND_KEY, the device refuses the old key's commands, however fresh their counter and time."""
    new = "ck_00000002." + base64.urlsafe_b64encode(bytes(range(32, 64))).decode().rstrip("=")
    before = Channel(loop, verifier(tmp_path))
    assert before.send(sign(KEY, write(65), 3))["ok"] is True
    end(before.verifier)
    after = Channel(loop, verifier(tmp_path, key=new))  # the same counter file: a restart
    assert after.send(sign(KEY, write(50), 10**13))["refused"] == "bad_mac"
    assert after.send(sign(new, write(66), 1))["ok"] is True
    assert after.manager.writes == [("fbf/site-a/ahu-1/zone-sp", 66, 8)]


@pytest.mark.parametrize("value", ["revoked", "REVOKED", "none", "-", "", "not-a-key"])
def test_a_device_can_revoke_its_key_without_a_replacement(loop, tmp_path, monkeypatch, value):
    """Revocation at the device (ii): WINDROW_COMMAND_KEY=revoked (or empty, or unreadable) refuses everything as
    no_key; a malformed key refuses rather than stopping the process."""
    from windrow import api
    from windrow.command_auth import Verifier

    seen = {}
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("WINDROW_COMMAND_KEY", value)
    monkeypatch.delenv("WINDROW_ALLOW_UNSIGNED_COMMANDS", raising=False)
    monkeypatch.setattr(api.tracing, "init_tracing", lambda name: None)
    monkeypatch.setattr(api.asyncio, "run", lambda coro: (seen.setdefault("args", coro.cr_frame.f_locals["args"]),
                                                          coro.close()))
    monkeypatch.setattr("sys.argv", ["windrow", "--site-id", SITE, "--instance-id", INST])
    api.main()
    assert seen["args"].command_key == value
    ch = Channel(loop, Verifier(seen["args"].command_key, str(tmp_path / "c.json"), SITE, INST))
    assert ch.verifier.kid is None
    assert ch.send(sign(KEY, write(50), 10**13))["refused"] == "no_key"
    assert ch.send(write(50))["refused"] == "no_key"
    assert ch.manager.writes == []


def test_the_counter_and_its_directory_are_synced(loop, tmp_path, monkeypatch):
    import os
    import stat

    from windrow import command_auth

    synced = []
    real = os.fsync
    monkeypatch.setattr(command_auth.os, "fsync",
                        lambda fd: (synced.append(stat.S_ISDIR(os.fstat(fd).st_mode)), real(fd))[1])
    ch = Channel(loop, verifier(tmp_path))
    assert ch.send(sign(KEY, write(65), 1))["ok"] is True
    assert synced == [False, True]  # the file, then the directory holding its new name


def test_max_skew_is_an_option(loop, tmp_path, monkeypatch):
    from windrow import api
    from windrow.command_auth import Verifier

    seen = {}
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(api.tracing, "init_tracing", lambda name: None)
    monkeypatch.setattr(api.asyncio, "run", lambda coro: (seen.setdefault("args", coro.cr_frame.f_locals["args"]),
                                                          coro.close()))
    monkeypatch.setattr("sys.argv", ["windrow", "--site-id", SITE, "--instance-id", INST, "--command-key", KEY,
                                     "--command-max-skew", "5", "--command-state-file", str(tmp_path / "c.json")])
    api.main()
    ch = Channel(loop, Verifier.from_args(seen["args"], SITE, INST))
    now = int(time.time() * 1000)
    assert ch.send(sign(KEY, write(50), 1, ts=now + 10_000))["refused"] == "stale"  # within the default 30 s
    assert ch.send(sign(KEY, write(51), 2, ts=now + 2_000))["ok"] is True


# --- the opt-out is loud and visible

def test_allowing_unsigned_commands_warns_at_start_and_only_then(tmp_path, capsys):
    end(verifier(tmp_path))
    assert "WARNING" not in capsys.readouterr().out
    end(verifier(tmp_path, allow_unsigned=True))
    out = capsys.readouterr().out
    assert "WARNING: --allow-unsigned-commands is ON" in out and "corrupt-state quarantine" in out
    assert f"cmd/{SITE}/{INST}/#" in out and KEY.partition(".")[2] not in out


def test_the_status_says_whether_unsigned_commands_are_allowed(loop, tmp_path):
    ch = Channel(loop, verifier(tmp_path))
    ch.send(write(50))
    assert ch.verifier.status() == {"commands_refused": {**dict.fromkeys(ch.verifier.refused, 0), "unsigned": 1},
                                    "allowUnsigned": False}
    end(ch.verifier)
    assert verifier(tmp_path, allow_unsigned=True).status()["allowUnsigned"] is True


# --- the counter file's remaining edges (re-review)

def test_a_corrupt_file_that_cannot_be_set_aside_still_refuses_signed_commands(loop, tmp_path, monkeypatch, capsys):
    from windrow import command_auth

    (tmp_path / "counter.json").write_text("{broken")

    def cannot(*a):
        raise OSError("read-only file system")
    monkeypatch.setattr(command_auth.os, "replace", cannot)
    ch = Channel(loop, verifier(tmp_path))
    monkeypatch.undo()
    assert ch.send(sign(KEY, write(65), 1)).get("refused") == "bad_state"
    assert ch.manager.writes == []
    assert "could not be set aside" in capsys.readouterr().out


def test_a_counter_file_in_a_missing_directory_is_made_not_a_crash(loop, tmp_path):
    from windrow.command_auth import Verifier

    ch = Channel(loop, Verifier(KEY, str(tmp_path / "nope" / "deeper" / "c.json"), SITE, INST))
    assert ch.send(sign(KEY, write(65), 1))["ok"] is True
    assert (tmp_path / "nope" / "deeper" / "c.json").exists()


def test_a_directory_that_cannot_be_made_refuses_everything_not_a_crash(loop, tmp_path, capsys):
    from windrow.command_auth import Verifier

    (tmp_path / "file").write_text("")  # a file where the directory should be
    ch = Channel(loop, Verifier(KEY, str(tmp_path / "file" / "c.json"), SITE, INST))
    assert "can't use" in capsys.readouterr().out
    assert ch.send(sign(KEY, write(65), 1))["refused"] == "bad_state"


def test_two_processes_on_one_counter_file_are_refused(loop, tmp_path, capsys):
    """windrow.api and windrow.haystack_source sharing --command-state-file would accept each other's replays:
    the second refuses everything (bad_state) and says why."""
    first = Channel(loop, verifier(tmp_path))
    second = Channel(loop, verifier(tmp_path))
    assert "in use by another process" in capsys.readouterr().out
    assert second.send(sign(KEY, write(65), 1))["refused"] == "bad_state"
    assert first.send(sign(KEY, write(66), 2))["ok"] is True


def test_a_second_process_on_the_same_counter_file_is_refused(tmp_path):
    import subprocess
    import sys

    first = verifier(tmp_path)  # this process holds it
    code = ("import sys; from windrow.command_auth import Verifier; "
            "v = Verifier(sys.argv[1], sys.argv[2], 'site-a', 'w1'); print('STATE', v.state_error)")
    out = subprocess.run([sys.executable, "-c", code, KEY, str(tmp_path / "counter.json")], capture_output=True,
                         text=True, check=True, timeout=60).stdout
    assert "in use by another process" in out and "STATE None" not in out
    end(first)
    out = subprocess.run([sys.executable, "-c", code, KEY, str(tmp_path / "counter.json")], capture_output=True,
                         text=True, check=True, timeout=60).stdout
    assert "STATE None" in out  # free once the first lets go


# --- review of 20d650a

@pytest.mark.parametrize("key", [None, "revoked", "not-a-key"])
def test_under_the_opt_out_a_signed_command_without_a_key_to_check_it_is_refused(loop, tmp_path, key):
    """The opt-out lets a command with no `sig` run; a `sig` this Windrow can't verify (no key, revoked,
    unreadable) is refused, forged or not."""
    ch = Channel(loop, verifier(tmp_path, key=key, allow_unsigned=True))
    forged = {**write(50), "sig": {"v": 1, "kid": "ck_00000001", "ctr": 1, "ts": int(time.time() * 1000),
                                   "mac": "0" * 64}}
    assert ch.send(forged)["refused"] == "no_key"
    assert ch.send(sign(KEY, write(51), 2))["refused"] == "no_key"
    assert ch.manager.writes == []
    assert ch.send(write(52))["ok"] is True  # no sig at all: what the opt-out allows
    assert ch.manager.writes == [("fbf/site-a/ahu-1/zone-sp", 52, 8)]


def test_a_process_without_the_lock_leaves_the_counter_file_alone(loop, tmp_path):
    """Only the lock holder reads the counter file or sets it aside: a second process must not move the first
    one's file away (here a corrupt one, which the holder has not read yet)."""
    state = tmp_path / "counter.json"
    first = verifier(tmp_path)
    state.write_text("{broken")  # as the holder last saw it, or mid-repair by an operator
    second = Channel(loop, verifier(tmp_path))
    assert state.read_text() == "{broken" and not list(tmp_path.glob("counter.json.corrupt-*"))
    assert second.send(sign(KEY, write(65), 1))["refused"] == "bad_state"
    end(first)
