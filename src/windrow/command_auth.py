"""Signed commands (Baler's baler.command_sign, format v1): only Baler, holding this instance's key, can
command it.

The broker's topic ACL is not enough on its own: an embedded broker has been seen to deliver a message its
ACL never checked (a client's last will on cmd/<site>/<instance>/write). So every message on
cmd/<site>/<instance>/... that is not our own result/status must carry a `sig`:

    "sig": {"v": 1, "kid": "ck_3f2a9c1d", "ctr": 41, "ts": 1797840000123, "mac": "<64 hex digits>"}

`mac` is HMAC-SHA256 under the key, in lower-case hex, of the UTF-8 bytes of these lines joined by "\\n":

    baler-cmd-v1
    <topic the command arrived on>
    <site>
    <instance>
    <action>
    <kid>
    <ctr>
    <ts>
    <the command without `sig`, as JSON: keys sorted, separators "," and ":", ASCII only>

A command is refused, and counted by reason, when it is:

- `unsigned`: no `sig`, or not version 1;
- `bad_mac`: a key id that isn't ours, or a MAC that doesn't match (compared in constant time);
- `replayed`: a counter not above the highest one accepted for that key (kept on disk across restarts);
- `stale`: signed more than `max_age` seconds ago, or more than `max_skew` seconds in the future;
- `no_key`: this instance was given no key (WINDROW_COMMAND_KEY) and unsigned commands aren't allowed.

The key reaches Windrow once, when it is enrolled: `<kid>.<base64url key>`, in WINDROW_COMMAND_KEY (or
--command-key) alongside its broker password. Logs name the reason, the topic, the action and the key id,
never the key.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import threading
import time

VERSION = 1
PREFIX = "baler-cmd-v1"
REASONS = ("unsigned", "bad_mac", "replayed", "stale", "no_key")


def decode_key(text: str) -> tuple[str, bytes]:
    kid, _, b64 = str(text).strip().partition(".")
    if not kid or not b64:
        raise ValueError("a command key is <kid>.<base64url key>")
    key = base64.urlsafe_b64decode(b64 + "=" * (-len(b64) % 4))
    if len(key) < 16:
        raise ValueError("a command key is at least 16 bytes")
    return kid, key


def body_bytes(command: dict) -> bytes:
    return json.dumps({k: v for k, v in command.items() if k != "sig"}, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False).encode()


def mac(key: bytes, topic: str, site: str, instance: str, action, kid: str, ctr: int, ts: int, command: dict) -> str:
    head = "\n".join([PREFIX, topic, site, instance, str(action), kid, str(int(ctr)), str(int(ts))]) + "\n"
    return hmac.new(key, head.encode() + body_bytes(command), hashlib.sha256).hexdigest()


class Verifier:
    """Checks each command for one instance. `key`: `<kid>.<base64url key>`, or None (every command refused,
    `no_key`, unless `allow_unsigned`). `state_file`: the highest counter accepted per key id."""

    def __init__(self, key: str | None, state_file: str, site: str, instance: str, max_age: float = 60.0,
                 max_skew: float = 30.0, allow_unsigned: bool = False, clock=time.time):
        self.kid, self._key = decode_key(key) if key else (None, None)
        self.state_file, self.site, self.instance = state_file, site, instance
        self.max_age, self.max_skew, self.allow_unsigned, self.clock = max_age, max_skew, allow_unsigned, clock
        self.refused: dict[str, int] = dict.fromkeys(REASONS, 0)
        self._lock = threading.Lock()
        self._last: dict[str, int] = {}
        if os.path.exists(state_file):
            with open(state_file) as f:
                self._last = {str(k): int(v) for k, v in json.load(f).items()}

    def check(self, topic: str, command: dict) -> str | None:
        """None when the command may run (its counter is then recorded); otherwise the reason it is refused."""
        reason = self._check(topic, command)
        if reason is not None:
            with self._lock:
                self.refused[reason] += 1
            sig = command.get("sig") if isinstance(command.get("sig"), dict) else {}
            print(f"command refused ({reason}) on {topic}: action {command.get('action')!r}, "
                  f"key id {sig.get('kid')!r}, counter {sig.get('ctr')!r}")
        return reason

    def _check(self, topic: str, command: dict) -> str | None:
        sig = command.get("sig")
        if sig is None:
            return None if self.allow_unsigned else ("no_key" if self._key is None else "unsigned")
        if self._key is None:
            return None if self.allow_unsigned else "no_key"
        if not isinstance(sig, dict) or sig.get("v") != VERSION:
            return "unsigned"
        kid, ctr, ts, got = sig.get("kid"), sig.get("ctr"), sig.get("ts"), sig.get("mac")
        if type(ctr) is not int or type(ts) is not int or not isinstance(got, str) or not isinstance(kid, str):
            return "bad_mac"
        try:
            want = mac(self._key, topic, self.site, self.instance, command.get("action"), self.kid, ctr, ts, command)
        except (TypeError, ValueError):  # a body JSON can't carry (NaN): it can't have been signed
            return "bad_mac"
        # the key id is checked after the MAC is computed, and both compared in constant time
        if not (hmac.compare_digest(got.encode(), want.encode()) & hmac.compare_digest(kid.encode(), self.kid.encode())):
            return "bad_mac"
        now_ms = self.clock() * 1000
        if ts < now_ms - self.max_age * 1000 or ts > now_ms + self.max_skew * 1000:
            return "stale"
        with self._lock:
            if ctr <= self._last.get(kid, 0):
                return "replayed"
            self._last[kid] = ctr
            self._save()
        return None

    def _save(self) -> None:
        """Before the command runs: a crash after it ran must not let it run again."""
        tmp = f"{self.state_file}.tmp"
        with open(tmp, "w") as f:
            json.dump(self._last, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self.state_file)
