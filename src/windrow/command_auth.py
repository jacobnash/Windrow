"""Signed commands (Baler's baler.command_sign, format v1): a command runs only if it verifies under the key
this instance holds, with a fresh counter and time.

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
- `no_key`: this instance was given no key (WINDROW_COMMAND_KEY) and unsigned commands aren't allowed;
- `bad_state`: the counter file couldn't be read (not JSON, not counters). It is moved aside as
  `<file>.corrupt-<unix time>` and logged; Windrow keeps running and refuses every command until an operator
  deletes the `.corrupt-*` file (no restart needed; counters then start again with the start-time floor below).

With no counter file at start (a first start, a new container, a wiped directory), a command signed before
this process started is refused as `replayed`: it may have run already, before the counters were lost.

A compromised key stays valid at the device until it is replaced or revoked there: Baler's rotation and
revocation only change what Baler signs with. At the device, restart Windrow with the new WINDROW_COMMAND_KEY
(the old key then fails as `bad_mac`), or with WINDROW_COMMAND_KEY=revoked to refuse everything (`no_key`).

The key reaches Windrow once, when it is enrolled: `<kid>.<base64url key>`, in WINDROW_COMMAND_KEY (or
--command-key) alongside its broker password. Logs name the reason, the topic, the action and the key id,
never the key.
"""

from __future__ import annotations

import base64
import fcntl
import hashlib
import hmac
import json
import os
import threading
import time

VERSION = 1
PREFIX = "baler-cmd-v1"
# a key value that means "no key": revoked at the device, without a replacement
REVOKED = ("revoked", "none", "-")
REASONS = ("unsigned", "bad_mac", "replayed", "stale", "no_key", "bad_state")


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
        self.kid, self._key = None, None
        if key and key.strip().lower() not in REVOKED:
            try:
                self.kid, self._key = decode_key(key)
            except ValueError as exc:  # refuse everything rather than crash-loop the device
                print(f"command key unreadable ({exc}): every command will be refused (no_key)")
        self.state_file, self.site, self.instance = state_file, site, instance
        self.max_age, self.max_skew, self.allow_unsigned, self.clock = max_age, max_skew, allow_unsigned, clock
        self.refused: dict[str, int] = dict.fromkeys(REASONS, 0)
        self._lock = threading.Lock()
        self._last: dict[str, int] = {}
        self.state_error: str | None = None  # a counter file was unreadable: refuse everything (fail closed)
        self._stuck: str | None = None  # bad_state that only fixing it and restarting clears
        self.floor_ms: int | None = None  # no counter file at start: nothing signed before now runs
        self._lock_fd: int | None = None
        if self._claim():  # only the process holding the lock reads (or sets aside) the counter file
            try:
                with open(state_file) as f:
                    got = json.load(f)
                if not isinstance(got, dict) or not all(type(v) is int for v in got.values()):
                    raise ValueError("not a map of key id to counter")  # handled just below
                self._last = {str(k): v for k, v in got.items()}
            except FileNotFoundError:
                self.floor_ms = int(self.clock() * 1000)
            except (OSError, ValueError) as exc:
                aside = f"{state_file}.corrupt-{int(self.clock())}"
                try:
                    os.replace(state_file, aside)
                    print(f"command counter file {state_file} unreadable ({exc}); set aside as {aside}. Every command "
                          f"is refused (bad_state) until an operator checks it and deletes {state_file}.corrupt-*")
                except OSError as move:
                    self._fail(f"{state_file} unreadable ({exc}) and could not be set aside ({move}): fix or remove it, "
                               "then restart")
                self.floor_ms = int(self.clock() * 1000)
        self._set_aside()
        if allow_unsigned:
            print(f"WARNING: --allow-unsigned-commands is ON: command signatures AND the corrupt-state quarantine "
                  f"are bypassed for unsigned commands; anyone who can publish on cmd/{site}/{instance}/# can write "
                  f"points")

    def status(self) -> dict:
        """What the status heartbeat carries: refusals by reason, and whether unsigned commands are let through.
        Never the key."""
        with self._lock:
            return {"commands_refused": dict(self.refused), "allowUnsigned": bool(self.allow_unsigned)}

    def _fail(self, why: str) -> None:
        """bad_state until fixed and restarted, logged; never an exception (that would crash-loop the device)."""
        self._stuck = self.state_error = why
        print(f"command counter: {why}. Every command is refused (bad_state)")

    def _claim(self) -> bool:
        """The counter file's directory exists (made if it can be), and this process alone uses the file: a second
        process on the same file (windrow.api and windrow.haystack_source, say) would accept each other's
        replays. Either problem: bad_state, logged."""
        directory = os.path.dirname(os.path.abspath(self.state_file))
        try:
            os.makedirs(directory, mode=0o700, exist_ok=True)
            fd = os.open(f"{self.state_file}.lock", os.O_RDWR | os.O_CREAT, 0o600)
        except OSError as exc:
            self._fail(f"can't use {self.state_file} ({exc})")
            return False
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            self._fail(f"{self.state_file} is in use by another process: give each one its own --command-state-file")
            return False
        self._lock_fd = fd
        return True

    def close(self) -> None:
        """Let go of the counter file (another Verifier may then use it)."""
        if self._lock_fd is not None:
            os.close(self._lock_fd)
            self._lock_fd = None

    def __del__(self):
        self.close()

    def _set_aside(self) -> bool:
        """A corrupt counter file set aside (now or before a restart) and not yet cleared by an operator, or a
        problem only a restart clears."""
        if self._stuck is not None:
            self.state_error = self._stuck
            return True
        directory, base = os.path.split(os.path.abspath(self.state_file))
        try:
            found = sorted(n for n in os.listdir(directory) if n.startswith(base + ".corrupt-"))
        except OSError as exc:
            self.state_error = f"can't list {directory} ({exc})"
            return True
        if found:
            self.state_error = f"corrupt counter file set aside: {', '.join(found)}"
        elif self.state_error is not None:  # cleared: counters start again, nothing signed before now runs
            self.state_error, self.floor_ms = None, int(self.clock() * 1000)
        return bool(found)

    @classmethod
    def from_args(cls, args, site: str, instance: str) -> Verifier:
        return cls(args.command_key, args.command_state_file, site, instance, max_age=args.command_max_age,
                   max_skew=args.command_max_skew, allow_unsigned=args.allow_unsigned_commands)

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
        if sig is None and self.allow_unsigned:
            return None
        if self.state_error is not None and self._set_aside():
            return "bad_state"
        if sig is None:
            return "no_key" if self._key is None else "unsigned"
        if self._key is None:  # a signature this Windrow can't check is refused, opt-out or not
            return "no_key"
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
        if self.floor_ms is not None and ts < self.floor_ms:
            return "replayed"  # signed before a start without counters: it may have run before them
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
        fd = os.open(os.path.dirname(os.path.abspath(self.state_file)), os.O_RDONLY)
        try:
            os.fsync(fd)  # the rename itself survives a power cut
        finally:
            os.close(fd)


def add_args(parser, state_file: str = "windrow-command-counter.json") -> None:
    """The command-signing options, the same for every Windrow process with a command channel."""
    parser.add_argument(
        "--command-key", default=os.environ.get("WINDROW_COMMAND_KEY"),
        help="the key Baler signs this instance's commands with, <kid>.<base64url key>, given at enrolment "
        "(windrow.command_auth). Prefer the WINDROW_COMMAND_KEY environment variable: arguments show in ps",
    )
    parser.add_argument("--command-state-file", default=state_file,
                        help="the highest command counter accepted, so a replay is refused across restarts")
    parser.add_argument("--command-max-age", type=float, default=60.0,
                        help="seconds a signed command stays valid (older ones are refused as stale)")
    parser.add_argument("--command-max-skew", type=float, default=30.0,
                        help="seconds a command's time may be ahead of this clock (further ahead: stale)")
    parser.add_argument(
        "--allow-unsigned-commands", action="store_true",
        default=os.environ.get("WINDROW_ALLOW_UNSIGNED_COMMANDS", "") in ("1", "true", "yes"),
        help="accept commands without a valid signature. Only for a sender that can't sign yet: anyone who "
        "can publish on the command topic can then write points",
    )
