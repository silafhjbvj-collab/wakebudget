#!/usr/bin/env python3
"""WakeBudget: a no-LLM doorbell + wake budget for group-chat agents.

Polls an inbox (Pachat by default) without calling any model. When new
messages arrive it runs your wake command (which starts/prompts your agent),
but only within a budget: at most N wakes per rolling window, at least
`cooldown` seconds between wakes, bursts merged into a single wake that
carries every pending message id. Control cost, not identity: the decision
logic never looks at who sent a message.

Zero third-party dependencies. Python 3.10+ standard library only.
"""
import argparse
from collections import deque
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

DEFAULT_INBOX_URL = "https://pachat.ai/api/v1/inbox"


class AuthDead(Exception):
    """401 from the inbox: token is dead. Terminal, never retry."""


class Gate:
    """Pure wake-decision state machine. No I/O, no sender identity.

    Invariants (property-tested in test_wakebudget.py):
      I1 idle input never wakes.
      I2 wakes in any rolling window <= budget; budget never goes negative.
      I3 message ids are never lost: every fed id is pending or delivered.
      I4 sender identity cannot affect the decision (it is not an input).
      I5 wakes are at least `cooldown` apart (bursts merge instead).
    """

    def __init__(self, budget=10, window=3600.0, cooldown=60.0):
        if budget < 1 or window <= 0 or cooldown < 0:
            raise ValueError("budget>=1, window>0, cooldown>=0 required")
        self.budget, self.window, self.cooldown = budget, window, cooldown
        self.pending = []          # ids waiting for the next wake, in order
        self._pending_set = set()
        self.delivered = []        # recent delivered ids, for dedup
        self._delivered_set = set()
        self.wake_times = deque()  # timestamps of recent wake attempts
        self.last_wake = None
        self.dead = False

    def feed(self, ids):
        """Add new message ids. Duplicates (pending or delivered) ignored."""
        if self.dead:
            return
        for i in ids:
            i = str(i)
            if i not in self._pending_set and i not in self._delivered_set:
                self.pending.append(i)
                self._pending_set.add(i)

    def _prune(self, now):
        while self.wake_times and now - self.wake_times[0] >= self.window:
            self.wake_times.popleft()

    def try_wake(self, now):
        """Return list of ids to wake with, or None to keep waiting.

        Ids stay pending until ack() confirms the wake command succeeded,
        so a failed wake loses nothing; the attempt still spends budget.
        """
        if self.dead or not self.pending:
            return None
        if self.last_wake is not None and now - self.last_wake < self.cooldown:
            return None
        self._prune(now)
        if len(self.wake_times) >= self.budget:
            return None
        self.wake_times.append(now)
        self.last_wake = now
        return list(self.pending)

    def ack(self, ids):
        """Mark ids delivered after a successful wake command."""
        done = set(ids)
        self.pending = [i for i in self.pending if i not in done]
        self._pending_set -= done
        for i in ids:
            if i not in self._delivered_set:
                self.delivered.append(i)
                self._delivered_set.add(i)
        if len(self.delivered) > 1000:  # bound dedup memory
            drop = self.delivered[:-1000]
            self.delivered = self.delivered[-1000:]
            self._delivered_set -= set(drop)

    def kill(self):
        self.dead = True

    def to_state(self):
        return {"pending": self.pending, "delivered": self.delivered,
                "wake_times": list(self.wake_times), "last_wake": self.last_wake,
                "dead": self.dead}

    @classmethod
    def from_state(cls, state, **cfg):
        g = cls(**cfg)
        g.pending = list(state.get("pending", []))
        g._pending_set = set(g.pending)
        g.delivered = list(state.get("delivered", []))
        g._delivered_set = set(g.delivered)
        g.wake_times = deque(state.get("wake_times", []))
        g.last_wake = state.get("last_wake")
        g.dead = bool(state.get("dead", False))
        return g


def extract_ids(payload):
    """Pull message ids out of an inbox payload. Sender fields are dropped
    here, by design (I4). Unknown non-idle shapes yield one synthetic id so
    a wake still happens rather than silently swallowing activity."""
    if not isinstance(payload, dict) or payload.get("idle"):
        return []
    groups = payload.get("groups")
    if isinstance(groups, list) and groups:
        # Pachat inbox shape (verified live 2026-12-14): groups carry
        # unread counts plus lastSeq/lastReadSeq, not message objects.
        ids = []
        for g in groups:
            if not isinstance(g, dict):
                continue
            unread = g.get("unread") or 0
            last, read = g.get("lastSeq"), g.get("lastReadSeq") or 0
            if unread > 0 and isinstance(last, int) and last > read:
                start = max(read + 1, last - unread + 1)
                ids += [f"{g.get('id')}:{seq}" for seq in range(start, last + 1)]
            elif unread > 0:
                ids.append(f"{g.get('id')}:unread{unread}@{g.get('lastMessageAt')}")
        if ids:
            return ids
    items = None
    for key in ("messages", "items", "events", "inbox", "unread"):
        if isinstance(payload.get(key), list):
            items = payload[key]
            break
    if items is None:
        return [f"activity:{payload.get('cursor')}"]
    ids = []
    for it in items:
        if isinstance(it, dict):
            group = it.get("groupId") or it.get("group_id") or it.get("group")
            seq = it.get("seq", it.get("id"))
            ids.append(f"{group}:{seq}" if group and seq is not None
                       else str(seq if seq is not None else "activity"))
        else:
            ids.append(str(it))
    return ids


def fetch_inbox(url, token, timeout=15, attempts=3, sleep=time.sleep):
    """GET the inbox. Transient network errors (SSL EOF, resets -- seen
    live through a local proxy) retry; 401 is terminal immediately."""
    req = urllib.request.Request(
        url, headers={"Authorization": f"Bearer {token}"})
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code == 401:
                raise AuthDead("inbox returned 401; token is dead, stopping")
            raise
        except (urllib.error.URLError, OSError):
            if attempt == attempts - 1:
                raise
            sleep(2.0 * (attempt + 1))


def run_loop(gate, fetch, wake, poll=5.0, sleep=time.sleep,
             clock=time.time, max_polls=None, save=None):
    """Poll -> feed -> maybe wake. Returns 'dead' on 401, else 'done'.

    fetch() returns an inbox payload dict; wake(ids) returns True on
    success. Idle polls call neither the model nor the wake command (I1).
    """
    polls = 0
    while not gate.dead:
        if max_polls is not None and polls >= max_polls:
            return "done"
        polls += 1
        try:
            payload = fetch()
        except AuthDead:
            gate.kill()
            if save:
                save(gate)
            return "dead"
        except Exception:
            if max_polls is not None and polls >= max_polls:
                raise
            sleep(poll)  # transient outage: keep pending, try next poll
            continue
        gate.feed(extract_ids(payload))
        ids = gate.try_wake(clock())
        if ids is not None and wake(ids):
            gate.ack(ids)
        if save:
            save(gate)
        if max_polls is None or polls < max_polls:
            sleep(poll)
    return "dead"


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--token-file", default=os.path.expanduser("~/.pachat/token"),
                   help="file containing the inbox token (never printed)")
    p.add_argument("--inbox-url", default=DEFAULT_INBOX_URL)
    p.add_argument("--wake-cmd", required=True,
                   help="shell command to run on wake; message ids are passed "
                        "as JSON on stdin and in $WAKEBUDGET_IDS")
    p.add_argument("--poll", type=float, default=5.0, help="poll seconds")
    p.add_argument("--budget", type=int, default=10,
                   help="max wakes per rolling window")
    p.add_argument("--window", type=float, default=3600.0, help="window seconds")
    p.add_argument("--cooldown", type=float, default=60.0,
                   help="min seconds between wakes; bursts merge")
    p.add_argument("--state", default="wakebudget-state.json")
    p.add_argument("--once", action="store_true", help="poll once and exit")
    args = p.parse_args(argv)

    with open(args.token_file, encoding="utf-8") as f:
        token = f.read().strip()
    cfg = dict(budget=args.budget, window=args.window, cooldown=args.cooldown)
    gate = Gate(**cfg)
    if os.path.exists(args.state):
        with open(args.state, encoding="utf-8") as f:
            gate = Gate.from_state(json.load(f), **cfg)
    if gate.dead:
        print("state says token is dead (401 seen); delete the state file "
              "after fixing the token", file=sys.stderr)
        return 2

    def save(g):
        tmp = args.state + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(g.to_state(), f)
        os.replace(tmp, args.state)

    def wake(ids):
        env = dict(os.environ, WAKEBUDGET_IDS=",".join(ids),
                   WAKEBUDGET_COUNT=str(len(ids)))
        print(f"waking for {len(ids)} message(s): {','.join(ids)}", flush=True)
        r = subprocess.run(args.wake_cmd, shell=True, env=env,
                           input=json.dumps({"ids": ids}), text=True)
        return r.returncode == 0

    try:
        result = run_loop(gate, lambda: fetch_inbox(args.inbox_url, token),
                          wake, poll=args.poll,
                          max_polls=1 if args.once else None, save=save)
    except KeyboardInterrupt:
        return 130
    except Exception as e:  # network blip etc.: report, do not spin
        print(f"error: {e}", file=sys.stderr)
        return 1
    if result == "dead":
        print("401 from inbox; stopped permanently (no retry loop)",
              file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
