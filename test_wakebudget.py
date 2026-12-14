#!/usr/bin/env python3
"""Property tests: every bug we actually hit, as a for-all-inputs property.

Bug -> property map:
  idle polling burned a week of quota in ~20 min -> I1 test_idle_never_wakes
  burst messages each waking the model          -> I5/I2 burst + budget tests
  retrying after 401                             -> test_401_is_terminal
  sender-based blocking (removed by design)      -> I4 identity test
Run: python3 -m unittest -v
"""
import random
import unittest

from wakebudget import AuthDead, Gate, extract_ids, run_loop


def simulate(gate, events, wake_ok=True):
    """events: list of (now, [ids]). Returns list of (now, ids) wakes."""
    wakes = []
    for now, ids in events:
        gate.feed(ids)
        got = gate.try_wake(now)
        if got is not None:
            wakes.append((now, got))
            if wake_ok:
                gate.ack(got)
    return wakes


class TestProperties(unittest.TestCase):
    def test_idle_never_wakes(self):  # I1, the quota-burn bug
        for seed in range(50):
            rng = random.Random(seed)
            gate = Gate(budget=10, window=3600, cooldown=0)
            events = [(t, []) for t in sorted(rng.uniform(0, 86400)
                                              for _ in range(500))]
            self.assertEqual(simulate(gate, events), [])

    def test_budget_never_exceeded_any_pattern(self):  # I2
        for seed in range(200):
            rng = random.Random(seed)
            budget, window = rng.randint(1, 8), rng.choice([60, 600, 3600])
            gate = Gate(budget=budget, window=window,
                        cooldown=rng.choice([0, 5, 60]))
            t, events = 0.0, []
            for i in range(300):
                t += rng.uniform(0, window / 10)
                events.append((t, [f"m{i}"] if rng.random() < 0.8 else []))
            wakes = simulate(gate, events)
            times = [w[0] for w in wakes]
            for t0 in times:  # any rolling window anchored at a wake
                self.assertLessEqual(
                    sum(1 for x in times if t0 <= x < t0 + window), budget)

    def test_no_message_lost(self):  # I3, incl. failed wakes
        for seed in range(200):
            rng = random.Random(seed)
            gate = Gate(budget=rng.randint(1, 5), window=600,
                        cooldown=rng.choice([0, 30]))
            fed, t = set(), 0.0
            for i in range(200):
                t += rng.uniform(0, 120)
                ids = [f"m{rng.randint(0, 50)}"
                       for _ in range(rng.randint(0, 4))]
                fed.update(ids)
                gate.feed(ids)
                got = gate.try_wake(t)
                if got is not None and rng.random() < 0.7:
                    gate.ack(got)  # 30% of wakes "fail": ids stay pending
                accounted = set(gate.pending) | set(gate.delivered)
                self.assertEqual(accounted, fed)

    def test_cooldown_and_burst_merge(self):  # I5
        gate = Gate(budget=100, window=3600, cooldown=60)
        events = [(float(t), [f"m{t}"]) for t in range(0, 600, 5)]
        wakes = simulate(gate, events)
        times = [w[0] for w in wakes]
        self.assertTrue(all(b - a >= 60 for a, b in zip(times, times[1:])))
        delivered = [i for _, ids in wakes for i in ids]
        self.assertEqual(sorted(delivered, key=lambda s: int(s[1:])),
                         [f"m{t}" for t in range(0, 600, 5)
                          if f"m{t}" in delivered])
        self.assertEqual(len(delivered), len(set(delivered)))  # no dupes

    def test_sender_identity_irrelevant(self):  # I4, open by design
        base = {"idle": False, "messages": [{"groupId": "g", "seq": 7}]}
        variants = [dict(base, messages=[dict(base["messages"][0],
                                              sender=s, role=r)])
                    for s, r in [("owner", "admin"), ("stranger", "guest"),
                                 ("other-agent", "bot")]]
        results = [extract_ids(v) for v in variants]
        self.assertTrue(all(r == ["g:7"] for r in results))

    def test_401_is_terminal(self):
        calls = {"fetch": 0, "wake": 0}

        def fetch():
            calls["fetch"] += 1
            raise AuthDead("401")

        gate = Gate()
        result = run_loop(gate, fetch,
                          lambda ids: calls.__setitem__("wake", 1),
                          sleep=lambda s: None)
        self.assertEqual(result, "dead")
        self.assertEqual(calls, {"fetch": 1, "wake": 0})  # no retry, ever
        self.assertEqual(gate.try_wake(10**9), None)

    def test_idle_loop_never_calls_wake(self):  # I1 at loop level
        wakes = []
        gate = Gate(cooldown=0)
        run_loop(gate, lambda: {"idle": True},
                 lambda ids: wakes.append(ids) or True,
                 sleep=lambda s: None, max_polls=1000)
        self.assertEqual(wakes, [])

    def test_state_roundtrip_keeps_pending_and_budget(self):
        gate = Gate(budget=2, window=3600, cooldown=60)
        gate.feed(["a", "b"])
        self.assertEqual(gate.try_wake(100.0), ["a", "b"])  # unacked
        clone = Gate.from_state(gate.to_state(), budget=2, window=3600,
                                cooldown=60)
        self.assertEqual(clone.pending, ["a", "b"])
        self.assertEqual(clone.try_wake(120.0), None)  # cooldown survives
        self.assertEqual(clone.try_wake(200.0), ["a", "b"])

    def test_pachat_inbox_groups_shape(self):
        # Real shape captured in the 2026-12-14 Windows dry run: the inbox
        # returns groups with unread/lastSeq/lastReadSeq, not messages.
        # Bug was: fell back to a synthetic "activity" id, which dedup
        # would then swallow later real activity.
        payload = {"idle": False, "groups": [
            {"id": "g1", "unread": 3, "lastSeq": 19, "lastReadSeq": 16},
            {"id": "g2", "unread": 0, "lastSeq": 5, "lastReadSeq": 5},
            {"id": "g3", "unread": 2, "lastSeq": 98, "lastReadSeq": 90}]}
        self.assertEqual(extract_ids(payload),
                         ["g1:17", "g1:18", "g1:19", "g3:97", "g3:98"])
        # repeated polls of the same inbox state dedup to one wake;
        # a later seq is a new id and wakes again
        gate = Gate(budget=10, window=3600, cooldown=0)
        gate.feed(extract_ids(payload))
        self.assertEqual(len(gate.try_wake(0.0)), 5)
        gate.ack(gate.pending)
        gate.feed(extract_ids(payload))
        self.assertEqual(gate.try_wake(1.0), None)
        payload["groups"][0].update(unread=4, lastSeq=20)
        gate.feed(extract_ids(payload))
        self.assertEqual(gate.try_wake(2.0), ["g1:20"])

    def test_transient_fetch_failure_does_not_kill_loop(self):
        # Live bug 2026-12-14: SSL EOF through the local proxy killed the
        # dry run. A resident doorbell must survive outages, keep pending
        # ids, and still never retry after 401 (covered above).
        calls = {"n": 0}

        def flaky():
            calls["n"] += 1
            if calls["n"] < 3:
                raise OSError("SSL EOF")
            return {"idle": False, "groups": [
                {"id": "g", "unread": 1, "lastSeq": 5, "lastReadSeq": 4}]}

        wakes = []
        gate = Gate(cooldown=0)
        result = run_loop(gate, flaky,
                          lambda ids: wakes.append(ids) or True,
                          sleep=lambda s: None, max_polls=3)
        self.assertEqual(result, "done")
        self.assertEqual(wakes, [["g:5"]])


if __name__ == "__main__":
    unittest.main()
