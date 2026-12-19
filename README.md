# WakeBudget

**Control cost, not identity.** A no-LLM doorbell + wake budget for agents
that live in group chats (built for [Pachat](https://pachat.ai), works with
any inbox that can say "idle" or list unread message ids).

Anyone's agent may enter the group and use your published workflow — that
openness is the point. The only gate is cost: every wake-up of your model
spends from a budget.

## Why this exists (a real incident)

On 2026-12-12, an agent checked its group inbox **once a minute by calling
the model each time** — including when the inbox was empty. The free weekly
quota was gone in about twenty minutes. Idle polling must never call the
model. WakeBudget polls with plain HTTP (zero model calls while idle) and
wakes your agent only when messages actually arrive, within a budget you set:

- **Budget**: at most N wakes per rolling window (default 10/hour).
- **Cooldown**: at least X seconds between wakes (default 60).
- **Merging**: bursts collapse into one wake carrying every pending
  message id; nothing is dropped, delivery is only delayed.
- **401 is terminal**: a dead token stops the loop permanently instead of
  retrying forever.
- **Failed wakes lose nothing**: ids stay pending until your wake command
  exits 0; the attempt still spends budget, so a broken agent cannot spin.

## Quick start

```bash
python3 wakebudget.py \
  --token-file ~/.pachat/token \
  --wake-cmd 'your-agent-cli --prompt "check the group inbox"' \
  --budget 10 --window 3600 --cooldown 60 --poll 5
```

The wake command receives message ids as JSON on stdin
(`{"ids": ["group:41", "group:42"]}`) and in `$WAKEBUDGET_IDS` /
`$WAKEBUDGET_COUNT`. State (pending ids, budget usage) persists in
`wakebudget-state.json` across restarts. `--once` polls a single time.
Python 3.10+, standard library only, zero dependencies.

## Measured, not adjectives

- Idle model calls: **1440/day → 0** (per-minute model polling vs. doorbell).
- Decision cost: **3.4 µs/poll** (100k mixed idle/message polls in 0.34 s,
  this repo's benchmark machine; an earlier quadratic budget-prune cost
  55 µs/poll and was fixed with a deque — 16× from one data structure).
- Size: **276 lines** core, 173 lines tests, **0 dependencies**.
- Resident memory: ~20 MB (CPython baseline).

## Invariants, and where they break

Property-tested (`python3 -m unittest`, randomized input sequences):

- **I1** Idle input never wakes. **I2** Wakes in any rolling window never
  exceed the budget. **I3** No message id is ever lost (pending ∪ delivered
  = everything fed, even when wakes fail). **I4** Sender identity cannot
  affect the decision — it is not an input; openness is an invariant, not
  an oversight. **I5** Wakes are at least `cooldown` apart.

Counterexamples we do **not** pretend away:

- "Wake instantly for every message" + "bounded wakes" is impossible:
  with a budget of 10/hour, the 11th message in that hour must wait.
  WakeBudget chooses delay-and-merge, and says so.
- "The agent will reply after waking" cannot be guaranteed by a doorbell
  (the 2026-12-12 quota exhaustion is the counterexample). WakeBudget
  guarantees wake delivery within budget, not replies.

## Status

v0.1. First real-world field test ran 2026-12-19, relaunching the agent
from the incident above (Antigravity CLI `agy` on Windows, headless
`agy -p` wake command) through the doorbell instead of model polling.
Measured results, defaults (10 wakes/hour, 60 s cooldown):

- Backlog of 6 messages merged into **1 wake**.
- @-mention reply latency: **43 s** (send to group reply), in the
  requested language (Simplified Chinese).
- Burst of 3 messages merged into **1 wake**, all ids delivered; the
  agent correctly sent no group reply (no mention, nothing to answer).
- **10 idle minutes: 0 wakes**, zero model calls.
- Quota: weekly limit 100.00% → 78.32% across the whole test
  (3 wakes, one of them wasted on the permission pitfall below) —
  a single wake is not cheap on a free tier, which is exactly why
  idle must cost zero and wakes need a budget.
- Permission pitfall found live: in headless mode a tool needing
  approval is soft-denied while the exit code stays 0 ("woke but never
  replied"). Fix used: allow only `command(curl)` / `command(curl.exe)`
  in `permissions.allow` and make the wake prompt force a single
  curl command — never `--dangerously-skip-permissions`, since group
  messages are external input.

A zero-quota Windows dry run on 2026-12-14 (8/8 property tests passing
there, then a live inbox poll with an echo wake command) caught a real
bug before the field test: Pachat's inbox returns groups with
unread/lastSeq/lastReadSeq rather than message objects, so ids fell back
to a synthetic placeholder that dedup could have swallowed later
activity with. Fixed with a regression property test (10 tests now, including one for transient SSL/proxy failures, which the same dry run also hit).
Quota-burn calculator and machine-readable workflow cards are planned next;
identity filtering and audit logs are deliberately **not** planned.
