# RESULTS: rqlite

**Verdict: no violation found at the `linearizable` and `strong` read levels. The harness does catch the documented stale read at the `weak` level.** This is a small run. Read the limits below before quoting it.

rqlite v10.10.2, a 3-node cluster started as plain processes (no Docker), each node in its own Linux network namespace. rqlite documents four read levels: `weak` (the default, documented as not linearizable), `linearizable`, `strong` and `none`. This harness checks `linearizable`, `strong` and `weak`. It never uses `none`.

## Setup

- Adapter: `targets/rqlite/rqlite.go`. It talks to rqlite's HTTP API with `net/http` (`/db/execute`, `/db/query?level=`, `/status`) and no client library, so no retry hides an in-doubt operation. Values are hex encoded in one table `kv(k TEXT PRIMARY KEY, v TEXT)`.
- Two networks per node: cluster traffic on 10.9.0.N and client traffic on 10.8.0.N. A partition downs only the cluster link, so the node stays up and clients still reach it. That is the case where a node that answers from local state can return stale data.
- Faults: pause (SIGSTOP and SIGCONT), kill and restart, partition. With `LINCHECK_RQLITE_FAULTS=leader` they act on the current leader, found from `/status`.
- Cases: `rqlite` (linearizable reads), `rqlite-strong`, `rqlite-weak`.
- It needs Linux with `unshare`, `ip` and `nsenter`, and the whole run inside a private user and network namespace:

```
unshare -Urnm go run ./cmd/lincheck -target rqlite -schedules 20 -seed 100 -clients 6 -ops 100 -think 150ms
```

Environment: `LINCHECK_RQLITED` (path to rqlited), `LINCHECK_RQLITE_DIR` (data and logs), `LINCHECK_RQLITE_FAULTS` (`pause-leader`, `partition-leader` or `leader`), `LINCHECK_MINIMIZE_BUDGET` (how long the minimizer may run, default 3s).

## Run 1: random faults, 20 schedules each, seeds 100 to 119

6 clients, 100 ops per client, think time up to 150 ms, read ratio 0.5, 60 s search budget per key.

| Read level | Ops (completed) | In doubt | Faults | Result |
|---|---|---|---|---|
| linearizable | 12,000 (11,765) | 235 | 57 | 20 of 20 LINEARIZABLE |
| strong | 12,000 (11,737) | 263 | 55 | 19 LINEARIZABLE, 1 UNKNOWN (seed 104) |
| weak | 12,000 (11,460) | 540 | 54 | 17 LINEARIZABLE, 3 UNKNOWN (seeds 106, 112, 117) |

UNKNOWN means the search budget ran out. It is not a pass. Rerunning those four seeds with a 5 minute budget gave LINEARIZABLE, but a rerun of the same seed is a new history, so the four stay unresolved. The weak level found nothing here, which does not mean weak reads are linearizable. The documented stale window is short and these schedules did not hit it.

## Run 2: faults aimed at the leader, 20 schedules each, seeds 600 to 619

9 clients, 1,200 ops per client, think time up to 5 ms, read ratio 0.6.

| Read level | Ops | Faults | Result |
|---|---|---|---|
| weak | 216,000 | 55 | 2 VIOLATION, 17 LINEARIZABLE, 1 UNKNOWN |
| linearizable | 216,000 | 58 | 20 of 20 LINEARIZABLE |

The two violations at the weak level are the documented behaviour, found in the control. That shows the harness can see a stale read. The linearizable level stayed clean under the same faults.

## Limits

- 20 schedules each. This is a statement about this harness and these schedules, not a proof.
- The minimizer was capped at 3 s in run 2. The first violation (seed 600, key k1) came out as a 3,613 operation "minimized" history, which is too long to read. No short failing history is included. A rerun with a larger `LINCHECK_MINIMIZE_BUDGET` was not completed.
- The run logs are not stored in `runs/`. They were left on the machine that ran them.
- Not tested: read replicas, more than 3 nodes, membership changes, clock faults, disk faults, multi-key transactions, queued writes, long runs.
- 235 to 540 in-doubt operations per 20 schedules is expected. Writes sent to a paused, killed or cut-off node time out and are recorded as maybe-happened.
- I did not compare against any third-party test of rqlite and make no claim about one.
