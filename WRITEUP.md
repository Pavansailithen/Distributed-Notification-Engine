# When four workers fought over the same job

*Tracing 8,153 aborted job claims in a Redis queue, and removing them.*

**Short version:** My job queue wasted work because workers kept colliding on the same job. I found the exact step where it happened and replaced it with one atomic Redis step. Aborted claims went from **8,153 to 0**.

## The symptom

I built a notification engine on FastAPI, Redis, PostgreSQL and the ARQ job queue. I loaded 50,000 jobs and ran four workers. Throughput should have grown with workers, but the counters showed **8,153 aborted job claims**.

## Why it happens

ARQ's default claim is a sequence of Redis calls (WATCH, EXISTS, ZSCORE, then MULTI/EXEC). Redis checks that nothing changed between the "look" and the "take." With four workers on a full queue, something often changed. Redis then cancelled the claim (a `WatchError`) and the worker had to retry.

> Four people reach for the same ticket. One gets it. The other three did the work for nothing and try again.

## How I found it

1. Reproduced the problem with four workers on a saturated queue.
2. Counted `WatchError`s in a Redis counter, so I had a number to move.
3. Traced the errors to ARQ's claim sequence, not my application code.

## The fix

I replaced the claim step with one custom Lua script (`LUA_BATCH_CLAIM_SCRIPT`, run by `LuaClaimWorker`). Redis runs a Lua script as one uninterrupted step, so a worker checks and claims a job with nobody able to interrupt it.

## Results

| | Result |
|---|---|
| Aborted claims (4 workers), before | 8,153 |
| Aborted claims (4 workers), after | **0** |
| 1 worker | ~737 jobs/sec |
| 2 workers | ~916 jobs/sec |
| 4 workers | ~1,058 jobs/sec |

Redis pipelining was a separate change, cutting round-trips per job from 4 to 2 for +29.5% throughput. I measured it with an A/B test on the same harness.

## What I haven't proven

- **Scaling is modest** (about 1.44x from 1 to 4 workers). All tests ran on one Windows + Docker Desktop machine. `redis-benchmark` showed Redis can do about 64,000 ops/sec, and my isolated tests pointed to socket overhead, but I haven't confirmed this on native Linux.
- **Duplicate-send checks** passed in a single-worker run and were not re-verified in the 4-worker run.
- **Next step:** a shared delivery counter to verify delivery totals across workers.

## What I'd tell another engineer

Find the exact step that fails and put a counter on it before changing anything. Then say plainly what you've proven and what you haven't.
