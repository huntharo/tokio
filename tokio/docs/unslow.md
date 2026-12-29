# Unslow scheduling on the multi-thread runtime

Enable `rt-custom-scheduler` and build one policy for each runtime. The
feature includes `rt-multi-thread`. Enable I/O, timers, macros and other Tokio
features as needed. `full` alone does not enable custom scheduling.

```rust
use tokio::runtime::{Builder, Unslow};

let mut builder = Builder::new_multi_thread();
builder.worker_threads(16).enable_all();
let rt = builder.build_with_scheduler(|workers| Unslow::new(workers, workers))?;
let answer = rt.block_on(async { tokio::spawn(async { 42 }).await })?;
assert_eq!(answer, 42);
let stock = builder.build()?; // independent, ordinary Tokio runtime
# Ok::<(), Box<dyn std::error::Error>>(())
```

The first constructor argument must match the runtime's worker count. Use
the factory argument to get it even when `worker_threads` is omitted. The
second sets the number of logical owners. With 36 workers and 36 owners,
all 36 can start work independently. With 36 workers and 12 owners, owner
`i` starts with worker `i` driving its queue and workers `i + 12` and
`i + 24` in reserve. An uneven split uses the same modulo mapping.

```rust
use tokio::runtime::{Builder, Unslow};

let policy = Unslow::new(36, 12);
let metrics = policy.metrics();
let rt = Builder::new_multi_thread()
    .worker_threads(metrics.workers())
    .enable_all()
    .build_with_scheduler(move |_| policy)?;
rt.block_on(rt.spawn(async {}))?;
assert_eq!(metrics.owners(), 12);
assert!(metrics.selections() > 0);
# Ok::<(), Box<dyn std::error::Error>>(())
```

The counters record native queue selections, including cancellation.
`worker_selections(i)` distinguishes individual workers. A snapshot can span
several polls. Retaining it after shutdown retains no tasks.

## Dependencies

Normal `tokio::spawn`, runtime handles, wakers and join handles keep their
Tokio types. Each spawn follows the runtime it targets, including spawns
inside third-party crates. A library that creates a separate runtime still
chooses its own scheduler. The future passed directly to `block_on`, blocking
jobs and local tasks do not enter the policy.

Use one Tokio package throughout the dependency graph. A path or Git
dependency alone can leave another copy of Tokio in registry dependencies.
For a checkout alongside the application, the application workspace root
can use the following configuration.

```toml
[dependencies]
tokio = { version = "1", features = ["rt-custom-scheduler", "time", "net"] }

[patch.crates-io]
tokio = { path = "../tokio/tokio" }
```

Check `cargo tree -d` and `cargo tree -i tokio` after fresh resolution and
with the lockfile used in deployment. Make sure the patched version satisfies
the dependencies and Cargo actually selected it. Multiple Tokio packages
can have separate runtime contexts. A program that type-checks with two
copies can still fail when a dependency tries to spawn.

## Placement and progress

* Local children and worker wakes stay with the spawning or previous
  owner. Three consecutive hot selections allow a waiting FIFO peer to run.
* With multiple owners, outside submissions and wakes behind occupied
  owners go to a shared board. Free owners pull before parking. A wake can
  resume directly on its idle owner. A resource-driver wake uses this
  shortcut only when that owner heads the idle list with no pending or
  engaged board work. New submissions with no idle owners are addressed
  in rotation. A free owner may take them earlier.
* Busy owners check at least every 16 selections and at forced FIFO turns.
  Address preference lasts about 250 µs. The estimated service cost grows
  immediately and decays by a quarter of the difference. A 31.25 µs wake
  budget allows batches of up to 16 cheap arrivals. Driver wakes get
  three times the budget, with any batch extension limited to four leading
  driver wakes. Promises lapse after twice the batch estimate, at most
  250 µs. A slow sample suspends trust for 32 cheaper samples.
* A wake during a poll and an explicit Tokio yield arrive separately at
  the scheduler boundary. Both wait behind ready peers. After 64 eager
  turns an owner stops taking board arrivals until a deferred turn.
  Already queued peers can run for up to 128 eager turns in total.
  A single owner or `.immediate_dispatch(false)` uses FIFO requeue and
  direct outside placement. This diagnostic option rotates new submissions
  without a separate inbox or batching scheme.
* Sampling can send half a queue of at least 32 tasks to an idle owner,
  up to 256 at once. A persistent queue head observed 500 µs apart with
  at least two tasks also qualifies. A stalled driver can relinquish its
  queue to a reserve or send even a single waiting task to another owner.
  A 1 ms lease limits reversal. A stalled donor can send again after
  500 µs and a drained or progressing receiver can accept further rescues.

A rescue can split a communicating pair. When the sender is otherwise
empty, a wake can bring its peer back after eight reciprocal parked
replies with at least 500 µs of accumulated queue delay and an expired
lease. A change of peer, owner or transfer invalidates the observation.

A poll filling an empty owner with at least 32 siblings can trigger a
two-turn service sample. If those turns take under 16 µs, the owner
includes another two. A sample below 2 µs keeps work local. An ordinary
sample can release blocks of 64 from a group of at least 128. A sample
of at least 16 µs can invite up to seven idle helpers to take pairs.
Invitations apply only to the original FIFO prefix for up to 16 ms.
A producer exceeding 64 tasks per participant, up to eight participants,
can release whole blocks before its poll returns. The policy samples
each group independently and uses fixed-size blocks. It does not predict
the next group's service from prior polls. Pressure and stall rescue can
still intervene between samples.

Timing values are scheduling heuristics. Tokio owns polling, wake
coalescing, `block_in_place` core handoff, resource driving and shutdown.
As with other custom policies, enabling resources uses a separate Tokio
driver thread. Driver classification includes timer wakes. Stock queue
tuning does not apply. Local queues share an owner across reserve workers.

There is no separate balancing thread. Workers sample at selection and
park boundaries with a 250 µs target. A parked observer uses that timeout
and other parked workers use a 4 ms fallback, so idle runtimes may wake
periodically and invoke park hooks. OS delays, occupied workers and hooks
can postpone checks. An unchanged selection count measures missing progress
and may include time in hooks. Callback snapshots are advisory. Skipped
callbacks receive a permit to recheck after returning. The policy cannot
interrupt a poll, guarantee an even distribution, or resolve a blocking
cycle when every worker is occupied. Avoid synchronous waits inside tasks.
Use asynchronous joins or `spawn_blocking` for blocking work.
