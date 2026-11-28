# ikigai-throttle

**Reliability interception overlays** for [ikigai](https://github.com/ikigai-rs).

An *interception overlay* is a [`Space`] that wraps another `Space`, adding
cross-cutting behavior to every resolution that flows through it without the
wrapped space knowing. It's the substrate's composition primitive turned to
reliability: the same shape you'd reach for as middleware, but as a resource
resolver you stack in front of anything — a leaf space, a `Fallback`, a remote
mount, or another overlay.

These are, in effect, **Michael Nygard's *Release It!* stability patterns as
resolver decorators** — Circuit Breaker, Timeouts, Bulkhead — expressed once and
composable everywhere.

## The family

| overlay | what it does |
| --- | --- |
| **`RateLimit`** | Refuse resolutions over a per-URI-prefix rate with `RetryAfter`, the time until the window opens (external politeness — a published rate you must not exceed). |
| **`Retry`** | Re-issue with capped exponential full jitter and an overall time limit, honoring a *retry-after* minimum, up to N attempts and within the run's retry budget — but only for an *idempotent* verb, or a `Sink` whose contract declares a resend safe (a `Sink` is never blindly re-sent). |
| **`CircuitBreaker`** | Count consecutive transient failures per target; **trip open** after a threshold and **fail fast** with `RetryAfter` for the cooldown left (without touching the dependency), then **half-open** and probe to recover. |
| **`Failover`** | Try an ordered list `[primary, backup, …]`, advancing on a transient or retry-after failure of an idempotent verb. |
| **`Timeout`** | Bound an invocation; if the budget elapses, drop the work and return a transient timeout. |
| **`Throttle`** | Cap *concurrency* per prefix and **park** the excess until a slot frees (backpressure, never an error) — Nygard's Bulkhead. |

Three things every re-issuing overlay reads, all from core (none of them is a table
of this crate's):

- **the verb** — `Verb::is_idempotent`: Source / Exists / Meta / Delete are
  idempotent, so `Retry` and `Failover` may re-issue them; a non-idempotent `Sink` is
  never blindly re-sent. `Retry` re-sends a `Sink` only when its contract's
  `ActionSpec::resend` says so: `resend_safe()`, or `resend_safe_with_key(key)` with
  that declared input given a non-blank value (inline, or captured from the target
  for a binding input). `Failover` never moves a `Sink` to another target;
- **the failure's class** — `Error::class()`, which says who may repeat a failure
  and when:

  | class received | `Retry` | `Failover` | `CircuitBreaker` |
  | --- | --- | --- | --- |
  | transient (`Timeout`, `Unavailable`) | re-issue | advance to the next target | counts toward tripping |
  | retry-after (`RetryAfter`) | wait the delay and re-issue, only when it fits | advance (another target is not limited) | not counted |
  | over-budget, denied, refused, permanent, unknown | returned unchanged | returned unchanged | not counted |

  A retry-after delay *fits* when it is at most the run's time left (a door set a
  deadline: `Invocation::time_left`), lowered by `Retry::with_max_wait` when that is
  set; with no deadline, `with_max_wait` alone is the bound, and unset it waits for
  nothing. The wait is on a `Timer` (`Retry::with_timer`; futures-timer by default
  on a native target, none on wasm32, where the host must install one). An over-budget failure is never repeated by anything (under the same
  bound it costs the same and fails the same);
- **the run's retry budget** — when the host configured one
  (`Kernel::with_retry_budget`, ceilings granted as `urn:cap:retry:<n>`), every
  re-issue and every failover advance spends from ONE pool shared by the whole
  resolution tree, so nested `Retry` layers cannot multiply their attempts; with the
  pool spent, an overlay stops (see **The final failure** below). `attempts` still caps each
  `Retry` layer. A kernel with no retry budget keeps each overlay's own `attempts`.

`Retry::new(space, attempts)` defaults to a 100 ms initial backoff, a 10 second
maximum backoff, and a 30 second overall time limit. Configure these with
`with_backoff(initial, maximum)` and `with_time_limit(limit)`. The first retry's
cap is `min(initial, maximum)`; each later cap doubles, saturating at the maximum.
Full jitter samples uniformly from zero through the current cap at millisecond
resolution, spreading clients across the window instead of keeping them in step.
A known `RetryAfter` delay is a minimum: the actual wait is the larger of that
delay and the sampled backoff, even when the server's delay exceeds the backoff
cap. `with_max_wait` still controls which server delays this overlay accepts.

The overall limit includes endpoint calls and all waits, and is lowered by the
run's remaining time. It races each async call against a timer and checks elapsed
time before starting another attempt. No attempt starts at the deadline. On the
body face it ends when the endpoint hands over the body; use `Timeout` below it
to bound subsequent streaming. A zero initial backoff disables backoff; an
overall limit still applies. Use `with_clock` to install an elapsed
`MonotonicClock` (required: there is no default) and `with_timer` to install a timer
advancing that same source in tests. `with_jitter`
accepts a custom sampler; `FullJitter::seeded` gives a repeatable sequence for
simulations. Jitter is for scheduling, not security.

**Resend safety** comes from core 0.3.4's `ActionSpec::resend` (ledger #3381): a
`Sink` that declares nothing, names a key it does not declare as an input, or
arrives without its key's value is returned on its first failure, even when a
caller adds an arbitrary key argument.

### The final failure

When `Retry` gives up on a failure it would repeat, because its `attempts`, the
run's retry pool or its overall time limit ran out, it returns core 0.3.5's
`Error::GaveUp` (ledger #3385, #3386) instead of the last error:

- `attempts`: how many calls were made, the first one included
  (`Error::attempts()`);
- `elapsed`: the time from the first attempt until it gave up, waits included,
  on the `MonotonicClock` installed with `with_clock` (`Error::elapsed_millis()`);
- `detail`: the last attempt's error as it displayed, or, when the overall limit
  cut a call short before any error, a sentence naming the target and the limit.
  When that last error is a `CircuitBreaker`'s own "circuit open" refusal and an
  earlier attempt failed otherwise, `detail` names the last such failure first, its
  sentence and its class, then the refusal (ledger #4505):
  ``unavailable: connection refused (transient failure), then retry after 25296 ms:
  circuit open for `urn:x` ``.

It displays as `gave up after 3 attempts over 300 ms: unavailable: upstream down`,
its kind is `gave-up`, and its class is transient: a caller may try again later, and
the numbers say how hard this call already tried.

`GaveUp` means "retried and stopped". A failure `Retry` does not repeat comes back
unchanged, never wrapped: a refusal, a denial, a permanent or over-budget failure,
a `Sink` whose contract declares no resend safety, a one-shot attachment, and a
`RetryAfter` whose delay does not fit (the caller owns that wait). So does a
repeatable failure stopped before any re-issue, by `attempts` of 1 or an empty
pool. An overall limit that cuts in after at least one call is always `GaveUp`; a
run whose deadline had passed before the first call gets a transient `Timeout`.

**How attempts compose.** `GaveUp` is transient, so an outer `Retry` may repeat an
inner one's. It does not multiply: the outer layer adds the inner `GaveUp`'s
`attempts` to its own count, and its own `attempts` and overall limit bound that
sum. `Retry::new(Retry::new(space, 3), 5)` against a dependency that stays down
makes 3 calls, sees a count of 3, re-issues once, makes 3 more, sees 6 and gives up
with `attempts: 6` — not 15. The reported `elapsed` is the outer layer's, and the
`detail` is the innermost error's, never a stack of "gave up" prefixes.

`Retry` and `Failover` re-issue only when every attached input body can reopen.
A live `Body::Once` attachment skips the retry or failover advance: the overlay
returns the original error, spends no retry budget, waits for no delay, and records
a trace note explaining the one-shot attachment. A caller who wants retries over
a live body must **spill first** (`urn:stream:spill`), using a host with a spill
facility installed and a sufficient `urn:cap:stream:spill:<bytes>` grant. Attach
the returned `Body::Replay` to the stage so every attempt can open it again.
Buffered attachments and requests without attachments retain their retry behavior.

`Timeout` stays a transient `Timeout`: it cannot tell a wait on something slow (a
repeat may beat it) from an expensive computation (a repeat costs the same), so only
the work itself can say `OverBudget`.

## Transparent to identity

An overlay decorates an endpoint; it does not become a different resource. So
every one of these forwards what the resolution underneath reported — its
bindings **and** its [`Resolved::canonical`], the name a rewriting space actually
resolved under. That is what lets an `Alias` be composed *below* a governor:

```rust
// The `urn:store:` -> `urn:iki:store:` migration, rate-limited.
let space = RateLimit::new(Alias::new(migration, backing))
    .limit("urn:", Rate::new(100, Duration::from_secs(60)))
    .with_clock(clock.clone());
```

The kernel adopts the reported name before it derives the cache id, fires the
golden-thread cut and evaluates the capability floor, so the logical and the
backing name stay **one resource**: one cache entry, one thread — a `Sink`
through either invalidates the other. An overlay that rebuilt the resolution
instead of forwarding it would silently split them back into two names that
merely agree until one is written; `tests/canonical.rs` holds every overlay in
the family to it, and `just gates` will not let a seventh join without one.

`Failover` is the exception that has to be stated: it keeps *all* its targets and
defers the choice of which one answers to invoke — after the cache key is
derived. It reports a canonical only when **every** target agrees on one (mirrors
of a resource are that resource), and reports none when they disagree, rather
than speaking for a target that may never serve. For the same reason each target
is invoked on the variables **its own** grammar captured: candidates bound under
different patterns (`urn:x/{id}` beside `urn:x/{name}`) each receive the
arguments they declare, never the primary's.

## One identity per resource

A governor wraps the endpoint it resolved, and it keeps **one wrapper per inner
endpoint**: a governed resource resolves to the same endpoint `Arc` every time,
the over-budget stand-in included. The kernel memoizes each endpoint's capability
floor by that identity, so a governed read is described once, not on every
request; a fresh wrapper per resolution missed the memo every time. Measured on a
module-shaped cached read (a description with three `ArgSpec`s, release build):
`Timeout` 1257 ns before, 418 ns after; `Retry(Timeout)` 1380 ns before, 436 ns
after; the bare space 380 ns. A rebound endpoint always gets a new wrapper, and the
table is bounded and swept, so a space that builds a fresh endpoint per resolution
cannot grow it or keep dropped endpoints alive. `tests/identity.rs` pins it.

## Transparent to structure

The same holds for what a space says about itself. An overlay that encloses one
space reports that space's `topology()`, `id()` and `entries()`, so
`urn:kernel:topology`, explain, the diagram and a declared arrangement's harvest
see through a governor to the doors it guards, and a host can put a `Timeout`
around the one binding it means to bound instead of around its whole root. Stacks
compose: `Retry(CircuitBreaker(Timeout(space)))` reports `space`.

Forwarding the name is a claim (*any space with this name holds the same doors*),
and it is true here: a governor holds exactly the doors it wraps, and what it adds
is only ever a refusal (rate-limited, timed out, circuit open), which the kernel
never caches. A successful answer through a governor is the bare space's answer.
`tests/topology.rs` holds every overlay to it.

`Failover` is again the exception, and reports an opaque node with no name: it
encloses several spaces and chooses the answering one at invoke time, which no
core space kind states. Calling it a `Fallback` (first hit at *resolution*) would
read back as an arrangement that never reaches the backup.

## Composing them

They nest, and the nesting *is* a resilience policy:

```rust
use ikigai_throttle::{CircuitBreaker, Failover, Retry, Timeout};
use std::time::Duration;
use std::sync::Arc;

// Bound each attempt, ride out blips on the primary, give up on it once it's a
// corpse, and fail over to a backup — every layer reading the same failure class.
// One elapsed source for every governor; no governor installs one itself.
let clock = ikigai_core::MonotonicClock::native(); // wasm: MonotonicClock::from_host(..)
let primary = CircuitBreaker::new(
    Retry::new(Timeout::new(primary_space, Duration::from_secs(2)), 3)
        .with_clock(clock.clone()),
    5,                          // trip after 5 consecutive transient failures
    Duration::from_secs(30),    // stay open 30s, then probe
)
.with_clock(clock);
let resilient = Failover::new(vec![Arc::new(primary), Arc::new(backup_space)]);
// Kernel::new(Arc::new(resilient))
```

`Retry` rides out a blip on the primary; `CircuitBreaker` gives up on it once
it's dead and fails fast; that trip-open is the instant trigger for `Failover` to
move to the backup.

After a breaker's cooldown, exactly one half-open probe runs at a time. A one-shot
body holds the probe until its stream ends or is dropped. While a probe runs,
other calls receive `RetryAfter` with no delay (its completion time is unknown).
Success closes the circuit; a transient failure restarts the cooldown. Cancellation,
a dropped unread body, or a nontransient error releases the probe so the next call
can probe, without deciding the dependency's health. Results from calls admitted
before a trip or recovery cannot change that newer state.

## Observable state

What the governors hold is readable as resources, in a space of its own that the
host mounts **beside** the governed one, so the overlays stay transparent:

```rust
use ikigai_throttle::{CircuitBreaker, StateBoard};

let board = StateBoard::new();
let guarded = CircuitBreaker::new(inner, 5, Duration::from_secs(30))
    .with_clock(clock)
    .observed(&board, "upstream")?;           // urn:throttle:state:upstream
let root = Fallback::new(vec![Arc::new(board.space()), Arc::new(guarded)]);
let kernel = Arc::new(Kernel::new(Arc::new(root)));
board.attach(&kernel);                        // answers become cacheable (see below)
```

| name | what it answers |
| --- | --- |
| `urn:throttle:state` | every governor the caller may read |
| `urn:throttle:state:{governor}` | one governor and its keys |
| `urn:throttle:state:{governor}:key:{key}` | one prefix's window or bulkhead, one target's circuit or failover route |
| `urn:throttle:state:{governor}:candidate:{n}` | a failover's `n`th space |

Each answers `text/plain` and `as=text/turtle` (the `thr:` vocabulary,
`https://ikigai-rs.dev/ns/throttle#`, skolemized, no blank nodes). A governor names
the space it governs by the `id()` it forwards (`thr:governs`), which is the IRI
`urn:kernel:topology` gives that node, so a diagram joins the state to the
arrangement it already draws. `RateLimit` shows each prefix's hits in the window,
`CircuitBreaker` each failed target's circuit (closed, open, half-open) and its
failure count, `Throttle` the work running and parked per prefix, `Failover` the
candidate each target's last call ended at. `Retry` and `Timeout` hold state for one
call only and have no face.

Reading a governor needs `urn:cap:throttle:state:{governor}`; every name declares the
family `urn:cap:throttle:state:*`. A caller with no grant under it is refused by the
kernel's floor the same way for every name, registered or not, and a governor the
caller may not read is `NotFound` exactly as one that does not exist: this is the
information the rate-limit floor once leaked (ledger #14), so its existence is not
disclosed either.

Without `attach` every answer is live. With it, an answer is cacheable and hangs from
the governor's thread `urn:throttle:governor:{governor}`, which the governor cuts on
each change its face shows; a change time alone makes (a hit ageing out, a cooldown
running out) sets the answer's deadline instead, so give the governors the kernel's
clock. A governor cuts only when its face was read since the last cut, so observing
costs an unread governor one atomic swap per change. Measured on one machine
(release, `cargo test --release --test state measure -- --ignored --nocapture`): a
four-governor board read costs about 15 µs live and 0.8 µs from the cache; a governed
call costs the same observed or not (0.8 µs); a cut costs about 0.2 µs.

## Vocabulary

The Turtle face speaks `thr:`, `https://ikigai-rs.dev/ns/throttle#`, a vocabulary of
its own. [`src/vocabulary.ttl`](src/vocabulary.ttl) defines every term the face writes
(the board, the four governor classes under `thr:Governor`, the four key classes under
`thr:Key`, a key's `thr:State`, a failover's `thr:Candidate`, and their properties),
each with the domain and range the face writes it with; the crate exports it as
`VOCABULARY_TTL`. The only core term the face uses is `ik:order`, reused, not restated.

That file is the published document: it is served at
`https://ikigai-rs.dev/ns/throttle`, deployed by hand, and compared with this repo's
main by ikigai-devtools' `ns-drift`, which reads its `owl:versionInfo`. That line is the
crate version (`ontology_version_is_the_crate_version` pins it), so redeploy after a
release that changes the file. `tests/state.rs` holds the face to the document: every
`thr:` term it can write is defined, every literal's datatype is its property's range,
and every subject it writes a property on is typed into that property's domain.

The namespace is separate from core's `/ns` on purpose, as ikigai-log's `/ns/log` is: a
term moves into core's vocabulary only when a second consumer needs it.

## RateLimit

```rust
use ikigai_throttle::{RateLimit, Rate};
use std::time::Duration;

let space = RateLimit::new(inner)
    .with_clock(ikigai_core::MonotonicClock::native())
    .limit("urn:system:exec", Rate::new(3, Duration::from_secs(10)))
    .limit("urn:httpGet",     Rate::new(30, Duration::from_secs(60)));
// Kernel::new(Arc::new(space))
```

Not to be confused with core's `Limit`. That is a structural carve-out: it removes
a family of names from a space, so they resolve as `Unresolved`, whatever the
traffic. `RateLimit` is a rate governor: the names stay bound and resolvable, and a
caller over the budget is refused for now, with a hint of when to come back.

Longest-prefix wins; an unmatched target is never rate-limited; `Meta`
(self-description) is exempt — an agent must always be able to read what it may or
may not invoke. The overlay is transparent to enumeration, so the catalog/manifold
sees the wrapped bindings unchanged.

Over budget, a resolution lands on a stand-in that refuses on invoke with
`Error::RetryAfter`, whose delay is the time until the window next opens (since
0.2.0; it was a permanent `Error::Endpoint` with the delay only in its text). An HTTP
edge answers it with 429 and `Retry-After`; a `Retry` above waits it out when the
delay fits the run, never re-issuing straight into the limit. A `Rate::new(0, …)`
prefix never opens, so its refusal carries no delay. The stand-in re-checks the
window when it is invoked, so a waited retry that finds the window open is admitted
(and charged). The stand-in **describes itself as
the wrapped endpoint**, so the kernel's capability floor holds whatever the budget
says: a caller with no grant for a gated resource is still `Denied`, and never
learns the prefix is limited. Two consequences of the limit acting at resolution,
which the kernel runs before its cache lookup: a representation already in the
cache is served to an over-budget caller (the resource the limit protects is not
touched), and a cache hit is charged against the window.

`cargo run --example throttle-demo` watches a runaway loop hit the wall:

```
budget: 3 exec calls / 10s

  call 1: (ran)
  call 2: (ran)
  call 3: (ran)
  call 4: BLOCKED — retry after 10000 ms: rate-limited: `urn:system:exec` is capped at 3 per 10s
  call 5: BLOCKED — retry after 10000 ms: rate-limited: `urn:system:exec` is capped at 3 per 10s
```

The motivating use is a standing server (a dev server, a background dreamer, a
red-team agent) where a runaway or buggy agent must not hammer `urn:system:exec`
or a remote API through the substrate.

## Conformance

Passes [`ikigai-conformance`](https://github.com/ikigai-rs/ikigai-conformance).
This crate binds no endpoint of its own, so `tests/conformance.rs` walks a small
conforming fixture space bare, through each overlay alone, and through the stack
above, and requires every report to be clean with the same shape — then pins by
hand what the walk cannot see: the catalog and every description through an
overlay are the wrapped space's verbatim; a threaded read is cached under the
wrapped endpoint's thread and cut by a `Sink` through the overlay, a live read stays
live, a pure read caches with no thread; every typed `Error` an endpoint raises
comes out of every overlay unchanged when its policy limits permit it (`Retry`
re-issues a transient one up to `attempts` times and then gives up typed with
`GaveUp`); each overlay's own refusal is typed as its semantics
say (open circuit: `RetryAfter` for the cooldown left; elapsed budget: transient
`Timeout`; rate limit: `RetryAfter` until the window opens) and none of them is ever
cached. `tests/failure_classes.rs` holds every failure class against `Retry`,
`Failover` and `CircuitBreaker`, the shared retry pool across nested layers, a
retry-after delay longer than the run's time left (not waited), and an over-budget
failure (never re-issued, ledger #972). `REQUIRED` runs on the `Sink` too, and a negative control (endpoints that
ignore a required input or refuse its absence untyped) is found through every
overlay exactly as it is bare.

## Sharing a circuit breaker across mounts

Combine the governed spaces once, then share one `Arc<CircuitBreaker<_>>` across
all mounts. Circuits are keyed by request target, so a failure at one target does
not open another target's circuit. Multiple hosts can share the same `Arc` too.
Creating a separate breaker for each mount creates independent circuit state.

```rust
use std::{sync::Arc, time::Duration};
use ikigai_core::{EndpointSpace, Fallback, Kernel, Mount, Space};
use ikigai_throttle::CircuitBreaker;

let primary: Arc<dyn Space> = Arc::new(EndpointSpace::new()); // host bindings
let secondary: Arc<dyn Space> = Arc::new(EndpointSpace::new());
let governed = Fallback::new(vec![primary, secondary]);
let shared = Arc::new(
    CircuitBreaker::new(governed, 3, Duration::from_secs(30))
        .with_clock(ikigai_core::MonotonicClock::native()),
);
let root = Fallback::new(vec![
    Arc::new(Mount::new("urn:primary:", shared.clone())),
    Arc::new(Mount::new("urn:secondary:", shared.clone())),
]);
let kernel = Kernel::new(Arc::new(root));
```

The prefixes filter requests; mounts do not rewrite targets. The host calls
`with_clock` on the breaker before sharing it. The mock-clock
test in `tests/retry_policy.rs` opens a circuit through one host, observes it open
through another, checks another mount's target is unaffected, and recovers after
the cooldown.

## Upgrade from older versions

### To 0.8.0

Rate windows, circuit-breaker cooldowns and Retry's overall limit now measure
ELAPSED time on core's `MonotonicClock` (ledger #4302, core's `docs/design/time.md`),
so a wall-clock step (NTP, a laptop waking) can no longer expire a window early or
hold a cooldown open past its end. This changes the public API:

- `RateLimit::with_clock`, `CircuitBreaker::with_clock` and `Retry::with_clock` take
  a `MonotonicClock` by value instead of an `Arc<dyn Clock>`.
- **No clock is installed implicitly on any target.** On 0.7.0 a native build
  defaulted to a private monotonic clock; now a governor without `with_clock`
  refuses what it governs with the same permanent error naming its builder
  (`install one with RateLimit::with_clock`), as wasm32 always did.

What to change in a host:

```rust
// before (0.7.0)
RateLimit::new(space).limit("urn:x:", rate).with_clock(Arc::new(SystemClock));
// after (0.8.0), native
RateLimit::new(space).limit("urn:x:", rate).with_clock(MonotonicClock::native());
// after (0.8.0), wasm32: the host's own elapsed reader, e.g. `performance.now()`
RateLimit::new(space).limit("urn:x:", rate)
    .with_clock(MonotonicClock::from_host(move || elapsed_since_page_load()));
```

Share one `MonotonicClock` (it is cheap to clone, and clones share one source) among
the governors of a host. A test that drove a governor with a hand-written `Clock`
adapts its counter with `MonotonicClock::from_host`. The kernel's own clock
(`Kernel::with_clock`) is unchanged and still bounds the run's deadline
(`Invocation::time_left`).

The state face no longer caches an answer while a timed change is pending (a hit
still to age out, a cooldown still running): that deadline is elapsed time, and
the kernel's cache deadline is an epoch `Time`, which a wall step would move. Such
answers are now live; answers with nothing timed pending stay cacheable and are
cut on every change, as before. The core pin stays `0.5.0`, the first release
that carries `MonotonicClock`. Persisted state is unchanged; no migration is needed.

### To 0.7.1

A patch release; no API changes. When `Retry` gives up behind an open circuit, the
`GaveUp` message changes (ledger #4505, split from #4504). It used to show only the
breaker's refusal:

    gave up after 10 attempts over 120002 ms: retry after 25296 ms: circuit open for `urn:x`

It now names the last failure that was not the breaker's "circuit open", its
sentence and its class, before that refusal:

    gave up after 10 attempts over 120002 ms: unavailable: connection refused (transient failure), then retry after 25296 ms: circuit open for `urn:x`

The error's variant (`Error::GaveUp`), kind (`gave-up`), class (transient),
`attempts` and `elapsed` are unchanged; only `detail`, and so the display, changes.
A host that matched the old text exactly, or that read `detail` as one error's
display, should match on the variant, `Error::attempts()` and the class instead.
When every attempt met the open circuit, the message is as before.

### To 0.7.0

This minor release uses ikigai-core 0.5.0 and ikigai-conformance 0.16.0.
Public APIs carrying core types now use the core 0.5 types, so hosts must upgrade
their core dependency as well. Core now measures `Invocation::time_left` on
operational time: Retry uses it both to decide whether a retry delay fits and to
bound the overall attempt, and Timeout uses it on both invocation faces to bound
the call and streamed body. Operational time is appropriate for all four uses
because these are real elapsed-time limits, including in a temporal corridor.
Persisted state is unchanged; no migration is needed.

## Notes

- **Intervals come from a core `MonotonicClock` the host injects.** `RateLimit`
  (its window), `CircuitBreaker` (its cooldown) and `Retry` (its overall limit)
  measure elapsed time on the clock given with `with_clock`, never epoch time, so
  a wall-clock step moves no window's or cooldown's end. There is no default on
  any target: pass `MonotonicClock::native()` on a native host, or
  `MonotonicClock::from_host` over a reader a test advances. Never a temporal
  corridor's pinned clock: a window measured on a stopped clock never slides.
- **wasm32-unknown-unknown:** every overlay builds there (CI lints the lib on
  wasm32). A browser has a clock and timers, but this library cannot reach them
  without JavaScript imports, and the same target also runs where there is no
  JavaScript (wasmtime). So the HOST supplies them, as it does for its kernel: a
  `MonotonicClock::from_host` over its elapsed reader for `RateLimit`,
  `CircuitBreaker`, and `Retry` (`with_clock`), and a `Timer` for
  `Timeout` and `Retry` (`with_timer`; a timer wakes a future, which a clock
  cannot). Without the required facilities, all four refuse what
  they govern with an error naming the builder, and never panic. A browser host's timer resolves a
  `setTimeout` promise in a `spawn_local` task and hands the wake-up back over a
  channel, which keeps the future `Send`.
- `Timeout` bounds *genuinely-async* work. A purely **synchronous blocking** call
  inside an invoke never yields to the executor, so a single-threaded runtime
  can't fire the timer; that hang is fixed at the transport (a socket read
  timeout), complementary to this overlay.
- **A `Meta` the wrapped endpoint cannot answer stays an error** (0.6.1, ikigai-core
  0.4.2). Every overlay forwards `Endpoint::meta_failure`, so a `Meta` of a mount whose
  peer is down answers its `Unavailable` rather than a placeholder contract. Failover
  passes over a candidate that cannot state its contract for a transient reason, as it
  does for a call. Retry forwards the failure at once and does not retry it: the kernel
  asks `meta_failure` before anything is invoked, so there is nothing to re-issue and
  nothing to wait on. The failure is never cached, so the caller's next `Meta` succeeds
  once the peer is back.
- **`Timeout` honors an earlier run deadline** (0.6.2). A `Timeout` whose budget runs past
  the run's deadline schedules its timer for the deadline instead, and its refusal names the
  limit it actually applied. Before, a 250 ms budget under a run with 100 ms left waited the
  full 250 ms.
- Still to come: logging, egress-filtering, and load-balancing overlays. Same
  shape, every one.

## Accessibility

What people read from this crate is the governors' state face and the refusals the overlays
answer, all plain text. [ACCESSIBILITY.md](ACCESSIBILITY.md) says what that text is, the rules
it follows, what is not tested, and how to report a barrier.

## License

MIT OR Apache-2.0.
