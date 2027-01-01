//! Retry timing uses a mock clock and never sleeps in real time.
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::executor::block_on;
use ikigai_core::{
    ActionSpec, ArgRef, ArgSpec, Capability, Clock, Description, Endpoint, EndpointSpace, Error,
    Exact, Invocation, Iri, Kernel, ReprType, Representation, Request, Time, UriTemplate, Verb,
};
use ikigai_throttle::{CircuitBreaker, FullJitter, Jitter, Retry, Timer};

fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}
#[derive(Default)]
struct Manual(AtomicU64);
impl Manual {
    fn advance(&self, by: Duration) {
        self.0.fetch_add(by.as_millis() as u64, Ordering::SeqCst);
    }
}
impl Clock for Manual {
    fn now(&self) -> Time {
        Time::from_millis(self.0.load(Ordering::SeqCst))
    }
}
struct Advancing {
    clock: Arc<Manual>,
    waits: Mutex<Vec<Duration>>,
}
#[async_trait::async_trait]
impl Timer for Advancing {
    async fn sleep(&self, delay: Duration) {
        self.waits.lock().unwrap().push(delay);
        self.clock.advance(delay);
    }
}
#[derive(Default)]
struct Upper(Mutex<Vec<Duration>>);
impl Jitter for Upper {
    fn sample(&self, upper: Duration) -> Duration {
        self.0.lock().unwrap().push(upper);
        upper
    }
}
struct Flaky {
    calls: Arc<AtomicU32>,
    failures: u32,
    clock: Arc<Manual>,
    work: Duration,
    pending: bool,
    error: Error,
    contract: Option<Description>,
}
#[async_trait::async_trait]
impl Endpoint for Flaky {
    async fn invoke(&self, _: &Invocation<'_>) -> Result<Representation, Error> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        self.clock.advance(self.work);
        if self.pending {
            futures::future::pending::<()>().await;
        }
        if call < self.failures {
            Err(self.error.clone())
        } else {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                b"ok".to_vec(),
            ))
        }
    }
    fn describe(&self) -> Description {
        self.contract
            .clone()
            .unwrap_or_else(|| Description::new("flaky"))
    }
}
struct Fixture {
    clock: Arc<Manual>,
    timer: Arc<Advancing>,
    calls: Arc<AtomicU32>,
}
impl Fixture {
    fn new() -> Self {
        let clock = Arc::new(Manual::default());
        Self {
            timer: Arc::new(Advancing {
                clock: clock.clone(),
                waits: Mutex::default(),
            }),
            clock,
            calls: Arc::default(),
        }
    }
    fn space(&self, failures: u32, work: Duration, pending: bool, error: Error) -> EndpointSpace {
        EndpointSpace::new().bind(
            Exact::new("urn:dep"),
            Flaky {
                calls: self.calls.clone(),
                failures,
                clock: self.clock.clone(),
                work,
                pending,
                error,
                contract: None,
            },
        )
    }
    /// An action at `target` (an `Exact` IRI or a template) that fails `failures` times,
    /// under `contract`'s declared resend safety.
    fn action(
        &self,
        target: impl ikigai_core::Grammar + 'static,
        failures: u32,
        contract: ActionSpec,
    ) -> Retry<EndpointSpace> {
        let space = EndpointSpace::new().bind(
            target,
            Flaky {
                calls: self.calls.clone(),
                failures,
                clock: self.clock.clone(),
                work: Duration::ZERO,
                pending: false,
                error: down(),
                contract: Some(Description::new("flaky").action(contract)),
            },
        );
        Retry::new(space, 5)
            .with_clock(mono(self.clock.clone()))
            .with_timer(self.timer.clone())
    }
    fn retry(&self, failures: u32, attempts: u32) -> Retry<EndpointSpace> {
        Retry::new(
            self.space(failures, Duration::ZERO, false, down()),
            attempts,
        )
        .with_clock(mono(self.clock.clone()))
        .with_timer(self.timer.clone())
    }
    fn kernel(&self, retry: Retry<EndpointSpace>) -> Kernel {
        Kernel::new(Arc::new(retry)).with_clock(self.clock.clone())
    }
    fn waits(&self) -> Vec<Duration> {
        self.timer.waits.lock().unwrap().clone()
    }
    fn calls(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }
}
fn down() -> Error {
    Error::Unavailable("upstream down".into())
}
fn request(verb: Verb) -> Request {
    Request::new(verb, Iri::parse("urn:dep").unwrap())
}
fn read(kernel: &Kernel, body: bool) -> Result<(), Error> {
    if body {
        block_on(kernel.issue_body(request(Verb::Source), &Capability::root())).map(|_| ())
    } else {
        block_on(kernel.issue(request(Verb::Source), &Capability::root())).map(|_| ())
    }
}
#[test]
fn transient_retries_wait_instead_of_hammering_the_dependency() {
    let f = Fixture::new();
    let kernel = f.kernel(f.retry(2, 3));
    assert!(read(&kernel, false).is_ok());
    assert_eq!(
        f.waits().len(),
        2,
        "each transient retry must use the timer"
    );
}
#[test]
fn backoff_doubles_and_stays_at_the_cap_on_both_faces() {
    for body in [false, true] {
        let f = Fixture::new();
        let jitter = Arc::new(Upper::default());
        let kernel = f.kernel(
            f.retry(4, 5)
                .with_backoff(ms(10), ms(25))
                .with_jitter(jitter.clone()),
        );
        assert!(read(&kernel, body).is_ok());
        assert_eq!(f.waits(), [ms(10), ms(20), ms(25), ms(25)]);
        assert_eq!(*jitter.0.lock().unwrap(), f.waits());
        assert_eq!(f.calls(), 5);
    }
}
#[test]
fn full_jitter_is_repeatable_and_spans_the_inclusive_range() {
    let a = FullJitter::seeded(42);
    let b = FullJitter::seeded(42);
    let mut seen = [false; 11];
    for _ in 0..1000 {
        let delay = a.sample(ms(10));
        assert_eq!(delay, b.sample(ms(10)));
        assert!(delay <= ms(10));
        seen[delay.as_millis() as usize] = true;
    }
    assert!(seen.into_iter().all(|value| value));
    assert_eq!(a.sample(Duration::ZERO), Duration::ZERO);
    assert!(a.sample(Duration::MAX) <= Duration::MAX);
}
#[test]
fn overall_limit_counts_all_waits_and_starts_no_attempt_at_the_deadline() {
    for body in [false, true] {
        let f = Fixture::new();
        let kernel = f.kernel(
            f.retry(u32::MAX, 10)
                .with_backoff(ms(10), ms(100))
                .with_jitter(Arc::new(Upper::default()))
                .with_time_limit(ms(35)),
        );
        let err = read(&kernel, body).unwrap_err();
        assert!(matches!(err, Error::GaveUp { attempts: 3, .. }), "{err:?}");
        assert_eq!(f.waits(), [ms(10), ms(20), ms(5)]);
        assert_eq!(f.calls(), 3);
        assert_eq!(f.clock.now(), Time::from_millis(35));
    }
}
#[test]
fn overall_limit_includes_work_and_bounds_a_pending_attempt() {
    for body in [false, true] {
        for pending in [false, true] {
            let f = Fixture::new();
            let space = f.space(
                u32::MAX,
                if pending { Duration::ZERO } else { ms(12) },
                pending,
                down(),
            );
            let retry = Retry::new(space, 10)
                .with_clock(mono(f.clock.clone()))
                .with_timer(f.timer.clone())
                .with_time_limit(ms(25))
                .with_backoff(ms(10), ms(100))
                .with_jitter(Arc::new(Upper::default()));
            let kernel = f.kernel(retry);
            let err = read(&kernel, body).unwrap_err();
            let attempts = if pending { 1 } else { 2 };
            assert!(
                matches!(&err, Error::GaveUp { attempts: a, .. } if *a == attempts),
                "{err:?}"
            );
            // Pending: cut at the limit. Working: the second call's 12 ms ran past it.
            assert_eq!(err.elapsed_millis(), Some(if pending { 25 } else { 34 }));
            if pending {
                // Nothing failed: the detail names the target and the limit.
                assert!(err
                    .to_string()
                    .contains("`urn:dep` exceeded its overall time limit"));
            }
            assert_eq!(f.calls(), attempts);
            assert_eq!(f.waits(), if pending { vec![ms(25)] } else { vec![ms(10)] });
        }
    }
}
#[test]
fn retry_after_is_a_minimum_not_shortened_by_jitter_or_cap() {
    let f = Fixture::new();
    let space = f.space(
        2,
        Duration::ZERO,
        false,
        Error::RetryAfter {
            delay: Some(ms(15)),
            detail: "limited".into(),
        },
    );
    let retry = Retry::new(space, 3)
        .with_clock(mono(f.clock.clone()))
        .with_timer(f.timer.clone())
        .with_max_wait(ms(100))
        .with_backoff(ms(10), ms(20))
        .with_jitter(Arc::new(Upper::default()));
    assert!(read(&f.kernel(retry), false).is_ok());
    assert_eq!(f.waits(), [ms(15), ms(20)]);
}
#[test]
fn a_sink_is_never_repeated_even_if_a_caller_supplies_a_key_without_a_contract() {
    for keyed in [false, true] {
        let f = Fixture::new();
        let kernel = f.kernel(f.retry(u32::MAX, 5));
        let mut req = request(Verb::Sink);
        if keyed {
            req = req.with_arg(
                "idempotency_key",
                ikigai_core::ArgRef::Inline(b"example".to_vec()),
            );
        }
        assert_eq!(
            block_on(kernel.issue(req, &Capability::root())).unwrap_err(),
            down()
        );
        assert_eq!(f.calls(), 1);
        assert!(f.waits().is_empty());
    }
}
#[test]
fn one_shared_breaker_opens_across_hosts_and_recovers_after_cooldown() {
    let f = Fixture::new();
    let other = EndpointSpace::new().bind(
        Exact::new("urn:other"),
        ikigai_core::FnEndpoint::new("healthy", |_| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                b"ok".to_vec(),
            ))
        }),
    );
    let spaces = ikigai_core::Fallback::new(vec![
        Arc::new(f.space(1, Duration::ZERO, false, down())),
        Arc::new(other),
    ]);
    let breaker =
        Arc::new(CircuitBreaker::new(spaces, 1, ms(50)).with_clock(mono(f.clock.clone())));
    let mounts = || {
        ikigai_core::Fallback::new(vec![
            Arc::new(ikigai_core::Mount::new("urn:dep", breaker.clone())),
            Arc::new(ikigai_core::Mount::new("urn:other", breaker.clone())),
        ])
    };
    let a = Kernel::new(Arc::new(mounts()));
    let b = Kernel::new(Arc::new(mounts()));
    assert_eq!(read(&a, false).unwrap_err(), down());
    assert!(matches!(read(&b, false), Err(Error::RetryAfter { .. })));
    assert_eq!(f.calls(), 1);
    assert!(
        block_on(b.issue(
            Request::new(Verb::Source, Iri::parse("urn:other").unwrap()),
            &Capability::root()
        ))
        .is_ok(),
        "another target has its own circuit"
    );
    f.clock.advance(ms(50));
    assert!(read(&b, false).is_ok());
    assert!(read(&a, false).is_ok());
    assert_eq!(f.calls(), 3);
}

#[test]
fn a_ready_success_is_preserved_at_the_overall_deadline() {
    for body in [false, true] {
        for work in [ms(24), ms(25), ms(30)] {
            for failures in [0, 1] {
                let f = Fixture::new();
                let retry = Retry::new(f.space(failures, work, false, down()), 3)
                    .with_clock(mono(f.clock.clone()))
                    .with_timer(f.timer.clone())
                    .with_backoff(Duration::ZERO, Duration::ZERO)
                    .with_time_limit(if failures == 0 { ms(25) } else { work + ms(25) });
                assert!(
                    read(&f.kernel(retry), body).is_ok(),
                    "body={body}, work={work:?}, failures={failures}"
                );
                assert_eq!(f.calls(), failures + 1);
                assert!(f.waits().is_empty());
            }
        }
    }
}

#[test]
fn an_outer_retry_does_not_resend_a_sink_that_succeeded_at_the_inner_deadline() {
    for body in [false, true] {
        let f = Fixture::new();
        let space = EndpointSpace::new().bind(
            Exact::new("urn:dep"),
            Flaky {
                calls: f.calls.clone(),
                failures: 0,
                clock: f.clock.clone(),
                work: ms(25),
                pending: false,
                error: down(),
                contract: Some(
                    Description::new("successful sink")
                        .action(ActionSpec::new(Verb::Sink).resend_safe()),
                ),
            },
        );
        let inner = Retry::new(space, 3)
            .with_clock(mono(f.clock.clone()))
            .with_timer(f.timer.clone())
            .with_time_limit(ms(25));
        let outer = Retry::new(inner, 3)
            .with_clock(mono(f.clock.clone()))
            .with_timer(f.timer.clone())
            .with_backoff(Duration::ZERO, Duration::ZERO)
            .with_time_limit(ms(100));
        let kernel = Kernel::new(Arc::new(outer)).with_clock(f.clock.clone());
        let result = if body {
            block_on(kernel.issue_body(request(Verb::Sink), &Capability::root())).map(|_| ())
        } else {
            sink(&kernel, None)
        };
        assert_eq!(f.calls(), 1, "a successful Sink must not be sent again");
        assert!(result.is_ok(), "{result:?}");
        assert!(f.waits().is_empty());
    }
}

#[test]
fn an_initial_delay_above_the_maximum_is_clamped() {
    let f = Fixture::new();
    let kernel = f.kernel(
        f.retry(1, 2)
            .with_backoff(ms(100), ms(5))
            .with_jitter(Arc::new(Upper::default())),
    );
    assert!(read(&kernel, false).is_ok());
    assert_eq!(f.waits(), [ms(5)]);
}

#[test]
fn delete_after_a_lost_answer_obeys_resend_safety() {
    for body in [false, true] {
        for unsafe_delete in [true, false] {
            let f = Fixture::new();
            let delete = ActionSpec::new(Verb::Delete);
            let action = if unsafe_delete {
                delete.resend_unsafe()
            } else {
                delete
            };
            // The first call took a tuple but lost its answer. A second would take another.
            let kernel = f.kernel(f.action(Exact::new("urn:dep"), 1, action));
            let req = request(Verb::Delete);
            let result = if body {
                block_on(kernel.issue_body(req, &Capability::root())).map(|_| ())
            } else {
                block_on(kernel.issue(req, &Capability::root())).map(|_| ())
            };
            if unsafe_delete {
                assert_eq!(f.calls(), 1);
                assert_eq!(result, Err(down()));
                assert!(f.waits().is_empty());
            } else {
                assert_eq!(result, Ok(()));
                assert_eq!(f.calls(), 2);
            }
        }
    }
}

fn keyed_sink() -> ActionSpec {
    ActionSpec::new(Verb::Sink)
        .input(ArgSpec::new("key").optional())
        .resend_safe_with_key("key")
}

fn sink(kernel: &Kernel, key: Option<&[u8]>) -> Result<(), Error> {
    let mut req = request(Verb::Sink);
    if let Some(key) = key {
        req = req.with_arg("key", ArgRef::Inline(key.to_vec()));
    }
    block_on(kernel.issue(req, &Capability::root())).map(|_| ())
}

#[test]
fn a_sink_declared_safe_under_a_key_is_repeated_when_the_call_carries_it() {
    let f = Fixture::new();
    let kernel = f.kernel(f.action(Exact::new("urn:dep"), 2, keyed_sink()));
    assert!(sink(&kernel, Some(b"order-7")).is_ok());
    assert_eq!(
        f.calls(),
        3,
        "two transient failures, then the keyed resend lands"
    );
    assert_eq!(f.waits().len(), 2, "each resend waits its backoff");
}

#[test]
fn a_keyed_sink_without_its_key_is_never_repeated() {
    for key in [None, Some(&b""[..]), Some(&b"  "[..])] {
        let f = Fixture::new();
        let kernel = f.kernel(f.action(Exact::new("urn:dep"), 2, keyed_sink()));
        assert_eq!(sink(&kernel, key).unwrap_err(), down(), "key {key:?}");
        assert_eq!(f.calls(), 1, "key {key:?}");
        assert!(f.waits().is_empty());
    }
}

#[test]
fn a_sink_declared_safe_outright_is_repeated() {
    let f = Fixture::new();
    let kernel = f.kernel(f.action(
        Exact::new("urn:dep"),
        2,
        ActionSpec::new(Verb::Sink).resend_safe(),
    ));
    assert!(sink(&kernel, None).is_ok());
    assert_eq!(f.calls(), 3);
}

#[test]
fn a_sink_that_declares_nothing_is_never_repeated() {
    let f = Fixture::new();
    let kernel = f.kernel(f.action(Exact::new("urn:dep"), 2, ActionSpec::new(Verb::Sink)));
    assert_eq!(sink(&kernel, Some(b"order-7")).unwrap_err(), down());
    assert_eq!(f.calls(), 1);
}

#[test]
fn a_permanent_failure_of_a_safe_sink_is_not_repeated() {
    let f = Fixture::new();
    let space = EndpointSpace::new().bind(
        Exact::new("urn:dep"),
        Flaky {
            calls: f.calls.clone(),
            failures: 2,
            clock: f.clock.clone(),
            work: Duration::ZERO,
            pending: false,
            error: Error::Endpoint("bad".into()),
            contract: Some(
                Description::new("flaky").action(ActionSpec::new(Verb::Sink).resend_safe()),
            ),
        },
    );
    let retry = Retry::new(space, 5)
        .with_clock(mono(f.clock.clone()))
        .with_timer(f.timer.clone());
    assert!(sink(&f.kernel(retry), None).is_err());
    assert_eq!(f.calls(), 1);
}

#[test]
fn a_key_captured_from_the_target_counts_as_given() {
    let contract = ActionSpec::new(Verb::Sink)
        .input(ArgSpec::new("key").binding())
        .resend_safe_with_key("key");
    let f = Fixture::new();
    let kernel = f.kernel(f.action(UriTemplate::parse("urn:orders/{key}").unwrap(), 2, contract));
    let req = Request::new(Verb::Sink, Iri::parse("urn:orders/order-7").unwrap());
    assert!(block_on(kernel.issue(req, &Capability::root())).is_ok());
    assert_eq!(f.calls(), 3);
}

// The typed final failure (ledger #3385, core 0.3.5's `Error::GaveUp`).

#[test]
fn exhausted_attempts_give_up_with_the_count_and_elapsed_time() {
    for body in [false, true] {
        let f = Fixture::new();
        let kernel = f.kernel(
            f.retry(u32::MAX, 3)
                .with_backoff(ms(10), ms(100))
                .with_jitter(Arc::new(Upper::default())),
        );
        let err = read(&kernel, body).unwrap_err();
        assert_eq!(
            err,
            Error::GaveUp {
                attempts: 3,
                elapsed: ms(30),
                detail: down().to_string(),
            }
        );
        assert_eq!(err.class(), ikigai_core::FailureClass::Transient);
        assert_eq!(
            err.to_string(),
            "gave up after 3 attempts over 30 ms: unavailable: upstream down"
        );
        assert_eq!(f.calls(), 3);
    }
}

#[test]
fn the_overall_limit_gives_up_with_the_count_and_elapsed_time() {
    for body in [false, true] {
        let f = Fixture::new();
        let kernel = f.kernel(
            f.retry(u32::MAX, 10)
                .with_backoff(ms(10), ms(100))
                .with_jitter(Arc::new(Upper::default()))
                .with_time_limit(ms(35)),
        );
        let err = read(&kernel, body).unwrap_err();
        assert_eq!(
            err,
            Error::GaveUp {
                attempts: 3,
                elapsed: ms(35),
                detail: down().to_string(),
            }
        );
    }
}

#[test]
fn a_failure_retry_does_not_retry_comes_back_unchanged() {
    let refused = Error::Refused("no".into());
    let denied = Error::Denied("not yours".into());
    for error in [refused, denied] {
        let f = Fixture::new();
        let space = f.space(u32::MAX, Duration::ZERO, false, error.clone());
        let retry = Retry::new(space, 5)
            .with_clock(mono(f.clock.clone()))
            .with_timer(f.timer.clone());
        assert_eq!(read(&f.kernel(retry), false).unwrap_err(), error);
        assert_eq!(f.calls(), 1);
    }
    // A Sink that declares no resend safety: sent once, its error unwrapped.
    let f = Fixture::new();
    let kernel = f.kernel(f.action(Exact::new("urn:dep"), u32::MAX, ActionSpec::new(Verb::Sink)));
    assert_eq!(sink(&kernel, None).unwrap_err(), down());
    assert_eq!(f.calls(), 1);
}

#[test]
fn a_nested_retry_sums_attempts_within_the_outer_limit() {
    let f = Fixture::new();
    let inner = Retry::new(f.space(u32::MAX, Duration::ZERO, false, down()), 3)
        .with_clock(mono(f.clock.clone()))
        .with_timer(f.timer.clone())
        .with_backoff(ms(10), ms(10))
        .with_jitter(Arc::new(Upper::default()));
    let outer = Retry::new(inner, 5)
        .with_clock(mono(f.clock.clone()))
        .with_timer(f.timer.clone())
        .with_backoff(ms(10), ms(10))
        .with_jitter(Arc::new(Upper::default()));
    let kernel = Kernel::new(Arc::new(outer)).with_clock(f.clock.clone());
    let err = read(&kernel, false).unwrap_err();
    // Inner: 3 calls, 2 waits (20 ms). Outer: count 3 < 5, waits 10 ms, inner runs 3
    // more (20 ms). Outer count 6 >= 5: it gives up. Never 3 x 5 = 15 calls.
    assert_eq!(f.calls(), 6);
    assert_eq!(
        err,
        Error::GaveUp {
            attempts: 6,
            elapsed: ms(50),
            detail: down().to_string(),
        }
    );

    // The outer overall limit bounds the whole tree.
    let f = Fixture::new();
    let inner = Retry::new(f.space(u32::MAX, Duration::ZERO, false, down()), 3)
        .with_clock(mono(f.clock.clone()))
        .with_timer(f.timer.clone())
        .with_backoff(ms(10), ms(10))
        .with_jitter(Arc::new(Upper::default()));
    let outer = Retry::new(inner, 100)
        .with_clock(mono(f.clock.clone()))
        .with_timer(f.timer.clone())
        .with_backoff(ms(10), ms(10))
        .with_jitter(Arc::new(Upper::default()))
        .with_time_limit(ms(25));
    let kernel = Kernel::new(Arc::new(outer)).with_clock(f.clock.clone());
    let err = read(&kernel, false).unwrap_err();
    // Inner: 3 calls over 20 ms. The outer's 10 ms backoff does not fit the 5 ms left:
    // it waits them out and gives up, its 100 attempts unused.
    assert_eq!(
        err,
        Error::GaveUp {
            attempts: 3,
            elapsed: ms(25),
            detail: down().to_string(),
        }
    );
    assert_eq!(f.calls(), 3);
}

#[test]
fn an_empty_shared_pool_stops_before_sampling_or_waiting() {
    for body in [false, true] {
        for retries in [0, 1, 2] {
            let f = Fixture::new();
            let jitter = Arc::new(Upper::default());
            let retry = f
                .retry(u32::MAX, 10)
                .with_backoff(ms(10), ms(100))
                .with_jitter(jitter.clone());
            let kernel = f.kernel(retry).with_retry_budget(retries, retries);
            let error = read(&kernel, body).unwrap_err();
            assert_eq!(f.calls(), retries + 1);
            let waits = match retries {
                0 => vec![],
                1 => vec![ms(10)],
                _ => vec![ms(10), ms(20)],
            };
            assert_eq!(f.waits(), waits);
            assert_eq!(*jitter.0.lock().unwrap(), waits);
            if retries == 0 {
                assert_eq!(error, down());
            } else {
                assert_eq!(
                    error,
                    Error::GaveUp {
                        attempts: retries + 1,
                        elapsed: waits.iter().sum(),
                        detail: down().to_string(),
                    }
                );
            }
        }
    }
}

#[test]
fn a_failed_breaker_probe_restarts_the_cooldown_before_recovery() {
    for body in [false, true] {
        let f = Fixture::new();
        let breaker = CircuitBreaker::new(f.space(2, Duration::ZERO, false, down()), 1, ms(50))
            .with_clock(mono(f.clock.clone()));
        let kernel = Kernel::new(Arc::new(breaker)).with_clock(f.clock.clone());
        assert_eq!(read(&kernel, body).unwrap_err(), down());
        f.clock.advance(ms(50));
        assert_eq!(read(&kernel, body).unwrap_err(), down());
        f.clock.advance(ms(49));
        assert_eq!(
            read(&kernel, body).unwrap_err().retry_after_millis(),
            Some(1)
        );
        assert_eq!(f.calls(), 2);
        f.clock.advance(ms(1));
        assert!(read(&kernel, body).is_ok());
        assert!(read(&kernel, body).is_ok());
        assert_eq!(f.calls(), 4);
    }
}

// Ledger #4505 (split from #4504): when the breaker beneath Retry opens, the give-up names
// the last failure that was not the breaker's own "circuit open", its class and its
// sentence, so a caller can tell what actually failed.

/// Retry over a breaker that trips after 2 transient failures and cools for `cooldown`.
fn retry_over_breaker(f: &Fixture, error: Error, attempts: u32, cooldown: Duration) -> Kernel {
    let breaker = CircuitBreaker::new(f.space(u32::MAX, Duration::ZERO, false, error), 2, cooldown)
        .with_clock(mono(f.clock.clone()));
    let retry = Retry::new(breaker, attempts)
        .with_clock(mono(f.clock.clone()))
        .with_timer(f.timer.clone())
        .with_backoff(ms(10), ms(10))
        .with_jitter(Arc::new(Upper::default()))
        .with_max_wait(Duration::from_secs(60));
    Kernel::new(Arc::new(retry)).with_clock(f.clock.clone())
}

#[test]
fn a_give_up_behind_an_open_circuit_names_the_failure_that_opened_it() {
    for body in [false, true] {
        let f = Fixture::new();
        // Two transient failures trip the breaker; the third call is its refusal.
        let kernel = retry_over_breaker(&f, down(), 3, ms(50));
        let err = read(&kernel, body).unwrap_err();
        assert_eq!(f.calls(), 2, "the open circuit spared the dependency");
        assert_eq!(
            err.to_string(),
            "gave up after 3 attempts over 20 ms: unavailable: upstream down (transient \
             failure), then retry after 40 ms: circuit open for `urn:dep`"
        );
        // The type and class are unchanged.
        assert!(matches!(err, Error::GaveUp { attempts: 3, .. }), "{err:?}");
        assert_eq!(err.class(), ikigai_core::FailureClass::Transient);
    }
}

#[test]
fn a_give_up_tells_a_timeout_from_a_refused_connection_behind_an_open_circuit() {
    let budget = Error::Timeout("`urn:dep` exceeded 500ms".into());
    let refused = Error::Unavailable("connection refused".into());
    for (error, named) in [
        (
            budget,
            "timeout: `urn:dep` exceeded 500ms (transient failure)",
        ),
        (
            refused,
            "unavailable: connection refused (transient failure)",
        ),
    ] {
        let f = Fixture::new();
        // The overall limit runs out while waiting out the cooldown, as in #4504.
        let breaker =
            CircuitBreaker::new(f.space(u32::MAX, Duration::ZERO, false, error), 2, ms(500))
                .with_clock(mono(f.clock.clone()));
        let retry = Retry::new(breaker, 10)
            .with_clock(mono(f.clock.clone()))
            .with_timer(f.timer.clone())
            .with_backoff(ms(10), ms(10))
            .with_jitter(Arc::new(Upper::default()))
            .with_max_wait(Duration::from_secs(60))
            .with_time_limit(ms(100));
        let kernel = Kernel::new(Arc::new(retry)).with_clock(f.clock.clone());
        let err = read(&kernel, false).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "gave up after 3 attempts over 100 ms: {named}, then retry after 490 ms: \
                 circuit open for `urn:dep`"
            )
        );
    }
}

#[test]
fn a_circuit_open_from_the_first_call_has_nothing_else_to_name() {
    let f = Fixture::new();
    let breaker = CircuitBreaker::new(f.space(u32::MAX, Duration::ZERO, false, down()), 2, ms(500))
        .with_clock(mono(f.clock.clone()));
    let retry = Retry::new(breaker, 10)
        .with_clock(mono(f.clock.clone()))
        .with_timer(f.timer.clone())
        .with_backoff(ms(10), ms(10))
        .with_jitter(Arc::new(Upper::default()))
        .with_max_wait(Duration::from_secs(60))
        .with_time_limit(ms(100));
    let kernel = Kernel::new(Arc::new(retry)).with_clock(f.clock.clone());
    // The first run trips the circuit; the second meets only the open circuit, whose
    // cooldown outlasts the overall limit.
    let _ = read(&kernel, false);
    let err = read(&kernel, false).unwrap_err();
    assert_eq!(f.calls(), 2);
    assert_eq!(
        err.to_string(),
        "gave up after 1 attempt over 100 ms: retry after 410 ms: circuit open for `urn:dep`"
    );
}

/// Read a test's counter clock through core's elapsed host adapter, as a wasm host
/// reads its own elapsed source: governors take a `MonotonicClock`, never a wall `Clock`.
fn mono<C: ikigai_core::Clock + 'static>(clock: std::sync::Arc<C>) -> ikigai_core::MonotonicClock {
    ikigai_core::MonotonicClock::from_host(move || {
        std::time::Duration::from_millis(clock.now().as_millis())
    })
}
