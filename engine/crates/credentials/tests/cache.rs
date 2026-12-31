//! The cache: when it fetches, single flight, refusals and their bound.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dexaflow_engine_credentials::{Attempt, Error, Expiring, Fetch, FetchFuture, Refreshing};

/// Hands out `token-<n>` living `life`, counting fetches; fails with the
/// queued errors first.
struct Counting {
    fetches: Arc<AtomicU32>,
    life: Option<Duration>,
    now: Arc<AtomicU64>,
    fail: Arc<Mutex<Vec<Error>>>,
    delay: Duration,
}

impl Counting {
    fn new(life: Option<Duration>, now: Arc<AtomicU64>) -> Self {
        Self {
            fetches: Arc::new(AtomicU32::new(0)),
            life,
            now,
            fail: Arc::new(Mutex::new(Vec::new())),
            delay: Duration::ZERO,
        }
    }
}

impl Fetch for Counting {
    type Output = String;

    fn kind(&self) -> &'static str {
        "counting"
    }

    fn fetch(&self) -> FetchFuture<'_, String> {
        Box::pin(async move {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            let n = self.fetches.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(e) = self.fail.lock().unwrap().pop() {
                return Err(e);
            }
            let now = UNIX_EPOCH + Duration::from_secs(self.now.load(Ordering::SeqCst));
            Ok(Expiring {
                value: format!("token-{n}"),
                expires_at: self.life.map(|l| now + l),
            })
        })
    }
}

type Rig = (
    Refreshing<Counting>,
    Arc<AtomicU32>,
    Arc<AtomicU64>,
    Arc<Mutex<Vec<Error>>>,
);

fn clocked(life: Option<Duration>) -> Rig {
    let now = Arc::new(AtomicU64::new(1_000_000));
    let f = Counting::new(life, now.clone());
    let fetches = f.fetches.clone();
    let fail = f.fail.clone();
    let n = now.clone();
    let cache = Refreshing::new(f)
        .with_clock(move || UNIX_EPOCH + Duration::from_secs(n.load(Ordering::SeqCst)));
    (cache, fetches, now, fail)
}

fn unavailable() -> Error {
    Error::Unavailable {
        provider: "counting",
        reason: "HTTP 503".to_owned(),
    }
}

fn refused() -> Error {
    Error::Refused {
        provider: "counting",
        status: 401,
        code: Some("invalid_client".to_owned()),
    }
}

#[tokio::test]
async fn a_credential_is_fetched_once_and_reused() {
    let (cache, fetches, _, _) = clocked(Some(Duration::from_secs(3600)));
    assert_eq!(cache.get().await.unwrap().value, "token-1");
    assert_eq!(cache.get().await.unwrap().value, "token-1");
    assert_eq!(fetches.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_credential_is_fetched_again_five_minutes_before_it_expires() {
    let (cache, fetches, now, _) = clocked(Some(Duration::from_secs(3600)));
    cache.get().await.unwrap();
    now.fetch_add(3600 - 301, Ordering::SeqCst);
    assert_eq!(
        cache.get().await.unwrap().value,
        "token-1",
        "outside the skew"
    );
    now.fetch_add(1, Ordering::SeqCst);
    assert_eq!(cache.get().await.unwrap().value, "token-2", "at the skew");
    assert_eq!(fetches.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_short_lived_credential_is_fetched_again_at_half_its_life() {
    let (cache, _, now, _) = clocked(Some(Duration::from_secs(120)));
    cache.get().await.unwrap();
    now.fetch_add(59, Ordering::SeqCst);
    assert_eq!(cache.get().await.unwrap().value, "token-1");
    now.fetch_add(1, Ordering::SeqCst);
    assert_eq!(cache.get().await.unwrap().value, "token-2");
}

#[tokio::test]
async fn a_credential_without_expiry_is_kept_until_invalidated() {
    let (cache, fetches, now, _) = clocked(None);
    let lease = cache.get().await.unwrap();
    now.fetch_add(365 * 86_400, Ordering::SeqCst);
    assert_eq!(cache.get().await.unwrap().value, "token-1");
    assert!(cache.invalidate(lease.generation).await);
    assert_eq!(cache.get().await.unwrap().value, "token-2");
    assert_eq!(fetches.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_callers_share_one_fetch() {
    let wall = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let now = Arc::new(AtomicU64::new(wall));
    let mut f = Counting::new(Some(Duration::from_secs(3600)), now);
    f.delay = Duration::from_millis(50);
    let fetches = f.fetches.clone();
    let cache = Arc::new(Refreshing::new(f));
    let tasks: Vec<_> = (0..16)
        .map(|_| {
            let c = cache.clone();
            tokio::spawn(async move { c.get().await.unwrap().value })
        })
        .collect();
    for t in tasks {
        assert_eq!(t.await.unwrap(), "token-1");
    }
    assert_eq!(fetches.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_old_generation_does_not_drop_a_fresh_credential() {
    let (cache, fetches, _, _) = clocked(None);
    let first = cache.get().await.unwrap();
    assert!(cache.invalidate(first.generation).await);
    let second = cache.get().await.unwrap();
    assert_eq!(second.value, "token-2");
    assert!(
        !cache.invalidate(first.generation).await,
        "a late 401 of the old token"
    );
    assert_eq!(cache.get().await.unwrap().value, "token-2");
    assert_eq!(fetches.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_failed_refresh_keeps_a_credential_that_has_not_expired() {
    let (cache, _, now, fail) = clocked(Some(Duration::from_secs(3600)));
    cache.get().await.unwrap();
    now.fetch_add(3500, Ordering::SeqCst);
    fail.lock().unwrap().push(unavailable());
    assert_eq!(cache.get().await.unwrap().value, "token-1");
    now.fetch_add(1, Ordering::SeqCst);
    assert_eq!(
        cache.get().await.unwrap().value,
        "token-3",
        "tried again after the backoff"
    );
}

#[tokio::test]
async fn a_failed_refresh_of_an_expired_credential_is_an_error() {
    let (cache, _, now, fail) = clocked(Some(Duration::from_secs(3600)));
    cache.get().await.unwrap();
    now.fetch_add(3600, Ordering::SeqCst);
    fail.lock().unwrap().push(unavailable());
    assert_eq!(cache.get().await.unwrap_err(), unavailable());
}

#[tokio::test]
async fn a_refused_refresh_is_not_hidden_by_the_old_credential() {
    let (cache, _, now, fail) = clocked(Some(Duration::from_secs(3600)));
    cache.get().await.unwrap();
    now.fetch_add(3500, Ordering::SeqCst);
    fail.lock().unwrap().push(refused());
    assert_eq!(cache.get().await.unwrap_err(), refused());
}

#[tokio::test]
async fn a_failed_refresh_after_a_401_is_an_error() {
    let (cache, _, _, fail) = clocked(Some(Duration::from_secs(3600)));
    let lease = cache.get().await.unwrap();
    cache.invalidate(lease.generation).await;
    fail.lock().unwrap().push(unavailable());
    assert_eq!(cache.get().await.unwrap_err(), unavailable());
}

#[tokio::test]
async fn call_fetches_a_fresh_credential_after_one_401() {
    let (cache, fetches, _, _) = clocked(None);
    let calls = AtomicU32::new(0);
    let got: Result<String, Error> = cache
        .call(|token| {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    Ok(Attempt::Unauthorized)
                } else {
                    Ok(Attempt::Done(token))
                }
            }
        })
        .await;
    assert_eq!(got.unwrap(), "token-2");
    assert_eq!(fetches.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn call_fails_refused_after_the_fresh_credential_is_refused_too() {
    let (cache, fetches, _, _) = clocked(None);
    let calls = AtomicU32::new(0);
    let got: Result<(), Error> = cache
        .call(|_| {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Ok(Attempt::Unauthorized) }
        })
        .await;
    let err = got.unwrap_err();
    assert!(matches!(err, Error::Refused { status: 401, .. }), "{err:?}");
    assert!(!err.is_retryable());
    assert_eq!(calls.load(Ordering::SeqCst), 2, "two tries, no loop");
    assert_eq!(fetches.load(Ordering::SeqCst), 2);
}

#[test]
fn errors_map_to_the_engine_classes() {
    let e: dexaflow_engine_core::Error = unavailable().into();
    assert!(e.is_retryable());
    let e: dexaflow_engine_core::Error = refused().into();
    assert!(!e.is_retryable());
    let e: dexaflow_engine_core::Error = Error::Invalid {
        provider: "x",
        reason: "y".to_owned(),
    }
    .into();
    assert!(!e.is_retryable());
}

#[test]
fn a_refusal_says_what_to_do_without_a_secret() {
    assert_eq!(
        refused().to_string(),
        "counting: the credential was refused (HTTP 401, invalid_client); fix or rotate the secret"
    );
    let bare = Error::Refused {
        provider: "p",
        status: 403,
        code: None,
    };
    assert_eq!(
        bare.to_string(),
        "p: the credential was refused (HTTP 403); fix or rotate the secret"
    );
}

#[tokio::test]
async fn an_outage_is_retried_with_backoff_not_on_every_call() {
    let (cache, fetches, now, fail) = clocked(Some(Duration::from_secs(3600)));
    cache.get().await.unwrap();
    now.fetch_add(3400, Ordering::SeqCst);
    for _ in 0..10 {
        fail.lock().unwrap().push(unavailable());
    }
    for _ in 0..50 {
        assert_eq!(cache.get().await.unwrap().value, "token-1");
    }
    assert_eq!(
        fetches.load(Ordering::SeqCst),
        2,
        "one failed refresh, then backoff"
    );
    now.fetch_add(1, Ordering::SeqCst);
    cache.get().await.unwrap();
    assert_eq!(
        fetches.load(Ordering::SeqCst),
        3,
        "the first backoff is one second"
    );
    cache.get().await.unwrap();
    now.fetch_add(1, Ordering::SeqCst);
    cache.get().await.unwrap();
    assert_eq!(
        fetches.load(Ordering::SeqCst),
        3,
        "the second backoff is two seconds"
    );
    now.fetch_add(1, Ordering::SeqCst);
    cache.get().await.unwrap();
    assert_eq!(fetches.load(Ordering::SeqCst), 4);
    for _ in 0..20 {
        now.fetch_add(60, Ordering::SeqCst);
        if now.load(Ordering::SeqCst) >= 1_000_000 + 3600 {
            break;
        }
        cache.get().await.unwrap();
    }
    let n = fetches.load(Ordering::SeqCst);
    assert!(
        n <= 8,
        "the backoff is capped at 30 s, not unbounded retries: {n}"
    );
}

#[tokio::test]
async fn a_success_after_an_outage_resets_the_backoff() {
    let (cache, fetches, now, fail) = clocked(Some(Duration::from_secs(3600)));
    cache.get().await.unwrap();
    now.fetch_add(3400, Ordering::SeqCst);
    fail.lock().unwrap().push(unavailable());
    cache.get().await.unwrap();
    now.fetch_add(1, Ordering::SeqCst);
    assert_eq!(cache.get().await.unwrap().value, "token-3");
    now.fetch_add(3400, Ordering::SeqCst);
    fail.lock().unwrap().push(unavailable());
    cache.get().await.unwrap();
    now.fetch_add(1, Ordering::SeqCst);
    cache.get().await.unwrap();
    assert_eq!(
        fetches.load(Ordering::SeqCst),
        5,
        "back to a one second backoff"
    );
}

#[tokio::test]
async fn a_hung_fetch_fails_at_the_fetch_timeout() {
    let now = Arc::new(AtomicU64::new(0));
    let mut f = Counting::new(None, now);
    f.delay = Duration::from_secs(60);
    let cache = Refreshing::new(f).with_fetch_timeout(Duration::from_millis(100));
    let started = std::time::Instant::now();
    let err = cache.get().await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(
        err,
        Error::Unavailable {
            provider: "counting",
            reason: "no answer within 100ms".to_owned()
        }
    );
    assert_eq!(
        dexaflow_engine_credentials::DEFAULT_FETCH_TIMEOUT,
        Duration::from_secs(30)
    );
}
