//! The one cache every credential goes through.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tokio::sync::Mutex;

use crate::Error;
use crate::trace;

/// How long before its expiry a credential is fetched again, at most. A
/// credential that lives less than twice this is fetched again at half its
/// life.
pub const DEFAULT_SKEW: Duration = Duration::from_mins(5);

/// How long one fetch may take before it fails as unavailable. Every
/// caller waits on the one fetch in flight, so a hung identity provider
/// must not hold them longer than this.
pub const DEFAULT_FETCH_TIMEOUT: Duration = Duration::from_secs(30);

/// The first wait after a failed refresh that kept the old credential; it
/// doubles with each failure in a row, up to [`MAX_BACKOFF`].
const FIRST_BACKOFF: Duration = Duration::from_secs(1);

/// The longest wait between refresh attempts during an outage.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// A credential and when it stops being accepted.
#[derive(Debug, Clone)]
pub struct Expiring<T> {
    /// The credential.
    pub value: T,
    /// When the service stops accepting it; `None` for one that does not
    /// expire on its own.
    pub expires_at: Option<SystemTime>,
}

/// The future a [`Fetch`] returns.
pub type FetchFuture<'a, T> = Pin<Box<dyn Future<Output = Result<Expiring<T>, Error>> + Send + 'a>>;

/// Gets a fresh credential from wherever it comes from.
pub trait Fetch: Send + Sync {
    /// The credential.
    type Output: Clone + Send + Sync;

    /// The fetcher's kind, for spans and errors (`snowflake_key_pair`,
    /// `databricks_oauth_m2m`, ...).
    fn kind(&self) -> &'static str;

    /// Fetches a credential now.
    fn fetch(&self) -> FetchFuture<'_, Self::Output>;
}

/// A credential handed out by [`Refreshing::get`], with the generation to
/// name when the service refuses it.
#[derive(Clone)]
pub struct Lease<T> {
    /// The credential.
    pub value: T,
    /// Which fetch it came from.
    pub generation: u64,
}

impl<T> fmt::Debug for Lease<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lease")
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

/// What one call with a credential came to, for [`Refreshing::call`].
#[derive(Debug)]
pub enum Attempt<R> {
    /// The call is done.
    Done(R),
    /// The service answered 401: the credential is no longer accepted.
    Unauthorized,
}

struct Cached<T> {
    value: T,
    fetched_at: SystemTime,
    expires_at: Option<SystemTime>,
}

struct State<T> {
    current: Option<Cached<T>>,
    generation: u64,
    stale: bool,
    failures: u32,
    retry_at: Option<SystemTime>,
}

type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// A credential fetched on first use, fetched again before it expires or
/// after the service refused it, with one fetch at a time.
pub struct Refreshing<F: Fetch> {
    fetcher: F,
    state: Mutex<State<F::Output>>,
    skew: Duration,
    fetch_timeout: Duration,
    clock: Clock,
}

impl<F: Fetch> fmt::Debug for Refreshing<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Refreshing")
            .field("kind", &self.fetcher.kind())
            .field("skew", &self.skew)
            .finish_non_exhaustive()
    }
}

impl<F: Fetch> Refreshing<F> {
    /// Caches what `fetcher` fetches.
    #[must_use]
    pub fn new(fetcher: F) -> Self {
        Self {
            fetcher,
            state: Mutex::new(State {
                current: None,
                generation: 0,
                stale: false,
                failures: 0,
                retry_at: None,
            }),
            skew: DEFAULT_SKEW,
            fetch_timeout: DEFAULT_FETCH_TIMEOUT,
            clock: Arc::new(SystemTime::now),
        }
    }

    /// Fetches again `skew` before the expiry instead of [`DEFAULT_SKEW`].
    #[must_use]
    pub const fn with_skew(mut self, skew: Duration) -> Self {
        self.skew = skew;
        self
    }

    /// Fails a fetch that takes longer than `timeout` instead of
    /// [`DEFAULT_FETCH_TIMEOUT`].
    #[must_use]
    pub const fn with_fetch_timeout(mut self, timeout: Duration) -> Self {
        self.fetch_timeout = timeout;
        self
    }

    /// Reads the time from `clock`, for tests.
    #[must_use]
    pub fn with_clock(mut self, clock: impl Fn() -> SystemTime + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// The fetcher's kind.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        self.fetcher.kind()
    }

    /// A credential the service still accepts.
    ///
    /// Fetches when there is none yet, when the current one is within the
    /// skew of its expiry, or after [`Refreshing::invalidate`]. Concurrent
    /// callers wait for the one fetch. When a refresh fails for a reason a
    /// retry may fix and the current credential has not expired yet, the
    /// current one is handed out, and the next attempt waits a backoff
    /// that starts at one second and doubles up to thirty, so an outage
    /// costs a bounded number of requests. A fetch that does not finish
    /// within the fetch timeout fails as unavailable.
    ///
    /// # Errors
    ///
    /// The fetcher's error when no usable credential is left.
    pub async fn get(&self) -> Result<Lease<F::Output>, Error> {
        let mut st = self.state.lock().await;
        let now = (self.clock)();
        let reason = match &st.current {
            None => "initial",
            Some(_) if st.stale => "invalidated",
            Some(c) if self.due(c, now) && st.retry_at.is_none_or(|t| now >= t) => "expiring",
            Some(c) => {
                return Ok(Lease {
                    value: c.value.clone(),
                    generation: st.generation,
                });
            }
        };
        let fetched = match tokio::time::timeout(self.fetch_timeout, self.fetcher.fetch()).await {
            Ok(r) => r,
            Err(_) => Err(Error::unavailable(
                self.fetcher.kind(),
                format!("no answer within {:?}", self.fetch_timeout),
            )),
        };
        trace::record(self.fetcher.kind(), reason, fetched.as_ref().map(|_| ()));
        match fetched {
            Ok(e) => {
                st.generation += 1;
                st.stale = false;
                st.failures = 0;
                st.retry_at = None;
                let value = e.value.clone();
                st.current = Some(Cached {
                    value: e.value,
                    fetched_at: now,
                    expires_at: e.expires_at,
                });
                Ok(Lease {
                    value,
                    generation: st.generation,
                })
            }
            Err(err) => {
                if err.is_retryable()
                    && !st.stale
                    && let Some(c) = &st.current
                    && c.expires_at.is_none_or(|x| now < x)
                {
                    let value = c.value.clone();
                    st.failures = st.failures.saturating_add(1);
                    let backoff = FIRST_BACKOFF
                        .saturating_mul(1 << (st.failures - 1).min(5))
                        .min(MAX_BACKOFF);
                    st.retry_at = Some(now + backoff);
                    return Ok(Lease {
                        value,
                        generation: st.generation,
                    });
                }
                Err(err)
            }
        }
    }

    /// Drops the credential of `generation` after the service refused it,
    /// so the next [`Refreshing::get`] fetches. A generation older than the
    /// current one is ignored: another caller already got a fresh one.
    /// Returns whether it dropped the credential.
    pub async fn invalidate(&self, generation: u64) -> bool {
        let mut st = self.state.lock().await;
        if st.generation == generation && st.current.is_some() {
            st.stale = true;
            true
        } else {
            false
        }
    }

    /// Runs `op` with a credential; when the service answers 401, drops it,
    /// fetches a fresh one and runs `op` once more. A second 401 is
    /// [`Error::Refused`]: the fresh credential was refused too, so the
    /// call fails the same way on every retry instead of looping.
    ///
    /// # Errors
    ///
    /// The fetcher's error, `op`'s error, or [`Error::Refused`] after two
    /// refusals.
    pub async fn call<R, E, Op, Fut>(&self, op: Op) -> Result<R, E>
    where
        Op: Fn(F::Output) -> Fut,
        Fut: Future<Output = Result<Attempt<R>, E>>,
        E: From<Error>,
    {
        let lease = self.get().await?;
        if let Attempt::Done(r) = op(lease.value).await? {
            return Ok(r);
        }
        self.invalidate(lease.generation).await;
        let fresh = self.get().await?;
        match op(fresh.value).await? {
            Attempt::Done(r) => Ok(r),
            Attempt::Unauthorized => Err(Error::Refused {
                provider: self.fetcher.kind(),
                status: 401,
                code: None,
            }
            .into()),
        }
    }

    fn due(&self, c: &Cached<F::Output>, now: SystemTime) -> bool {
        let Some(expires_at) = c.expires_at else {
            return false;
        };
        let life = expires_at.duration_since(c.fetched_at).unwrap_or_default();
        let lead = self.skew.min(life / 2);
        expires_at
            .checked_sub(lead)
            .is_none_or(|refresh_at| now >= refresh_at)
    }
}
