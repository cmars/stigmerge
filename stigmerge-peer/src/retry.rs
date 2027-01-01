use std::sync::Arc;

use backoff::{backoff::Backoff, ExponentialBackoff};
use tokio::sync::Mutex;

#[derive(Clone)]
pub struct Retry(pub Arc<Mutex<dyn Backoff + Send + Sync>>);

impl Default for Retry {
    fn default() -> Retry {
        Self(Arc::new(Mutex::new(ExponentialBackoff::default())))
    }
}

#[macro_export]
macro_rules! backoff_retry {
    ($cancel:expr, $retry:expr, $attempt:block, $exhausted:block) => {
        {
            let mut _final_result = Ok(());
            let mut _attempt = 0u32;
            loop {
                // The attempt is cancel-aware: when the token fires while an
                // attempt is in flight, the attempt future is dropped, which
                // releases any `tokio::sync::Mutex` guard it held, and the
                // task returns CancelError instead of hanging on a stuck await.
                let _result = tokio::select! {
                    res = async {
                        $attempt
                        Ok::<(), backoff::Error<$crate::Error>>(())
                    } => res,
                    _ = $cancel.cancelled() => {
                        _final_result = Err($crate::CancelError.into());
                        break;
                    }
                };
                match _result {
                    Ok(()) => {
                        if _attempt > 0 {
                            tracing::info!(attempt = _attempt, "retry successful");
                        }
                        _final_result = Ok(());
                        break;
                    }
                    Err(backoff::Error::Permanent(err)) => {
                        _final_result = Err(err);
                        break;
                    }
                    Err(backoff::Error::Transient { err, retry_after }) => {
                        // The Retry is shared between tasks, so hold its lock
                        // only to pick the delay, never while sleeping.
                        let _delay = {
                            let mut _retry = $retry.0.lock().await;
                            if _attempt == 0 {
                                // A backoff gives up once too much time has
                                // passed since its last reset. Measure that
                                // from this operation's first failure, not
                                // from when the Retry was created.
                                _retry.reset();
                            }
                            retry_after.or(_retry.next_backoff())
                        };
                        match _delay {
                            Some(delay) => {
                                _attempt += 1;
                                tracing::warn!(?delay, attempt = _attempt, "retrying");
                                tokio::select! {
                                    _ = $cancel.cancelled() => {
                                        _final_result = Err($crate::CancelError.into());
                                        break;
                                    }
                                    _ = tokio::time::sleep(delay) => {}
                                };
                            }
                            None => {
                                $exhausted
                                _final_result = Err(err);
                                $retry.0.lock().await.reset();
                                break;
                            }
                        }
                    }
                }
            }
            _final_result
        }
    };
    ($cancel:expr, $retry:expr, $attempt:block) => {
        backoff_retry!($cancel, $retry, $attempt, {})
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use backoff::ExponentialBackoffBuilder;
    use tokio::sync::Mutex;
    use tokio_util::sync::CancellationToken;

    use crate::{Error, Result};

    use super::Retry;

    fn retry_with(interval: Duration, max_elapsed: Duration) -> Retry {
        Retry(Arc::new(Mutex::new(
            ExponentialBackoffBuilder::new()
                .with_initial_interval(interval)
                .with_max_interval(interval)
                .with_randomization_factor(0.0)
                .with_max_elapsed_time(Some(max_elapsed))
                .build(),
        )))
    }

    /// Run an operation that fails transiently `failures` times, returning
    /// the outcome and how many times it was attempted.
    async fn fail_times(retry: &Retry, failures: usize) -> (Result<()>, usize) {
        let cancel = CancellationToken::new();
        let calls = AtomicUsize::new(0);
        let res = backoff_retry!(cancel, retry, {
            if calls.fetch_add(1, Ordering::SeqCst) < failures {
                return Err(backoff::Error::transient(Error::msg("transient")));
            }
        });
        (res, calls.load(Ordering::SeqCst))
    }

    #[tokio::test]
    async fn retries_after_shared_backoff_was_idle_past_its_max_elapsed_time() {
        let retry = retry_with(Duration::from_millis(1), Duration::from_millis(200));
        tokio::time::sleep(Duration::from_millis(300)).await;

        let (res, calls) = fail_times(&retry, 1).await;
        res.expect("retried and succeeded");
        assert_eq!(calls, 2);
    }

    #[tokio::test]
    async fn gives_up_when_failures_outlast_max_elapsed_time() {
        let retry = retry_with(Duration::from_millis(20), Duration::from_millis(100));
        // Land the first failure past the window: only a reset on that failure
        // lets the operation retry instead of giving up on the first draw.
        tokio::time::sleep(Duration::from_millis(200)).await;

        let (res, calls) = fail_times(&retry, usize::MAX).await;
        res.expect_err("gave up");
        assert!(calls > 1, "retried before giving up, got {calls} calls");
    }

    #[tokio::test]
    async fn does_not_hold_lock_while_backing_off() {
        let retry = retry_with(Duration::from_millis(500), Duration::from_secs(60));
        let task = {
            let retry = retry.clone();
            tokio::spawn(async move { fail_times(&retry, 1).await })
        };

        // The task is now sleeping before its second attempt.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            retry.0.try_lock().is_ok(),
            "retry lock is held during backoff"
        );

        let (res, calls) = task.await.expect("join");
        res.expect("retried and succeeded");
        assert_eq!(calls, 2);
    }
}
