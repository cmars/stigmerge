//! Fault-injection tests pinning the resilience mechanisms this sprint adds.

use std::sync::Arc;
use std::time::Duration;

use tempfile::TempDir;
use tokio_util::sync::CancellationToken;
use veilid_core::{BareRecordKey, CRYPTO_KIND_VLD0, RecordKey};
use veilnet::connection::{
    testing::{create_test_api, StubAPI, StubRoutingContext},
    RoutingContext,
};

use crate::{is_cancelled, Retry};

/// A stub API call that never completes must not hang the retry task: when the
/// cancel token fires, `backoff_retry!` interrupts the in-flight attempt and
/// the task returns a cancellation error within a bound.
#[tokio::test]
async fn test_retry_cancel_interrupts_hung_attempt() {
    let temp_dir = TempDir::new().unwrap();
    let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
    let mut rc = StubRoutingContext::new(StubAPI::new(veilid_api));

    // The attempt calls set_dht_value, but the call can never complete: this
    // test holds the stub's mutex below, so the call hangs at lock acquisition
    // — the "stuck holder" hang mode from the design.
    rc.set_dht_value = Arc::new(tokio::sync::Mutex::new(|_key, _subkey, _data, _options| {
        panic!("stub set_dht_value must not be reached")
    }));
    let key = RecordKey::new(CRYPTO_KIND_VLD0, BareRecordKey::default());

    // Hold the stub mutex so the attempt's API call hangs behind it.
    let stuck_mutex = rc.set_dht_value.clone();
    let stuck_holder = stuck_mutex.lock().await;

    let cancel = CancellationToken::new();
    let retry = Retry::default();
    let task_cancel = cancel.clone();
    let task = tokio::spawn(async move {
        backoff_retry!(task_cancel, retry, {
            rc.set_dht_value(key.clone(), 0, vec![], None)
                .await
                .map_err(anyhow::Error::new)?;
        })
    });

    // Give the attempt time to reach the hang point, then cancel.
    tokio::time::sleep(Duration::from_millis(100)).await;
    cancel.cancel();

    // Cancellation must end the task within a bound, with a cancellation error.
    let err = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("retry task must not outlive cancellation")
        .expect("retry task must not panic")
        .expect_err("hung attempt must be interrupted by cancellation");
    assert!(is_cancelled(&err), "expected a cancellation error, got: {err:?}");

    drop(stuck_holder);
}