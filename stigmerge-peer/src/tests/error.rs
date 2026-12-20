use std::sync::Arc;

use tempfile::TempDir;
use tokio::sync::broadcast;
use veilid_core::{DHTSchema, VeilidAPIError, CRYPTO_KIND_VLD0};
use veilnet::connection::{
    testing::{create_test_api, StubAPI, StubRoutingContext},
    RoutingContext,
};

use crate::error::{classify, CancelError, Error, Failure, Unrecoverable};

#[tokio::test]
async fn test_classify() {
    // A simulated DHT write failure, produced through the stub routing context
    // the same way a real write failure would surface.
    let temp_dir = TempDir::new().unwrap();
    let veilid_api = create_test_api(temp_dir.path()).await.unwrap();
    let mut rc = StubRoutingContext::new(StubAPI::new(veilid_api));
    rc.set_dht_value = Arc::new(tokio::sync::Mutex::new(|_key, _subkey, _data, _options| {
        Err(VeilidAPIError::NoConnection {
            message: "simulated write failure".to_string(),
        })
    }));
    let key = rc
        .create_dht_record(CRYPTO_KIND_VLD0, DHTSchema::dflt(1).unwrap(), None)
        .await
        .unwrap()
        .key();
    let dht_write_failure: Error = anyhow::Error::new(
        rc.set_dht_value(key, 0, vec![], None)
            .await
            .expect_err("simulated DHT write failure"),
    )
    .context("set dht value");

    let lagged: Error = broadcast::error::RecvError::Lagged(3).into();

    let cases: Vec<(&str, Error, Failure)> = vec![
        (
            "cancel error",
            anyhow::Error::new(CancelError),
            Failure::Cancelled,
        ),
        (
            "wrapped cancel error",
            anyhow::Error::new(CancelError).context("while syncing"),
            Failure::Cancelled,
        ),
        (
            "unrecoverable",
            anyhow::Error::new(Unrecoverable::new("corrupt record")),
            Failure::Permanent,
        ),
        (
            "veilid shutdown",
            anyhow::Error::new(VeilidAPIError::Shutdown),
            Failure::Permanent,
        ),
        (
            "veilid unimplemented",
            anyhow::Error::new(VeilidAPIError::Unimplemented {
                message: "not on this platform".to_string(),
            }),
            Failure::Permanent,
        ),
        (
            "veilid timeout",
            anyhow::Error::new(VeilidAPIError::Timeout),
            Failure::Transient,
        ),
        (
            "veilid try again",
            anyhow::Error::new(VeilidAPIError::TryAgain {
                message: "retry later".to_string(),
            }),
            Failure::Transient,
        ),
        ("lagged receiver", lagged, Failure::Transient),
        ("dht write failure", dht_write_failure, Failure::Transient),
        (
            "plain io error",
            anyhow::Error::new(std::io::Error::other("broken pipe")),
            Failure::Transient,
        ),
    ];
    for (name, err, expected) in cases {
        assert_eq!(classify(&err), expected, "case: {name}");
    }
}
