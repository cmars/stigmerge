use std::{io::Write, sync::Arc};

use tempfile::NamedTempFile;
use veilid_core::{DHTSchema, RecordKey, CRYPTO_KIND_VLD0};
use veilnet::connection::{testing::StubRoutingContext, RoutingContext};

use crate::proto::{Encoder, HaveMapRef, Header, PeerMapRef};

pub mod error;
pub mod fault;

pub fn temp_file(pattern: u8, count: usize) -> NamedTempFile {
    let mut tempf = NamedTempFile::new().expect("temp file");
    let contents = vec![pattern; count];
    tempf
        .write_all(contents.as_slice())
        .expect("write temp file");
    tempf
}

/// ValueData has no public constructor. Populate local records and replay their
/// values so resolver reads can be observed without contacting the network.
/// Returns the share key and the have-map key it advertises; `calls` records
/// every DHT value read the resolver makes.
pub(crate) async fn stub_share_reads(
    real_rc: veilid_core::RoutingContext,
    rc: &mut StubRoutingContext,
    index: &stigmerge_fileindex::Index,
    peer_map: Option<PeerMapRef>,
    calls: Arc<std::sync::Mutex<Vec<(RecordKey, u32)>>>,
) -> (RecordKey, RecordKey) {
    let share = rc
        .create_dht_record(CRYPTO_KIND_VLD0, DHTSchema::dflt(2).unwrap(), None)
        .await
        .unwrap()
        .key();
    let have = rc
        .create_dht_record(CRYPTO_KIND_VLD0, DHTSchema::dflt(1).unwrap(), None)
        .await
        .unwrap()
        .key();
    let index_bytes = index.encode().expect("encode index");
    let mut header = Header::from_index(index, &index_bytes, &[0xde, 0xad, 0xbe, 0xef]);
    header.set_have_map(HaveMapRef::new(have.clone(), 1));
    if let Some(peer_map) = peer_map {
        header.set_peer_map(peer_map);
    }
    let mut values = std::collections::HashMap::new();
    for (key, subkey, bytes) in [
        (&share, 0, header.encode().expect("encode header")),
        (&share, 1, index_bytes),
        (&have, 0, vec![0u8; 100]),
    ] {
        real_rc
            .set_dht_value(key.clone(), subkey, bytes, None)
            .await
            .unwrap();
        let value = real_rc
            .get_dht_value(key.clone(), subkey, false)
            .await
            .unwrap()
            .expect("local DHT value");
        values.insert((key.clone(), subkey), value);
    }
    rc.get_dht_value = Arc::new(tokio::sync::Mutex::new(move |key: RecordKey, subkey, _| {
        calls.lock().unwrap().push((key.clone(), subkey));
        Ok(values.get(&(key, subkey)).cloned())
    }));
    (share, have)
}
