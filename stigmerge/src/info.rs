use std::{path::Path, sync::Arc};

use anyhow::Result;
use stigmerge_peer::{
    record::{StableHaveMap, StablePeersRecord},
    share_resolver::{dead_routes_update_handler, ShareResolver},
    Retry,
};
use tokio_util::sync::CancellationToken;
use veilnet::Connection;

pub(crate) async fn share_info<C: Connection + Clone + Send + Sync + 'static>(
    cancel: CancellationToken,
    mut conn: C,
    share_key: &str,
    path: &Path,
) -> Result<()> {
    {
        conn.require_attachment().await?;
    }
    let retry = Retry::default();
    let (dead_routes_handler, dead_routes_rx) = dead_routes_update_handler(cancel.child_token());
    conn.add_update_handler(dead_routes_handler);
    // The info command reports whatever share the key names: no wanted index
    // digest, so the resolver accepts any share.
    let share_resolver = ShareResolver::new_task(conn.clone(), path, [0u8; 32]);
    let resolver_task =
        share_resolver.task_future(cancel.child_token(), retry, Arc::new(dead_routes_rx));
    let remote_share = share_resolver.add_share(&share_key.parse()?).await?;

    #[derive(Debug)]
    #[allow(dead_code)]
    struct Info {
        key: String,
        index_digest: String,
        route_id: String,
        payload_digest: String,
        payload_length: usize,
        files: Vec<String>,
        peer_map_key: Option<String>,
        have_map_key: Option<String>,
    }

    let info = Info {
        key: remote_share.key.to_string(),
        index_digest: hex::encode(remote_share.index_digest),
        route_id: remote_share.route_id.to_string(),
        payload_digest: hex::encode(remote_share.index.payload().digest()),
        payload_length: remote_share.index.payload().length(),
        files: remote_share
            .index
            .files()
            .iter()
            .map(|f| f.path().to_string_lossy().to_string())
            .collect(),
        peer_map_key: remote_share
            .header
            .peer_map()
            .map(|pm| pm.key().to_string()),
        have_map_key: remote_share
            .header
            .have_map()
            .map(|hm| hm.key().to_string()),
    };
    println!("{:#?}", info);

    if let Some(peer_map_ref) = remote_share.header.peer_map() {
        match StablePeersRecord::new_remote(&mut conn, peer_map_ref.key()).await {
            Ok(mut peers_record) => {
                peers_record.load_peers(&mut conn).await?;
                let peers = peers_record
                    .known_peers()
                    .map(|p| p.0.to_string())
                    .collect::<Vec<_>>();
                println!("peers: {:#?}", peers);
            }
            Err(err) => {
                println!(
                    "failed to load peers from {:?}: {:?}",
                    peer_map_ref.key(),
                    err
                );
            }
        }
    }

    if let Some(have_map_ref) = remote_share.header.have_map() {
        match StableHaveMap::read_remote(&mut conn, have_map_ref.key(), &remote_share.index).await {
            Ok(piece_map) => {
                let have_count = piece_map.iter().count();
                println!(
                    "have pieces: {} of {}",
                    have_count,
                    remote_share.index.payload().pieces().len()
                );
            }
            Err(err) => {
                println!(
                    "failed to load have-map from {:?}: {:?}",
                    have_map_ref.key(),
                    err
                );
            }
        }
    }

    cancel.cancel();
    conn.close().await?;
    resolver_task.await?;
    Ok(())
}
