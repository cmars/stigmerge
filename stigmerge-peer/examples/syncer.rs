//! Example: fetch a file and keep seeding it
//! This example doesn't support swarm fetching from gossip-discovered peers.
//! It also isn't have-map aware.
//!
//! Those will be built in followup examples, as we incrementally build up to a
//! fully-autonomous swarming peer.
//!
//! However, you can daisy-chain syncers off an initial share with this example, like this:
//! - Peer 1 seeds a file at share_key_1
//! - Peer 2 fetches from share_key_1, publishing at share_key_2
//! - Peer 3 fetches from share_key_2, etc...
#![recursion_limit = "256"]

use std::path::PathBuf;

use clap::Parser;
use path_absolutize::Absolutize;
use stigmerge_fileindex::Indexer;
use stigmerge_peer::content_addressable::ContentAddressable;
use stigmerge_peer::fetcher::Fetcher;
use stigmerge_peer::peer_gossip::{advertise_peer_handler, PeerGossip};
use stigmerge_peer::piece_verifier::PieceVerifier;
use stigmerge_peer::seeder::{block_request_handler, Seeder};
use stigmerge_peer::share_announcer::{
    dead_routes_update_handler as announcer_dead_routes_handler, ShareAnnouncer,
};
use stigmerge_peer::share_resolver::{
    dead_routes_update_handler as resolver_dead_routes_handler, ShareResolver,
};
use stigmerge_peer::{new_connection, Error, Retry};
use tokio::select;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};
use veilid_core::RecordKey;
use veilnet::Connection;

/// Syncer CLI arguments
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// The index digest to fetch
    #[arg(help = "The index digest to fetch")]
    want_index_digest: Option<String>,

    #[arg(long = "seed", short = 's', help = "File to seed")]
    seed_path: Option<PathBuf>,

    #[arg(default_value = ".", help = "Directory containing file share")]
    share_path: PathBuf,

    #[arg(long = "peer", short = 'p', help = "Remote share key to fetch from")]
    share_keys: Vec<String>,

    #[arg(
        default_value = "50",
        long = "fetchers",
        help = "Number of concurrent fetchers"
    )]
    fetchers: usize,
}

#[tokio::main]
async fn main() -> std::result::Result<(), Error> {
    tracing_subscriber::fmt::init();

    // Parse command line arguments
    let args = Args::parse();

    if args.seed_path.is_some() && args.want_index_digest.is_some() {
        return Err(Error::msg("cannot use --seed with index digest"));
    }

    let root = match args.seed_path {
        Some(ref path) => path
            .absolutize()?
            .parent()
            .ok_or(Error::msg("expected parent directory"))?
            .to_path_buf(),
        None => args.share_path,
    };

    // Set up Veilid connection
    let state_dir = tempfile::tempdir()?;
    let conn = new_connection(state_dir.path().to_str().unwrap(), None).await?;
    let cancel = CancellationToken::new();
    let retry = Retry::default();

    let mut tasks = JoinSet::new();

    // Set up share resolver for bootstrap
    let (resolver_dead_routes_handler, resolver_dead_routes_rx) =
        resolver_dead_routes_handler(cancel.child_token());
    veilnet::Connection::add_update_handler(&conn, resolver_dead_routes_handler);
    let share_resolver = ShareResolver::new_task(conn.clone(), &root, [0u8; 32]);
    let resolver_task = share_resolver.task_future(
        cancel.clone(),
        retry.clone(),
        std::sync::Arc::new(resolver_dead_routes_rx),
    );
    tasks.spawn(resolver_task);

    // Resolve bootstrap share keys and want_index_digest
    let mut index = None;
    if let Some(ref want_index_digest) = args.want_index_digest {
        for share_key_str in args.share_keys.iter() {
            let share_key: RecordKey = share_key_str.parse()?;
            let want_index_digest = hex::decode(want_index_digest.clone())?;
            let want_index_digest: [u8; 32] = want_index_digest
                .try_into()
                .map_err(|_| Error::msg("Invalid digest length"))?;

            // Resolve the index from the bootstrap peer
            let mut remote_share = share_resolver.add_share(&share_key).await?;
            if remote_share.index.digest()? == want_index_digest {
                index = Some(remote_share.index);
                break;
            } else {
                return Err(Error::msg(
                    "remote share does not match wanted index digest",
                ));
            }
        }
    }

    let mut index = match index {
        Some(index) => index,
        None => {
            // If an index wasn't resolved, and we didn't bail on an error,
            // then assume a want_index_digest and share_keys weren't provided.
            // So we're a lone seeder, starting a new share.
            let indexer = Indexer::from_file(
                args.seed_path
                    .ok_or(Error::msg("expected seed path"))?
                    .as_path(),
            )
            .await?;
            indexer.index().await?
        }
    };
    let index_digest = index.digest()?;
    info!(index_digest = hex::encode(index_digest));

    // Announce our own share of the index
    let announcer_handler_token = cancel.child_token();
    let (announcer_dead_routes_handler, announcer_dead_routes_rx) =
        announcer_dead_routes_handler(announcer_handler_token.clone());
    veilnet::Connection::add_update_handler(&conn, announcer_dead_routes_handler);
    let share_announcer = ShareAnnouncer::new(
        announcer_handler_token,
        retry.clone(),
        conn.clone(),
        index.clone(),
        std::sync::Arc::new(announcer_dead_routes_rx),
    )
    .await?;
    let share_info = share_announcer.share_info().await;
    tasks.spawn(share_announcer.run());

    info!("announced share, key: {:?}", share_info.key);

    // Set up piece verifier
    let piece_verifier =
        PieceVerifier::new(std::sync::Arc::new(tokio::sync::RwLock::new(index.clone()))).await;

    // Set up seeder
    let (block_req_handler, block_request_rx) = block_request_handler(cancel.child_token());
    veilnet::Connection::add_update_handler(&conn, block_req_handler);
    let seeder = Seeder::new(
        conn.clone(),
        share_info.clone(),
        piece_verifier.clone(),
        std::sync::Arc::new(block_request_rx),
    )
    .await?;
    tasks.spawn(seeder.run(cancel.clone(), retry.clone()));

    // Add bootstrap shares for fetching
    let mut initial_shares = vec![];
    for share_key_str in args.share_keys.iter() {
        let share_key: RecordKey = share_key_str.parse()?;
        let remote_share = share_resolver.add_share(&share_key).await?;
        initial_shares.push(remote_share);
    }

    let (advertise_peer_handler, advertise_peer_rx) = advertise_peer_handler();
    veilnet::Connection::add_update_handler(&conn, advertise_peer_handler);
    let peer_gossip = PeerGossip::new(
        conn.clone(),
        share_info.clone(),
        share_resolver.clone(),
        std::sync::Arc::new(advertise_peer_rx),
    )
    .await?;
    tasks.spawn(peer_gossip.run(cancel.clone(), retry.clone()));

    // Create and run fetcher
    let fetcher = Fetcher::new(
        conn.clone(),
        share_info.clone(),
        piece_verifier.clone(),
        share_resolver,
        initial_shares,
    )
    .await;

    info!("Starting fetch...");

    // Run the fetcher until completion
    let fetcher_future = async {
        let retry = Retry::default();
        fetcher.run(cancel.clone(), retry).await
    };

    info!("Seeding until ctrl-c...");

    // Keep seeding until ctrl-c
    select! {
        _ = tokio::signal::ctrl_c() => {
            info!("Received ctrl-c, shutting down...");
            cancel.cancel();
        }
        fetch_res = fetcher_future => {
            match fetch_res {
                Ok(()) => info!("fetch complete, key={:?}", share_info.key),
                Err(e) => {
                    error!("fetch failed: {:?}", e);
                    cancel.cancel();
                }
            }
        }
    }

    // Clean up
    tasks.spawn(async move { conn.close().await.map_err(|e| e.into()) });
    tasks
        .join_all()
        .await
        .into_iter()
        .collect::<anyhow::Result<()>>()?;
    Ok(())
}
