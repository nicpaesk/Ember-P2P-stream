//! Adapter to Ember. UI commands and the addon share admission, the file
//! index and the exact tracker registered by MultiSourceDownload.
use super::catalog::Video;
use crate::{
    app_state::AppState,
    commands::{search::enrich_results_with_batch, transfers},
    host::{AppHandle, Manager},
    network::{
        ed2k::{multi_source::SharedTrackerRegistry, part_tracker::PartTracker},
        NetworkCommand, SearchMethod,
    },
    search::merge::{merge_search_vecs, ORIGIN_LOCAL},
    types::{SearchResult, Transfer, TransferDirection, TransferStatus},
};
use futures::future::BoxFuture;
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot, RwLock};

pub(super) enum Location {
    Pending,
    Partial(Arc<RwLock<PartTracker>>, Vec<String>),
    Complete(PathBuf, Vec<String>),
}

pub(super) trait Backend: Send + Sync {
    fn search<'a>(&'a self, query: &'a str, deadline: Duration) -> BoxFuture<'a, Vec<Video>>;
    /// Called only on playback GET under the admission mutex.
    fn admit<'a>(&'a self, video: &'a Video) -> BoxFuture<'a, Option<String>>;
    fn locate<'a>(&'a self, video: &'a Video, id: &'a str) -> BoxFuture<'a, Location>;
}

pub(super) struct Ember(pub AppHandle);

/// Unlike the Web UI's final command reply (Kad only), each leg feeds the
/// same bounded channel, including late TCP, UDP and native DHT results.
pub(super) async fn collect(
    tx: &mpsc::Sender<NetworkCommand>,
    query: &str,
    deadline: Duration,
) -> Vec<SearchResult> {
    let request_id = rand::random::<u64>() | 1 << 63;
    let (batches, mut rx) = mpsc::channel(24);
    let (reply, _) = oneshot::channel();
    if tx
        .try_send(NetworkCommand::SearchFiles {
            query: query.to_owned(),
            method: SearchMethod::Global,
            request_id,
            batches: Some(batches),
            tx: reply,
            search_filters: None,
            related_hashes: vec![],
            exclude_hashes: vec![],
            owned_hashes: vec![],
        })
        .is_err()
    {
        return vec![];
    }
    let mut rows = Vec::new();
    let _ = tokio::time::timeout(deadline, async {
        while let Some(batch) = rx.recv().await {
            rows.extend(batch.into_iter().take(4096 - rows.len()));
            if rows.len() >= 4096 {
                break;
            }
        }
    })
    .await;
    drop(rx);
    let _ = tx.try_send(NetworkCommand::CancelSearch { request_id });
    rows
}

fn visible(t: &Transfer) -> bool {
    t.direction == TransferDirection::Download
        && !crate::sharing::feed_files::is_internal_fetch(&t.id)
        && !crate::sharing::feed_downloads::is_feed_download(&t.id)
}

fn matches(t: &Transfer, video: &Video) -> bool {
    visible(t)
        && t.total_size == video.size
        && t.file_hash.eq_ignore_ascii_case(&hex::encode(video.hash))
        && t.ember_file_hash
            .as_ref()
            .is_none_or(|h| video.ember.is_empty() || h.eq_ignore_ascii_case(&video.ember))
}

fn transfer_location(
    transfer: Transfer,
    trackers: &SharedTrackerRegistry,
    roots: Vec<String>,
) -> Option<Location> {
    if transfer.status == TransferStatus::Completed {
        if let Some(path) = transfer.completed_path {
            return Some(Location::Complete(path.into(), roots));
        }
    }
    // As in Ember's Preview command, a trusted AICH master from a link
    // or collection requires final verification, even for a verified part.
    if transfer.expected_aich.is_some() {
        return Some(Location::Pending);
    }
    let tracker = trackers.lock().get(&transfer.id).cloned()?;
    Some(Location::Partial(tracker, roots))
}

pub(super) fn merge(rows: Vec<SearchResult>, local: Vec<SearchResult>) -> Vec<Video> {
    let valid = |mut r: SearchResult| {
        if r.is_spam
            || r.file.size == 0
            || !super::catalog::safe_video(&r.file.name)
            || r.file.hash.len() != 32
            || !r.file.hash.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return None;
        }
        r.file.hash.make_ascii_lowercase();
        Some(r)
    };
    let rows = rows.into_iter().filter_map(valid).collect();
    let local = local.into_iter().filter_map(valid).collect();
    merge_search_vecs(rows, local)
        .into_iter()
        .filter_map(|r| {
            let local = r.result_origin.contains(ORIGIN_LOCAL);
            let mut sources: Vec<_> = r
                .source_addresses
                .into_iter()
                .filter(|a| {
                    a.parse::<std::net::SocketAddrV4>().is_ok_and(|a| {
                        a.port() != 0 && !crate::security::is_private_ip((*a.ip()).into())
                    })
                })
                .take(64)
                .collect();
            sources.sort();
            sources.dedup();
            Video::new(
                &r.file.hash,
                r.file.size,
                r.file.name,
                r.file.ember_file_hash,
                sources,
                r.availability,
                r.result_origin,
                if local {
                    "Library".into()
                } else {
                    String::new()
                },
                local,
            )
        })
        .collect()
}

impl Backend for Ember {
    fn search<'a>(&'a self, query: &'a str, deadline: Duration) -> BoxFuture<'a, Vec<Video>> {
        Box::pin(async move {
            let state = self.0.state::<AppState>();
            let mut rows = collect(&state.network_tx, query, deadline).await;
            let keywords = crate::search::query::parse(query)
                .map(|e| e.positive_terms())
                .unwrap_or_default();
            enrich_results_with_batch(&mut rows, &state, &keywords, None, true, None).await;
            let local = state
                .local_index
                .read()
                .await
                .search_with_filters(query, None, None, None, None);
            let mut hits = merge(rows, local);
            let transfers = state.transfer_manager.read().await.get_all();
            let cap = state
                .config
                .read()
                .await
                .settings
                .ed2k_download_limits()
                .max_download_bytes;
            hits.retain(|v| v.local || v.size <= cap);
            for t in transfers.into_iter().filter(visible) {
                let local = t.status == TransferStatus::Completed && t.completed_path.is_some();
                let Some(video) = Video::new(
                    &t.file_hash,
                    t.total_size,
                    t.file_name,
                    t.ember_file_hash.unwrap_or_default(),
                    vec![],
                    t.sources,
                    "Transfer".into(),
                    format!("{:?} {:.0}%", t.status, t.progress),
                    local,
                ) else {
                    continue;
                };
                if let Some(hit) = hits
                    .iter_mut()
                    .find(|h| h.hash == video.hash && h.size == video.size)
                {
                    if !hit.local {
                        hit.status = video.status;
                        hit.local = video.local;
                        hit.name = video.name;
                        hit.availability = hit.availability.max(t.sources);
                        if !video.ember.is_empty() {
                            hit.ember = video.ember;
                        }
                    }
                } else {
                    hits.push(video)
                }
            }
            hits
        })
    }

    fn admit<'a>(&'a self, video: &'a Video) -> BoxFuture<'a, Option<String>> {
        Box::pin(async move {
            let app = &self.0;
            let state = app.state::<AppState>();
            let hash = hex::encode(video.hash);
            if state
                .local_index
                .read()
                .await
                .files_with_hash(&hash)
                .any(|f| f.size == video.size)
            {
                return Some(String::new());
            }
            let existing = state
                .transfer_manager
                .read()
                .await
                .get_all()
                .into_iter()
                .find(|t| matches(t, video));
            let (id, paused) = if let Some(t) = existing {
                (
                    t.id,
                    matches!(
                        t.status,
                        TransferStatus::Paused | TransferStatus::Stopped | TransferStatus::Failed
                    ),
                )
            } else {
                let started = transfers::start_download(
                    app.clone(),
                    state.clone(),
                    hash,
                    video.name.clone(),
                    video.size,
                    String::new(),
                    0,
                    Some(video.sources.clone()),
                    Some(video.ember.clone()),
                    None,
                    None,
                    None,
                )
                .await
                .ok()?;
                let id = started.transfer_id;
                let mgr = state.transfer_manager.read().await;
                let t = mgr.get_transfer(&id).filter(|t| matches(t, video))?;
                (id, t.status == TransferStatus::Paused)
            };
            if paused {
                transfers::resume_transfer(app.clone(), state, id.clone())
                    .await
                    .ok()?;
            }
            Some(id)
        })
    }

    fn locate<'a>(&'a self, video: &'a Video, id: &'a str) -> BoxFuture<'a, Location> {
        Box::pin(async move {
            let state = self.0.state::<AppState>();
            if !id.is_empty() {
                let t = state
                    .transfer_manager
                    .read()
                    .await
                    .get_transfer(id)
                    .cloned();
                if let Some(t) = t.filter(|t| matches(t, video)) {
                    let roots = state.config.read().await.settings.configured_roots();
                    let trackers = self.0.state::<SharedTrackerRegistry>();
                    if let Some(location) = transfer_location(t, &trackers, roots) {
                        return location;
                    }
                }
            }
            let roots = state.config.read().await.settings.configured_roots();
            let index = state.local_index.read().await;
            let path = index
                .files_with_hash(&hex::encode(video.hash))
                .find(|f| f.size == video.size)
                .map(|f| f.path.clone());
            match path {
                Some(path) => Location::Complete(path.into(), roots),
                None => Location::Pending,
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trusted_aich_requires_completion_even_with_a_live_tracker() {
        let mut transfer: Transfer = serde_json::from_value(serde_json::json!({
            "id": "test", "file_name": "movie.mp4", "file_hash": "ab".repeat(16),
            "peer_id": "", "peer_name": "", "direction": "download", "status": "active",
            "progress": 0.0, "speed": 0, "total_size": 1024, "transferred": 0, "started_at": 0
        }))
        .unwrap();
        let trackers = SharedTrackerRegistry::default();
        let tracker = PartTracker::new_empty(transfer.total_size, &PathBuf::from("movie.part"));
        trackers
            .lock()
            .insert(transfer.id.clone(), Arc::new(RwLock::new(tracker)));
        let locate = |t| transfer_location(t, &trackers, vec![]).unwrap();
        assert!(matches!(locate(transfer.clone()), Location::Partial(..)));
        transfer.expected_aich = Some("cd".repeat(20));
        assert!(matches!(locate(transfer.clone()), Location::Pending));
        transfer.status = TransferStatus::Completed;
        transfer.completed_path = Some("movie.mp4".into());
        assert!(matches!(locate(transfer), Location::Complete(..)));
    }
}
