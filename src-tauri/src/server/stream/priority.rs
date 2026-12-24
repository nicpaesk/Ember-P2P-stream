//! Short-lived playback hints. Nothing holds this lock across I/O or awaits.
use crate::network::ed2k::messages::PARTSIZE;
use parking_lot::Mutex;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static SERIAL: AtomicU64 = AtomicU64::new(1);
static WINDOWS: Mutex<BTreeMap<u64, Window>> = Mutex::new(BTreeMap::new());

struct Window {
    hash: [u8; 16],
    offset: u64,
    ahead: u64,
    touched: Instant,
    buffering: Option<Instant>,
    selections: u32,
}

impl Window {
    fn active(&self, hash: &[u8; 16]) -> bool {
        &self.hash == hash && self.touched.elapsed() < Duration::from_secs(5)
    }

    fn part(&self) -> usize {
        (self.offset / PARTSIZE) as usize
    }
}

/// Creation order, never last activity, decides which seek leads. The body
/// owns this guard even when Hyper stops polling it due to backpressure.
pub(super) struct Lease(u64);

impl Lease {
    pub fn new(hash: [u8; 16], offset: u64, ahead: u64) -> Self {
        let id = SERIAL.fetch_add(1, Ordering::Relaxed);
        WINDOWS.lock().insert(
            id,
            Window {
                hash,
                offset,
                ahead,
                touched: Instant::now(),
                buffering: Some(Instant::now()),
                selections: 0,
            },
        );
        Self(id)
    }

    pub fn update(&self, offset: u64, waiting: bool) {
        if let Some(w) = WINDOWS.lock().get_mut(&self.0) {
            w.offset = offset;
            w.touched = Instant::now();
            if waiting {
                w.buffering.get_or_insert(w.touched);
            } else {
                w.buffering = None;
            }
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        WINDOWS.lock().remove(&self.0);
    }
}

pub(crate) fn cursor(hash: &[u8; 16]) -> Option<usize> {
    WINDOWS
        .lock()
        .values()
        .rev()
        .find(|w| w.active(hash))
        .map(Window::part)
}

pub(crate) fn choose(
    hash: &[u8; 16],
    count: usize,
    eligible: impl Fn(usize) -> bool,
) -> Option<usize> {
    let mut windows = WINDOWS.lock();
    let lead = windows.values_mut().rev().find(|w| w.active(hash))?;
    let first = lead.part();
    if first < count && eligible(first) {
        return Some(first);
    }
    // Reserve periodic ordinary rarest-first picks even with many readers.
    lead.selections = lead.selections.wrapping_add(1);
    if lead.selections.is_multiple_of(8) {
        return None;
    }
    let end = (lead.offset.saturating_add(lead.ahead) / PARTSIZE) as usize;
    // Allow concurrent header/index probes to make progress before prefetch.
    let other = windows
        .values()
        .rev()
        .filter(|w| w.active(hash))
        .skip(1)
        .map(Window::part)
        .find(|&p| p < count && eligible(p));
    other.or_else(|| {
        (first.saturating_add(1)..=end.min(count.saturating_sub(1)))
            .find(|&p| p < count && eligible(p))
    })
}

pub(crate) async fn status() -> axum::Json<serde_json::Value> {
    let mut rows = serde_json::Map::new();
    for window in WINDOWS.lock().values().filter(|w| w.active(&w.hash)) {
        let status = match window.buffering {
            None => "playing",
            Some(t) if t.elapsed() >= Duration::from_secs(5) => "stalled",
            Some(_) => "buffering",
        };
        rows.insert(
            hex::encode(window.hash),
            serde_json::json!({
                "status":status, "offset":window.offset
            }),
        );
    }
    axum::Json(rows.into())
}
