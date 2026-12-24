//! Deterministic peer for the HTTP integration test. Use the actual scheduler,
//! encode request packets, and feed only those ranges through the writer and
//! the production verification sweep. No external peers or timers.
use super::*;
use crate::network::ed2k::{messages::OP_REQUESTPARTS, write_coordinator::PartFileWriter};

pub(crate) struct Peer {
    pub tracker: Arc<RwLock<PartTracker>>,
    selector: Arc<RwLock<ChunkSelector>>,
    output: PartFileWriter,
    hashes: Arc<RwLock<Vec<[u8; 16]>>>,
    hash: [u8; 16],
}

impl Peer {
    pub async fn new(bytes: &[u8], path: PathBuf, roots: Vec<String>, hash: [u8; 16]) -> Self {
        let mut tracker = PartTracker::new_empty(bytes.len() as u64, &path);
        tracker.set_file_hash(hash);
        let hashes: Vec<[u8; 16]> = bytes
            .chunks(super::super::messages::PARTSIZE as usize)
            .map(|part| Md4::digest(part).into())
            .collect();
        tracker.set_part_hashes(hashes.clone());
        let mut selector = ChunkSelector::new(tracker.part_count);
        selector.playback_hash = Some(hash);
        selector.total_sources = 20;
        selector.part_frequency.fill(20);
        selector.part_frequency[1] = 1; // ordinary rarest-first winner
        std::fs::File::create(&path)
            .unwrap()
            .set_len(bytes.len() as u64)
            .unwrap();
        Self {
            tracker: Arc::new(RwLock::new(tracker)),
            selector: Arc::new(RwLock::new(selector)),
            output: PartFileWriter::open(path, roots, None).await.unwrap(),
            hashes: Arc::new(RwLock::new(hashes)),
            hash,
        }
    }

    pub async fn next(&self) -> usize {
        select_part_for_new_source(&self.selector, &self.tracker, &[], false)
            .await
            .unwrap()
    }

    pub async fn deliver(&self, part: usize, fixture: &[u8]) {
        self.write(part, fixture).await;
        self.verify().await;
    }

    pub async fn write(&self, part: usize, fixture: &[u8]) {
        let (blocks, _, _) = compute_part_blocks_ms(&self.tracker, part, 0).await;
        assert!(!blocks.is_empty());
        for batch in blocks.chunks(3) {
            let mut request = Vec::new();
            write_part_request_batch(&mut request, &self.hash, batch, false)
                .await
                .unwrap();
            let (_, op, payload) = read_packet_async_ms(&mut &request[..]).await.unwrap();
            assert_eq!(op, OP_REQUESTPARTS);
            assert_eq!(payload[..16], self.hash);
            let u32_at =
                |pos: usize| u32::from_le_bytes(payload[pos..pos + 4].try_into().unwrap()) as usize;
            for i in 0..3 {
                let (s, e) = (u32_at(16 + 4 * i), u32_at(28 + 4 * i));
                if e == 0 {
                    continue;
                }
                assert_eq!(s / (super::super::messages::PARTSIZE as usize), part);
                let result = write_gap_subranges_ms(
                    &self.tracker,
                    &self.output,
                    s as u64,
                    &fixture[s..e],
                    0,
                    "test",
                    None,
                )
                .await;
                assert_eq!(result.newly_written, (e - s) as u64);
            }
        }
    }

    pub async fn verify(&self) {
        let (events, _rx) = mpsc::channel(8);
        let mut guard = InProgressGuard::new(self.tracker.clone(), 0);
        rehash_unverified_parts(
            &self.tracker,
            &self.hashes,
            &self.output,
            &mut guard,
            &mut HashSet::new(),
            &self.hash,
            &events,
        )
        .await;
    }
}
