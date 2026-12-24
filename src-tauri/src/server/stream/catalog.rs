use super::{Addon, Shared};
use axum::{
    extract::{Path, State},
    http::{StatusCode, Uri},
    response::{IntoResponse, Response},
    Json,
};
use parking_lot::Mutex;
use regex::Regex;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};
use tokio::sync::OnceCell;

#[derive(Clone, Debug)]
pub(super) struct Video {
    pub hash: [u8; 16],
    pub size: u64,
    pub name: String,
    pub ember: String,
    pub sources: Vec<String>,
    pub availability: u32,
    pub origin: String,
    pub status: String,
    pub local: bool,
}

impl Video {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        hash: &str,
        size: u64,
        name: String,
        ember: String,
        sources: Vec<String>,
        availability: u32,
        origin: String,
        status: String,
        local: bool,
    ) -> Option<Self> {
        let mut bytes = [0; 16];
        hex::decode_to_slice(hash, &mut bytes).ok()?;
        if bytes == [0; 16]
            || size == 0
            || !safe_video(&name)
            || crate::network::ed2k::messages::ed2k_wire_part_count_u16(size).is_none()
        {
            return None;
        }
        let ember = crate::security::parse_ember_file_hash(Some(&ember))
            .ok()?
            .unwrap_or_default();
        Some(Self {
            hash: bytes,
            size,
            name,
            ember,
            sources,
            availability,
            origin,
            status,
            local,
        })
    }

    fn stream(self: &Arc<Self>, addon: &Addon) -> Value {
        let token = addon.issue(self.clone());
        let lower = self.name.to_lowercase();
        let quality = [
            "2160p", "4k", "1080p", "720p", "576p", "480p", "360p", "uhd", "hd",
        ]
        .into_iter()
        .find(|q| words(&lower).split_whitespace().any(|w| w == *q))
        .unwrap_or("");
        let mut details = vec![
            format!("{:.1} MiB", self.size as f64 / 1048576.),
            self.origin.clone(),
        ];
        if self.availability > 0 {
            details.push(format!("{} sources", self.availability));
        }
        if !self.status.is_empty() {
            details.push(self.status.clone())
        }
        json!({
            "name":format!("EmberStream {}",quality.to_uppercase()).trim_end(),
            "title":format!("{}\n{}",self.name,details.join(" · ")),
            "url":format!("{}/play/{token}",addon.config.public_url.trim_end_matches('/')),
            "behaviorHints":{"filename":self.name,"videoSize":self.size,"notWebReady":mime(&self.name) != Some("video/mp4")}
        })
    }

    fn meta(&self, id: &str) -> Value {
        json!({"id":id,"type":"movie","name":self.name,
            "description":format!("EmberStream · {:.1} MiB · {}",self.size as f64/1048576.,self.origin)})
    }
}

pub(super) fn mime(name: &str) -> Option<&'static str> {
    Some(
        match name.rsplit_once('.')?.1.to_ascii_lowercase().as_str() {
            "mp4" | "m4v" => "video/mp4",
            "mkv" => "video/x-matroska",
            "webm" => "video/webm",
            "avi" => "video/x-msvideo",
            "mov" => "video/quicktime",
            "ts" | "m2ts" => "video/mp2t",
            "mpg" | "mpeg" => "video/mpeg",
            "ogv" => "video/ogg",
            _ => return None,
        },
    )
}

pub(super) fn safe_video(name: &str) -> bool {
    name.len() <= 255
        && !name.starts_with('.')
        && mime(name).is_some()
        && crate::security::sanitize_filename(name) == name
        && !name.split('.').any(|s| {
            matches!(
                s.to_ascii_lowercase().as_str(),
                "exe" | "scr" | "lnk" | "bat" | "cmd" | "ps1" | "js" | "msi" | "com" | "vbs" | "sh"
            )
        })
        && !words(name)
            .split_whitespace()
            .any(|w| matches!(w, "sample" | "trailer" | "teaser" | "featurette"))
}

fn words(s: &str) -> String {
    s.split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
        .collect::<Vec<_>>()
        .join(" ")
}

#[derive(Clone, Debug)]
struct Title {
    name: String,
    year: Option<u16>,
}
#[derive(Clone, Debug)]
struct Query {
    title: Title,
    episode: Option<(u16, u16)>,
    keyword: bool,
}

static EPISODE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(?:^|[^a-z0-9])(?:s(\d{1,3})[ ._-]*e(\d{1,4})|(\d{1,3})x(\d{1,4}))(?:$|[^0-9])",
    )
    .unwrap()
});
static MULTI: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:s\d{1,3}[ ._-]*e|\d{1,3}x)\d{1,4}(?:[ ._-]*(?:s\d{1,3})?e\d+|[ ._-]*\d{1,3}x\d+|-\d{1,3}\b)").unwrap()
});

impl Query {
    fn wire(&self) -> String {
        let mut name = self.title.name.clone();
        // eD2K and Kad discard words below three bytes. A year still
        // gives a short movie title such as "Up" a usable lookup key.
        if self.episode.is_none() && name.split_whitespace().all(|word| word.len() < 3) {
            if let Some(year) = self.title.year {
                name.push_str(&format!(" {year}"));
            }
        }
        if let Some((s, e)) = self.episode {
            let canonical = format!("S{s:02}E{e:02}");
            let short = format!("S{s}E{e}");
            let mut variants = vec![canonical.clone(), format!("{s}x{e:02}")];
            if canonical != short {
                variants.push(short);
            }
            name.push_str(&format!(" ({})", variants.join(" OR ")));
        }
        name
    }

    /// Reject mismatches before scoring. A year is optional in release
    /// names, but a different explicit release year is not a match.
    fn score(&self, name: &str) -> Option<u8> {
        let clean = words(name);
        let title = &self.title.name;
        if self.keyword {
            return title
                .split_whitespace()
                .all(|w| clean.split_whitespace().any(|p| p == w))
                .then_some(u8::from(clean.starts_with(title)));
        }
        let padded = format!(" {clean} ");
        let (_, after) = padded.split_once(&format!(" {title} "))?;
        let found = EPISODE.captures(name).and_then(|c| {
            Some((
                c.get(1)
                    .or_else(|| c.get(3))?
                    .as_str()
                    .parse::<u16>()
                    .ok()?,
                c.get(2)
                    .or_else(|| c.get(4))?
                    .as_str()
                    .parse::<u16>()
                    .ok()?,
            ))
        });
        if self.episode != found || MULTI.is_match(name) || EPISODE.find_iter(name).count() > 1 {
            return None;
        }
        let mut score = u8::from(clean.starts_with(title));
        if self.episode.is_none() {
            if let Some(year) = self.title.year {
                let actual = after
                    .split_whitespace()
                    .filter_map(|s| s.parse::<u16>().ok())
                    .find(|y| (1888..=2100).contains(y));
                if actual.is_some_and(|y| y != year) {
                    return None;
                }
                if actual == Some(year) {
                    score += 3
                }
            }
            // Avoid returning sequels for a short base title.
            if after.split_whitespace().next().is_some_and(|word| {
                matches!(word, "ii" | "iii" | "iv" | "v" | "vi" | "part" | "chapter")
                    || word.parse::<u8>().is_ok_and(|n| n > 0 && n <= 20)
            }) {
                return None;
            }
        }
        Some(score)
    }
}

/// A bounded set of single-flight cells. Failed calls leave no lock held.
type Entry<T> = (Instant, Arc<OnceCell<T>>);
struct Cache<T>(Mutex<HashMap<String, Entry<T>>>);
impl<T> Default for Cache<T> {
    fn default() -> Self {
        Self(Default::default())
    }
}
impl<T> Cache<T> {
    fn cell(&self, key: String, ttl: Duration, limit: usize) -> Arc<OnceCell<T>> {
        let mut cells = self.0.lock();
        cells.retain(|_, (when, _)| when.elapsed() < ttl);
        if let Some((_, cell)) = cells.get(&key) {
            return cell.clone();
        }
        if cells.len() >= limit {
            let oldest = cells
                .iter()
                .min_by_key(|(_, v)| v.0)
                .map(|(k, _)| k.clone())
                .unwrap();
            cells.remove(&oldest);
        }
        let cell = Arc::new(OnceCell::new());
        cells.insert(key, (Instant::now(), cell.clone()));
        cell
    }
}

pub(super) struct Catalog {
    titles: Cache<Title>,
    results: Cache<Vec<Arc<Video>>>,
    files: Mutex<HashMap<String, (Instant, Arc<Video>)>>,
    searches: tokio::sync::Semaphore,
}

impl Default for Catalog {
    fn default() -> Self {
        Self {
            titles: Default::default(),
            results: Default::default(),
            files: Default::default(),
            searches: tokio::sync::Semaphore::new(4),
        }
    }
}

impl Addon {
    async fn lookup(&self, kind: &str, id: &str) -> Option<Query> {
        let mut fields = id.split(':');
        let tt = fields.next()?;
        let digits = tt.strip_prefix("tt")?;
        if !(7..=10).contains(&digits.len()) || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let episode = match kind {
            "movie" => None,
            "series" => {
                let season = fields.next()?.parse::<u16>().ok()?;
                let ep = fields.next()?.parse::<u16>().ok()?;
                if season > 999 || ep == 0 || ep > 9999 {
                    return None;
                }
                Some((season, ep))
            }
            _ => return None,
        };
        if fields.next().is_some() {
            return None;
        }
        let key = format!("{kind}/{tt}");
        let cell = self
            .catalog
            .titles
            .cell(key.clone(), Duration::from_secs(21600), 512);
        let title = cell
            .get_or_try_init(|| async { self.fetch_title(&key).await.ok_or(()) })
            .await
            .ok()?
            .clone();
        Some(Query {
            title,
            episode,
            keyword: false,
        })
    }

    async fn fetch_title(&self, key: &str) -> Option<Title> {
        let url = format!(
            "{}/meta/{key}.json",
            self.config.metadata_url.trim_end_matches('/')
        );
        let client = crate::net_bind::http_client()
            .ok()?
            .timeout(Duration::from_secs(4))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .ok()?;
        let mut response = client.get(url).send().await.ok()?.error_for_status().ok()?;
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if body.len() + chunk.len() > 4 * 1024 * 1024 {
                return None;
            }
            body.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&body).ok()?;
        let meta = &value["meta"];
        let name = words(meta["name"].as_str()?);
        if name.is_empty() || name.len() > 180 {
            return None;
        }
        let year = ["year", "releaseInfo", "released"].iter().find_map(|k| {
            let value = &meta[*k];
            value
                .as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .or_else(|| value.as_str()?.get(..4)?.parse().ok())
        });
        Some(Title { name, year })
    }

    async fn results(&self, q: Query) -> Vec<Arc<Video>> {
        let wire = q.wire();
        let key = format!("{wire}|{:?}|{}", q.title.year, q.keyword);
        let ttl = Duration::from_secs(45);
        let cell = self.catalog.results.cell(key, ttl, 64);
        cell.get_or_init(|| async {
            let Ok(_slot) = self.catalog.searches.try_acquire() else {
                return Vec::new();
            };
            let limit = Duration::from_secs(self.config.search_seconds);
            let rows = tokio::time::timeout(
                limit + Duration::from_secs(2),
                self.backend.search(&wire, limit),
            )
            .await
            .unwrap_or_default();
            let mut ranked: Vec<_> = rows
                .into_iter()
                .filter_map(|v| {
                    let score = q.score(&v.name)?;
                    Some((
                        (v.local, score, !v.status.is_empty(), v.availability, v.size),
                        Arc::new(v),
                    ))
                })
                .collect();
            ranked.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.hash.cmp(&b.1.hash)));
            ranked.into_iter().take(50).map(|(_, v)| v).collect()
        })
        .await
        .clone()
    }

    fn file(&self, id: &str) -> Option<Arc<Video>> {
        self.catalog
            .files
            .lock()
            .get(id)
            .filter(|(at, _)| at.elapsed() < Duration::from_secs(86400))
            .map(|(_, v)| v.clone())
    }
}

pub(super) async fn catalog(
    State(a): State<Shared>,
    Path((key, _)): Path<(String, String)>,
    uri: Uri,
) -> Response {
    if !a.accepts(&key) {
        return StatusCode::NOT_FOUND.into_response();
    }
    // Split the raw path before decoding. A literal %26 in a title is
    // part of the keyword, not a second catalog parameter.
    let Some(extra) = uri
        .path()
        .rsplit('/')
        .next()
        .and_then(|s| s.strip_suffix(".json"))
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Some((_, text)) = url::form_urlencoded::parse(extra.as_bytes())
        .find(|(k, _)| k == "search")
        .filter(|(_, s)| s.len() <= 180)
    else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let name = words(&text);
    if name.is_empty() {
        return Json(json!({"metas":[]})).into_response();
    }
    let videos = a
        .results(Query {
            title: Title { name, year: None },
            episode: None,
            keyword: true,
        })
        .await;
    let mut files = a.catalog.files.lock();
    files.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(86400));
    let mut metas = Vec::new();
    for video in videos {
        let id = format!("es_{}_{}", hex::encode(video.hash), video.size);
        metas.push(video.meta(&id));
        if files.len() >= 2048 {
            let old = files.iter().min_by_key(|(_, v)| v.0).unwrap().0.clone();
            files.remove(&old);
        }
        files.insert(id, (Instant::now(), video));
    }
    Json(json!({"metas":metas})).into_response()
}

pub(super) async fn meta(
    State(a): State<Shared>,
    Path((key, id)): Path<(String, String)>,
) -> Response {
    if !a.accepts(&key) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(id) = id.strip_suffix(".json") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    Json(json!({"meta":a.file(id).map(|v|v.meta(id))})).into_response()
}

pub(super) async fn streams(
    State(a): State<Shared>,
    Path((key, kind, id)): Path<(String, String, String)>,
) -> Response {
    if !a.accepts(&key) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(id) = id.strip_suffix(".json") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let videos = if kind == "movie" && id.starts_with("es_") {
        a.file(id).into_iter().collect()
    } else if let Some(q) = a.lookup(&kind, id).await {
        a.results(q).await
    } else {
        Vec::new()
    };
    Json(json!({"streams":videos.iter().map(|v|v.stream(&a)).collect::<Vec<_>>()})).into_response()
}
