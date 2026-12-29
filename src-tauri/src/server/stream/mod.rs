//! A separate listener. It never mounts the control API, sessions or web root.
mod backend;
mod catalog;
mod playback;
pub(crate) mod priority;
#[cfg(test)]
mod tests;

use crate::host::{AppHandle, Manager};
use crate::network::ed2k::multi_source::SharedTrackerRegistry;
use axum::{
    extract::{Path, Request, State},
    http::{header, Method, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::HashMap,
    io::Write,
    net::SocketAddr,
    path::Path as FsPath,
    sync::Arc,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, sync::Semaphore};

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Config {
    pub enabled: bool,
    port: u16,
    public_url: String,
    metadata_url: String,
    search_seconds: u64,
    wait_seconds: u64,
    read_ahead_mib: u64,
    sessions: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            enabled: false,
            port: 4712,
            public_url: String::new(),
            metadata_url: "https://v3-cinemeta.strem.io".into(),
            search_seconds: 8,
            wait_seconds: 25,
            read_ahead_mib: 24,
            sessions: 8,
        }
    }
}

impl Config {
    pub(super) fn validate(&self, web: SocketAddr) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        if !web.ip().is_loopback() || self.port == 0 || self.port == web.port() {
            return Err("EmberStream requires a separate port and a loopback web.listen".into());
        }
        for (base, provider) in [(&self.public_url, false), (&self.metadata_url, true)] {
            if !url::Url::parse(base).is_ok_and(|u| {
                (u.scheme() == "https"
                    || (provider
                        && u.scheme() == "http"
                        && matches!(u.host_str(), Some("127.0.0.1" | "[::1]"))))
                    && u.host().is_some()
                    && u.username().is_empty()
                    && u.password().is_none()
                    && u.query().is_none()
                    && u.fragment().is_none()
                    && !base.chars().any(char::is_whitespace)
            }) {
                return Err("Set emberstream.public_url and metadata_url to HTTPS bases without credentials, queries or fragments".into());
            }
        }
        if !(1..=30).contains(&self.search_seconds)
            || !(1..=120).contains(&self.wait_seconds)
            || !(1..=128).contains(&self.read_ahead_mib)
            || !(1..=32).contains(&self.sessions)
        {
            return Err("Invalid EmberStream search_seconds (1–30), wait_seconds (1–120), read_ahead_mib (1–128) or sessions (1–32)".into());
        }
        Ok(())
    }
}

fn token() -> String {
    use rand::RngCore;
    let mut bytes = [0; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    hex::encode(bytes)
}

fn key(dir: &FsPath, rotate: bool) -> std::io::Result<String> {
    use std::fs;
    let path = dir.join("emberstream.key");
    if !rotate {
        match fs::symlink_metadata(&path) {
            Ok(meta) => {
                if !meta.is_file() || meta.len() != 64 {
                    return Err(std::io::Error::other("invalid EmberStream key file"));
                }
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    if meta.permissions().mode() & 0o077 != 0 {
                        return Err(std::io::Error::other(
                            "restrict emberstream.key to mode 600",
                        ));
                    }
                }
                let s = fs::read_to_string(path)?;
                if s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Ok(s);
                }
                return Err(std::io::Error::other("invalid EmberStream key"));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
    }
    let value = token();
    let tmp = dir.join(format!(".emberstream-{}", uuid::Uuid::new_v4()));
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut out = options.open(&tmp)?;
    out.write_all(value.as_bytes())?;
    out.sync_all()?;
    drop(out);
    if rotate {
        fs::rename(tmp, path)?;
    } else {
        // Concurrent first starts must agree on one secret.
        let result = fs::hard_link(&tmp, &path);
        fs::remove_file(tmp)?;
        if let Err(e) = result {
            if e.kind() == std::io::ErrorKind::AlreadyExists {
                return key(dir, false);
            }
            return Err(e);
        }
    }
    Ok(value)
}

pub(super) fn print_manifest(config: &super::config::Config, rotate: bool) -> Result<(), String> {
    let cfg = &config.emberstream;
    if !cfg.enabled {
        return Err("Enable [emberstream] in emberd.toml first".into());
    }
    let dir = crate::storage::paths::resolve_data_dir();
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let _guard = if rotate {
        Some(super::take_instance_lock(&dir)?)
    } else {
        None
    };
    let secret = key(&dir, rotate).map_err(|e| e.to_string())?;
    println!(
        "{}/{secret}/manifest.json",
        cfg.public_url.trim_end_matches('/')
    );
    Ok(())
}

type Shared = Arc<Addon>;
struct Addon {
    config: Config,
    secret: String,
    backend: Arc<dyn backend::Backend>,
    sessions: Arc<Semaphore>,
    catalog: catalog::Catalog,
    tickets: Mutex<HashMap<String, Ticket>>,
    admission: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Clone)]
struct Ticket {
    transfer: Arc<tokio::sync::OnceCell<String>>,
    issued: Instant,
    file: Arc<catalog::Video>,
}

impl Addon {
    fn new(config: Config, secret: String, backend: Arc<dyn backend::Backend>) -> Shared {
        Arc::new(Self {
            sessions: Arc::new(Semaphore::new(config.sessions)),
            config,
            secret,
            backend,
            catalog: Default::default(),
            tickets: Default::default(),
            admission: Default::default(),
        })
    }

    fn accepts(&self, key: &str) -> bool {
        bool::from(self.secret.as_bytes().ct_eq(key.as_bytes()))
    }

    fn issue(&self, file: Arc<catalog::Video>) -> String {
        let mut tickets = self.tickets.lock();
        tickets.retain(|_, t| t.issued.elapsed() < Duration::from_secs(86400));
        if let Some((id, _)) = tickets.iter().find(|(_, t)| {
            t.file.hash == file.hash
                && t.file.size == file.size
                && t.file.ember == file.ember
                && t.issued.elapsed() < Duration::from_secs(43200)
        }) {
            return id.clone();
        }
        if tickets.len() >= 4096 {
            if let Some(id) = tickets
                .iter()
                .min_by_key(|(_, t)| t.issued)
                .map(|(id, _)| id.clone())
            {
                tickets.remove(&id);
            }
        }
        let id = token();
        tickets.insert(
            id.clone(),
            Ticket {
                file,
                transfer: Default::default(),
                issued: Instant::now(),
            },
        );
        id
    }

    fn ticket(&self, id: &str) -> Option<Ticket> {
        self.tickets
            .lock()
            .get(id)
            .filter(|t| t.issued.elapsed() < Duration::from_secs(86400))
            .cloned()
    }
}

async fn manifest(State(addon): State<Shared>, Path(key): Path<String>) -> Response {
    if !addon.accepts(&key) {
        return StatusCode::NOT_FOUND.into_response();
    }
    Json(json!({
        "id":"io.github.nicpaesk.emberstream","name":"EmberStream","version":"1.0.0",
        "description":"Private direct playback from emberd. Unofficial addon by nicpaesk.",
        "types":["movie","series"],
        "resources":["catalog",
            {"name":"meta","types":["movie"],"idPrefixes":["es_"]},
            {"name":"stream","types":["movie","series"],"idPrefixes":["tt","es_"]}],
        "catalogs":[{"type":"movie","id":"ember","name":"EmberStream files",
            "extra":[{"name":"search","isRequired":true}]}]
    }))
    .into_response()
}

async fn headers(request: Request, next: Next) -> Response {
    let mut response = if request.method() == Method::OPTIONS {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(request).await
    };
    let h = response.headers_mut();
    for (name, value) in [
        (header::ACCESS_CONTROL_ALLOW_ORIGIN, "*"),
        (header::ACCESS_CONTROL_ALLOW_METHODS, "GET, HEAD, OPTIONS"),
        (header::ACCESS_CONTROL_ALLOW_HEADERS, "Range, Content-Type"),
        (
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            "Content-Length, Content-Range, Accept-Ranges, Retry-After",
        ),
        (header::CACHE_CONTROL, "private, no-store"),
        (header::REFERRER_POLICY, "no-referrer"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    ] {
        h.insert(name, axum::http::HeaderValue::from_static(value));
    }
    response
}

fn router(addon: Shared) -> Router {
    Router::new()
        .route("/{key}/manifest.json", get(manifest))
        .route("/{key}/catalog/movie/ember/{extra}", get(catalog::catalog))
        .route("/{key}/meta/movie/{id}", get(catalog::meta))
        .route("/{key}/stream/{kind}/{id}", get(catalog::streams))
        .route("/play/{token}", get(playback::play))
        .route_layer(middleware::from_fn(headers))
        .with_state(addon)
}

pub(super) struct Server {
    listener: TcpListener,
    routes: Router,
}

pub(super) async fn bind(app: AppHandle, cfg: Config, dir: &FsPath) -> Result<Server, String> {
    // Operator loopback, independent of the P2P interface binding.
    #[allow(clippy::disallowed_methods)]
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], cfg.port)))
        .await
        .map_err(|e| e.to_string())?;
    app.manage(SharedTrackerRegistry::default());
    let addon = Addon::new(
        cfg,
        key(dir, false).map_err(|e| e.to_string())?,
        Arc::new(backend::Ember(app)),
    );
    Ok(Server {
        listener,
        routes: router(addon),
    })
}

impl Server {
    pub(super) async fn run(self, mut stop: tokio::sync::watch::Receiver<bool>) {
        use hyper_util::{
            rt::{TokioIo, TokioTimer},
            service::TowerToHyperService,
        };
        let slots = Arc::new(Semaphore::new(64));
        loop {
            let accepted = tokio::select! {
                _=stop.changed()=>return,
                accepted=self.listener.accept()=>accepted,
            };
            let Ok((socket, _)) = accepted else {
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            };
            let Ok(permit) = slots.clone().try_acquire_owned() else {
                continue;
            };
            let service = TowerToHyperService::new(self.routes.clone());
            tokio::spawn(async move {
                let _permit = permit;
                let header_wait = Duration::from_secs(10);
                if !super::http::received_first_byte(&socket, header_wait).await {
                    return;
                }
                let socket = super::http::playback_socket(socket);
                let mut builder = hyper::server::conn::http1::Builder::new();
                builder
                    .timer(TokioTimer::new())
                    .header_read_timeout(header_wait);
                // No request logging. Even malformed paths can contain credentials.
                let _ = tokio::time::timeout(
                    Duration::from_secs(6 * 3600),
                    builder.serve_connection(TokioIo::new(socket), service),
                )
                .await;
            });
        }
    }
}
