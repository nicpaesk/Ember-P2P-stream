use super::{
    backend::Location,
    catalog::{mime, Video},
    priority::Lease,
    Shared,
};
use crate::network::ed2k::messages::PARTSIZE;
use axum::{
    body::{Body, Bytes},
    extract::{Path, State},
    http::{header, HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use std::{
    io::{self, Read, Seek, SeekFrom},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::OwnedSemaphorePermit,
    time::{sleep, timeout},
};

const READ: u64 = 128 * 1024;

#[derive(Debug, PartialEq)]
struct Span {
    start: u64,
    end: u64,
    partial: bool,
}

fn range(headers: &HeaderMap, size: u64) -> Result<Span, StatusCode> {
    let bad = StatusCode::BAD_REQUEST;
    let unsat = StatusCode::RANGE_NOT_SATISFIABLE;
    let all = Span {
        start: 0,
        end: size,
        partial: false,
    };
    let Some(value) = headers.get(header::RANGE) else {
        return Ok(all);
    };
    if headers.get_all(header::RANGE).iter().count() != 1 {
        return Err(bad);
    }
    let (unit, spec) = value
        .to_str()
        .map_err(|_| bad)?
        .trim()
        .split_once('=')
        .ok_or(bad)?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return Ok(all);
    }
    if spec.contains(',') {
        return Err(bad);
    }
    let (left, right) = spec.split_once('-').ok_or(bad)?;
    let number = |s: &str| {
        if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
            return Err(bad);
        }
        s.parse::<u64>().map_err(|_| bad)
    };
    let (start, end) = if left.is_empty() {
        (size.saturating_sub(number(right)?), size)
    } else {
        let start = number(left)?;
        let end = if right.is_empty() {
            size
        } else {
            let last = number(right)?;
            if last < start {
                return Err(bad);
            }
            last.saturating_add(1).min(size)
        };
        (start, end)
    };
    if start >= end {
        return Err(unsat);
    }
    Ok(Span {
        start,
        end,
        partial: true,
    })
}

fn retry() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "2")],
    )
        .into_response()
}

/// Read only from a descriptor obtained through Ember's approved-root,
/// no-follow open. The response owns the descriptor through a rename.
struct Reader {
    addon: Shared,
    video: Arc<Video>,
    id: String,
    offset: u64,
    end: u64,
    lease: Lease,
    _permit: Arc<OwnedSemaphorePermit>,
    handle: Option<(PathBuf, std::fs::File)>,
}

impl Reader {
    async fn read(&mut self) -> Option<Bytes> {
        let start = self.offset;
        let part = (start / PARTSIZE) as usize;
        let end = self.end.min(start + READ).min((part as u64 + 1) * PARTSIZE);
        let location = self.addon.backend.locate(&self.video, &self.id).await;
        let (path, roots, verification) = match location {
            Location::Pending => return None,
            Location::Partial(tracker, roots) => {
                let t = tracker.read().await;
                let path = t.playback_path(&self.video.hash, self.video.size)?;
                if !t.is_range_safe_to_serve(start, end) {
                    return None;
                }
                let generation = t.part_content_generation(part);
                drop(t);
                (path, roots, Some((tracker, generation)))
            }
            Location::Complete(path, roots) => (path, roots, None),
        };
        let existing = self.handle.take().filter(|(p, _)| *p == path);
        let size = self.video.size;
        let complete = verification.is_none();
        let (file, bytes) = tokio::task::spawn_blocking(move || {
            let mut handle = match existing {
                Some(handle) => handle,
                None => {
                    let (canonical, file) =
                        crate::security::filesystem::open_existing_approved(&path, &roots, false)
                            .ok()?;
                    // A library root can have an alias. Partial files must
                    // still match the path held by the live tracker exactly.
                    if complete {
                        let key = crate::search::index::normalize_path_key(&path.to_string_lossy());
                        if !crate::commands::sharing::is_the_indexed_file(&canonical, &key, &roots)
                        {
                            return None;
                        }
                    } else if canonical != path {
                        return None;
                    }
                    (path, file)
                }
            };
            let file = &mut handle.1;
            if complete && file.metadata().ok()?.len() != size {
                return None;
            }
            file.seek(SeekFrom::Start(start)).ok()?;
            let mut bytes = vec![0; (end - start) as usize];
            file.read_exact(&mut bytes).ok()?;
            Some((handle, Bytes::from(bytes)))
        })
        .await
        .ok()??;
        if let Some((tracker, generation)) = verification {
            let t = tracker.read().await;
            if !t.is_range_safe_to_serve(start, end)
                || t.part_content_generation(part) != generation
            {
                return None;
            }
        }
        self.handle = Some(file);
        self.offset = end;
        self.lease.update(end.saturating_sub(1), false);
        Some(bytes)
    }

    async fn next(&mut self) -> io::Result<Bytes> {
        timeout(Duration::from_secs(self.addon.config.wait_seconds), async {
            loop {
                if let Some(bytes) = self.read().await {
                    return bytes;
                }
                self.lease.update(self.offset, true);
                sleep(Duration::from_millis(150)).await;
            }
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "waiting for verified data"))
    }
}

pub(super) async fn play(
    State(addon): State<Shared>,
    Path(token): Path<String>,
    method: Method,
    headers: HeaderMap,
) -> Response {
    let Some(ticket) = addon.ticket(&token) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let video = ticket.file;
    let size = video.size;
    let span = match range(&headers, size) {
        Ok(span) => span,
        Err(StatusCode::RANGE_NOT_SATISFIABLE) => {
            return (
                StatusCode::RANGE_NOT_SATISFIABLE,
                [
                    (header::CONTENT_RANGE, format!("bytes */{size}")),
                    (header::ACCEPT_RANGES, "bytes".into()),
                ],
            )
                .into_response()
        }
        Err(e) => return e.into_response(),
    };
    let mut response = Response::builder()
        .header(header::ACCEPT_RANGES, "bytes")
        .header(
            header::CONTENT_TYPE,
            mime(&video.name).unwrap_or("application/octet-stream"),
        )
        .header(header::CONTENT_LENGTH, span.end - span.start);
    if span.partial {
        response = response.status(StatusCode::PARTIAL_CONTENT).header(
            header::CONTENT_RANGE,
            format!("bytes {}-{}/{size}", span.start, span.end - 1),
        );
    }
    if method == Method::HEAD {
        return response.body(Body::empty()).unwrap();
    }
    let Ok(permit) = addon.sessions.clone().try_acquire_owned() else {
        return retry();
    };
    let lease = Lease::new(
        video.hash,
        span.start,
        addon.config.read_ahead_mib * 1024 * 1024,
    );
    // Admission can persist a transfer before dispatching StartDownload.
    // Finish that transaction even if a probe disconnects halfway through.
    let a = addon.clone();
    let v = video.clone();
    // Bound detached requests too when clients disconnect during admission.
    let permit = Arc::new(permit);
    let admission_permit = permit.clone();
    let admission = tokio::spawn(async move {
        let _permit = admission_permit;
        ticket
            .transfer
            .get_or_try_init(|| async {
                let _guard = a.admission.lock().await;
                a.backend.admit(&v).await.ok_or(())
            })
            .await
            .ok()
            .cloned()
    });
    let Ok(Ok(Some(id))) = timeout(Duration::from_secs(10), admission).await else {
        return retry();
    };
    let mut reader = Reader {
        addon,
        video,
        id,
        offset: span.start,
        end: span.end,
        lease,
        _permit: permit,
        handle: None,
    };
    // Before sending status and length, wait only for the first safe read.
    let Ok(first) = reader.next().await else {
        return retry();
    };
    let stream = futures::stream::try_unfold((Some(first), reader), |(first, mut r)| async move {
        let bytes = if let Some(bytes) = first {
            bytes
        } else if r.offset == r.end {
            return Ok::<_, io::Error>(None);
        } else {
            r.next().await?
        };
        Ok(Some((bytes, (None, r))))
    });
    response.body(Body::from_stream(stream)).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ranges_are_half_open_internally_and_keep_large_offsets() {
        let size = 7_000_000_000;
        let parse = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::RANGE, value.parse().unwrap());
            range(&headers, size)
        };
        assert_eq!(
            parse("bytes=5000000000-"),
            Ok(Span {
                start: 5_000_000_000,
                end: size,
                partial: true
            })
        );
        assert_eq!(parse("bytes=-12").unwrap().start, size - 12);
        assert_eq!(parse("bytes=-9999999999").unwrap().start, 0);
        assert_eq!(parse("bytes=42-18446744073709551615").unwrap().end, size);
        assert_eq!(parse("bytes=0-0").unwrap().end, 1);
        for input in ["bytes=-0", "bytes=7000000000-"] {
            assert_eq!(parse(input), Err(StatusCode::RANGE_NOT_SATISFIABLE));
        }
        for input in ["bytes=1-0", "bytes=--1", "bytes=+1-", "bytes=0-1,4-5"] {
            assert_eq!(parse(input), Err(StatusCode::BAD_REQUEST));
        }
    }
}
