//! An extension's file reads (`pondra:files/files@1.0.0`, step 15-4): a file's size, or a byte range of it, under a place its
//! grants name (`INSTALL … WITH (files = 's3://maps/, @tiles/')`, kept in its record) and only as its call's caller may read
//! it (`super::Reads`: the lake's check and stores, as the caller's own `read_parquet` would): both must hold. A read runs on
//! the extensions' runtime (`http::wait`) while its call waits, within the call's time and the bytes its memory has room for.
use super::Reads;
use crate::clock::Instant;
use std::sync::Arc;

/// What a call's reads may reach: the extension's name (for its refusals' words), the places its grants name, what reads a
/// file as its caller may (none: a call no caller made, which reads nothing), when its call's time ends and the bytes its
/// call's memory has room for.
pub(super) struct Reach {
    pub who: String,
    pub files: Arc<[String]>,
    pub reader: Option<Arc<dyn Reads>>,
    pub until: Instant,
    pub room: usize,
}

/// The size of the file at `url`, as `reach` allows.
pub(super) fn size(url: String, reach: Reach) -> Result<u64, String> {
    let reader = granted(&url, &reach)?;
    run(reach.until, reader.size(url))
}

/// The bytes of the file at `url` in `range` (fewer at its end), as `reach` allows: at most the bytes its call has room for.
pub(super) fn read(url: String, range: std::ops::Range<u64>, reach: Reach) -> Result<Vec<u8>, String> {
    let length = range.end - range.start;
    if length > reach.room as u64 {
        return Err(format!("too big: {length} bytes asked, and the call's memory has room for {} (PONDRA_EXTENSION_MB)", reach.room));
    }
    let reader = granted(&url, &reach)?;
    run(reach.until, reader.read(url, range)).map(|b| b.to_vec())
}

/// What reads `url` for this call: when it is under a place the grants name, and the call has a caller to read it as.
fn granted<'a>(url: &str, reach: &'a Reach) -> Result<&'a Arc<dyn Reads>, String> {
    if !reach.files.iter().any(|place| under(url, place)) {
        let granted = match reach.files.is_empty() {
            true => "no files".to_string(),
            false => format!("files under {}", reach.files.join(", ")),
        };
        return Err(format!("not granted: {} may read {granted}, not {url}: an admin grants a place with INSTALL {} FROM '…' WITH (files = '…')", reach.who, reach.who));
    }
    reach.reader.as_ref().ok_or_else(|| format!("{url}: a call no query or statement made reads no file"))
}

/// Is `url` under `place`: the place whole, or followed by a path (`s3://maps` doesn't cover the bucket `maps-other`), with
/// no `.` or `..` segment in what follows that could step out of it?
pub(crate) fn under(url: &str, place: &str) -> bool {
    let Some(rest) = url.strip_prefix(place) else { return false };
    let whole = place.ends_with('/') || rest.is_empty() || rest.starts_with('/');
    let stays = !rest.split(['/', '\\']).any(|s| s == "." || s == "..") && !rest.to_ascii_lowercase().contains("%2e");
    whole && stays
}

/// `f`, on the extensions' runtime, within what is left of the call's time less a tenth the call keeps to answer without it.
fn run<T: Send + 'static>(until: Instant, f: futures::future::BoxFuture<'static, anyhow::Result<T>>) -> Result<T, String> {
    let left = until.saturating_duration_since(crate::clock::now()).mul_f64(0.9);
    if left.is_zero() {
        return Err("timed out: the call's time ran out".to_string());
    }
    match super::http::wait(async move { tokio::time::timeout(left, f).await }) {
        None => Err("the read stopped before it was answered".to_string()),
        Some(Err(_)) => Err("timed out: the call's time ran out".to_string()),
        Some(Ok(answer)) => answer.map_err(|e| format!("{e:#}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_url_is_under_a_place_whole_or_by_its_path() {
        assert!(under("s3://maps/a.txt", "s3://maps/") && under("s3://maps/a/b.txt", "s3://maps") && under("s3://maps", "s3://maps"));
        assert!(under("@tiles/z/1.png", "@tiles/") && under("https://x.example/data/a.csv", "https://x.example/data"));
        assert!(!under("s3://maps-other/a.txt", "s3://maps"), "another bucket that begins so");
        assert!(!under("s3://maps/../other/a.txt", "s3://maps/") && !under("s3://maps/a/./b", "s3://maps/") && !under("s3://maps/%2E%2E/x", "s3://maps/"));
        assert!(!under("s3://other/a.txt", "s3://maps/") && !under("s3://map", "s3://maps"));
    }
}
