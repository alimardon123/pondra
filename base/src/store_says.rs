//! What a bucket or a web server that failed a request did, in words a person reads: which address, and its own answer.
//! object_store says it with the labels of each of its layers, how it retries, and the server's XML as it came:
//!
//! `Generic S3 error: Error performing list request: Error performing GET https://b.s3.amazonaws.com/?list-type=2&prefix=d%2F in 1.4ms -
//! Server returned non-2xx status code: 403 Forbidden: <?xml version="1.0"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`
//!
//! is `https://b.s3.amazonaws.com/ answered 403 Forbidden (AccessDenied): Access Denied`, and where the keys come from. Its error's type is its own, so its text is
//! read; one of another shape stays as it is.

/// Between a request and what came of it, in object_store's text.
const PERFORMING: &str = "Error performing ";
const ANSWERED: &str = "Server returned non-2xx status code: ";

/// The browser page's own store says it plainly already (web/src/fetch.rs): `Generic web error: https://h/x answered 403 Forbidden`, or
/// `Generic web error: error sending request for url (https://h/x): TypeError: Failed to fetch`.
const PAGE: &str = "Generic web error: ";
const UNREACHED: &str = "error sending request for url (";

/// Beside a refusal: where the keys it was asked with come from.
pub const KEYS: &str = " (its keys come from CREATE SECRET, or from the environment Pondra runs in)";

/// `text` with each request that failed in it told so.
pub fn told(text: &str) -> std::borrow::Cow<'_, str> {
    if let Some((before, said)) = text.split_once(PAGE) {
        let unreached = said.strip_prefix(UNREACHED).and_then(|r| r.split_once("): "));
        let said = unreached.map_or(said.to_string(), |(url, why)| format!("{url} wasn't reached: {why}"));
        return format!("{}{said}", unlabelled(before)).into();
    }
    let Some((before, rest)) = text.split_once(PERFORMING) else { return text.into() };
    // (the inner request's: `Error performing list request: Error performing GET …`)
    let rest = rest.rsplit_once(PERFORMING).map_or(rest, |(_, r)| r);
    let Some(said) = asked(rest) else { return text.into() };
    format!("{}{said}", unlabelled(before)).into()
}

/// The status a bucket or a web server refused a request in `text` with (403), if it answered.
pub fn status(text: &str) -> Option<u16> {
    let said = match text.split_once(PAGE) {
        Some((_, said)) => said.split_once(" answered ")?.1,
        None => text.split_once(ANSWERED)?.1,
    };
    said.get(..3)?.parse().ok()
}

/// Whether a server refused part of a file: it sends each one whole (object_store's words).
pub fn sends_whole(said: &str) -> bool { said.contains("Range request not supported") }

/// Whether `text` is a web server's that won't say which files it has: a listing is WebDAV's request, which few servers answer.
pub fn lists_nothing(text: &str) -> bool { text.contains("Error performing PROPFIND ") && status(text).is_some() }

/// `GET https://… in 1.4ms - Server returned …`, told.
fn asked(request: &str) -> Option<String> {
    let (url, rest) = request.split_once(' ')?.1.split_once(" in ")?;
    let (took, came) = rest.split_once(" - ")?;
    let url = url.split_once('?').map_or(url, |(u, _)| u); // (a listing's page, or a signature: nothing to read)
    if let Some(answer) = came.strip_prefix(ANSWERED) {
        let (status, body) = answer.split_once(": ").unwrap_or((answer.trim_end_matches(':'), ""));
        let (code, message) = (tag(body, "Code"), tag(body, "Message"));
        let code = code.map(|c| format!(" ({c})")).unwrap_or_default();
        let message = match (message, body.trim()) {
            (Some(m), _) => format!(": {m}"),
            (None, b) if b.is_empty() || b.starts_with('<') => String::new(), // (a page's HTML says nothing here)
            (None, b) => format!(": {b}"),
        };
        let keys = if status.starts_with("401") || status.starts_with("403") { KEYS } else { "" };
        return Some(format!("{url} answered {status}{code}{message}{keys}"));
    }
    if came.starts_with("Received redirect without LOCATION") {
        return Some(format!("{url} answered that it is kept in another region: say which (REGION in CREATE SECRET, or AWS_REGION where Pondra runs)"));
    }
    let mut why = came;
    while let Some(cause) = ["HTTP error: ", "error sending request: ", "client error (Connect): ", "client error (SendRequest): ", "tcp connect error: "].iter().find_map(|l| why.strip_prefix(l)) {
        why = cause;
    }
    let (took, tries) = match took.split_once(", after ") {
        Some((took, n)) => (took, n.split(' ').next().and_then(|n| n.parse::<u32>().ok()).unwrap_or(0) + 1),
        None => (took, 1),
    };
    let tries = if tries > 1 { format!(", asked {tries} times in {}", rounded(took)) } else { String::new() };
    Some(format!("{url} wasn't reached: {why}{tries}"))
}

/// `16.842931s` as `16.8s`.
fn rounded(took: &str) -> String {
    let n = took.trim_end_matches(char::is_alphabetic);
    n.parse::<f64>().map_or(took.to_string(), |v| format!("{v:.1}{}", &took[n.len()..]))
}

/// What an XML `body` says in `<name>`.
fn tag(body: &str, name: &str) -> Option<String> {
    let said = body.split_once(&format!("<{name}>"))?.1.split_once(&format!("</{name}>"))?.0.trim();
    (!said.is_empty()).then(|| said.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'").replace("&amp;", "&"))
}

/// `before` a request without the labels of object_store's layers at its end: each `Generic S3 error: `, and what an object's kind says.
fn unlabelled(before: &str) -> &str {
    let mut rest = before;
    while let Some(up_to) = rest.strip_suffix(": ") {
        let from = up_to.rfind(": ").map_or(0, |i| i + 2);
        let label = &up_to[from..];
        let known = (label.starts_with("Generic ") || label.starts_with("Object Store")) && label.ends_with(" error")
            || label == "IO error"
            || label.starts_with("The operation lacked "); // (the necessary privileges to complete for path …, or valid authentication credentials)
        if !known {
            break;
        }
        rest = &rest[..from];
    }
    rest
}

#[cfg(test)]
mod tests {
    use super::{status, told};

    #[test]
    fn a_failed_request_is_told_with_its_address_and_its_answer() {
        for (text, said, code) in [
            (r#"s3://nob/lake: Generic S3 error: Error performing list request: Error performing GET https://nob.s3.amazonaws.com/?list-type=2&prefix=lake%2F in 1.605371ms - Server returned non-2xx status code: 403 Forbidden: <?xml version="1.0"?><Error><Code>InvalidAccessKeyId</Code><Message>The AWS Access Key Id you provided does not exist in our records.</Message></Error>"#,
             "s3://nob/lake: https://nob.s3.amazonaws.com/ answered 403 Forbidden (InvalidAccessKeyId): The AWS Access Key Id you provided does not exist in our records. (its keys come from CREATE SECRET, or from the environment Pondra runs in)", Some(403)),
            ("Object Store error: Generic outside the lake error: The operation lacked the necessary privileges to complete for path f.parquet: Error performing HEAD http://127.0.0.1:18411/nob/f.parquet in 3.300968ms - Server returned non-2xx status code: 403 Forbidden: ",
             "http://127.0.0.1:18411/nob/f.parquet answered 403 Forbidden (its keys come from CREATE SECRET, or from the environment Pondra runs in)", Some(403)),
            ("Generic S3 error: Error performing GET http://h/b/x in 1ms - Server returned non-2xx status code: 503 Service Unavailable: <Error><Code>SlowDown</Code></Error>",
             "http://h/b/x answered 503 Service Unavailable (SlowDown)", Some(503)),
            ("Generic GCS error: Error performing GET http://h/b/x in 1ms - Server returned non-2xx status code: 400 Bad Request: no such thing", "http://h/b/x answered 400 Bad Request: no such thing", Some(400)),
            ("Generic HTTP error: Error performing HEAD https://127.0.0.1:1/a.csv in 1.90523288s, after 10 retries, max_retries: 10, retry_timeout: 180s  - HTTP error: error sending request: client error (Connect): tcp connect error: Connection refused (os error 111)",
             "https://127.0.0.1:1/a.csv wasn't reached: Connection refused (os error 111), asked 11 times in 1.9s", None),
            ("Generic S3 error: Error performing HEAD https://b.s3.us-east-1.amazonaws.com/x in 90ms - Received redirect without LOCATION, this normally indicates an incorrectly configured region",
             "https://b.s3.us-east-1.amazonaws.com/x answered that it is kept in another region: say which (REGION in CREATE SECRET, or AWS_REGION where Pondra runs)", None),
            ("Object at location x not found: Error performing GET http://h/b/x in 1ms - Server returned non-2xx status code: 404 Not Found: ", "Object at location x not found: http://h/b/x answered 404 Not Found", Some(404)),
            ("reading http://h/x: Generic outside the lake error: Generic web error: error sending request for url (http://h/x): TypeError: fetch failed",
             "reading http://h/x: http://h/x wasn't reached: TypeError: fetch failed", None),
            ("Object Store error: Generic outside the lake error: Generic web error: http://h/x answered 403 Forbidden", "http://h/x answered 403 Forbidden", Some(403)),
            ("writing t's file: Error performing itself", "writing t's file: Error performing itself", None),
            ("no table nope", "no table nope", None),
        ] {
            assert_eq!(told(text), said);
            assert_eq!(status(text), code, "{text}");
        }
        assert!(super::lists_nothing("Generic HTTP error: Error performing PROPFIND https://h/no.csv in 33ms - Server returned non-2xx status code: 405 Method Not Allowed: <html>"));
        assert!(!super::lists_nothing("Generic HTTP error: Error performing PROPFIND https://h/no.csv in 33ms - HTTP error: error sending request"), "not reached");
    }
}
