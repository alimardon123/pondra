//! A node's store door (`served.rs`) and the store that reads it (`served_store.rs`), tested together: only the hosts use both.

#[cfg(test)]
mod tests {
    use crate::served::{door, files_door};
    use crate::served_store::Served;
    use crate::store::Store;
    use axum::http::StatusCode;
    use axum::middleware;
    use axum::response::IntoResponse;
    use axum::Router;
    use chrono::DateTime;
    use futures::stream::BoxStream;
    use futures::TryStreamExt;
    use object_store::local::LocalFileSystem;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{Attribute, CopyMode, CopyOptions, Error as E, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, UpdateVersion};
    use std::ops::Range;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::sync::Arc;

    const MIB: u64 = 1 << 20;

    /// Serve `app` on a port of this machine.
    async fn serve(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("127.0.0.1:{port}")
    }

    /// The store's door, mounted as the node mounts it.
    async fn serve_store(store: Store) -> String { serve(Router::new().nest_service("/cluster/store", door(store))).await }

    /// The variant of an error: what the two sides must agree on.
    fn variant(e: &E) -> &'static str {
        match e {
            E::NotFound { .. } => "NotFound",
            E::AlreadyExists { .. } => "AlreadyExists",
            E::Precondition { .. } => "Precondition",
            E::NotModified { .. } => "NotModified",
            E::NotImplemented { .. } => "NotImplemented",
            E::NotSupported { .. } => "NotSupported",
            E::PermissionDenied { .. } => "PermissionDenied",
            E::Unauthenticated { .. } => "Unauthenticated",
            E::InvalidPath { .. } => "InvalidPath",
            E::Generic { .. } => "Generic",
            _ => "other",
        }
    }

    fn outcome<T>(r: object_store::Result<T>) -> Result<(), &'static str> { r.map(|_| ()).map_err(|e| variant(&e)) }

    /// A read as the test compares it: the metadata, the range and the bytes (none for a HEAD), or
    /// the failure's variant.
    type Read = Result<(ObjectMeta, Range<u64>, Vec<u8>), &'static str>;

    async fn read(r: object_store::Result<GetResult>, head: bool) -> Read {
        let got = r.map_err(|e| variant(&e))?;
        let (meta, span) = (got.meta.clone(), got.range.clone());
        let bytes = if head { Vec::new() } else { got.bytes().await.map_err(|e| variant(&e))?.to_vec() };
        Ok((meta, span, bytes))
    }

    /// Read `at` through the `Served` and on the store, and say they agree.
    async fn both_reads(served: &Served, store: &Store, at: &Path, opts: GetOptions, case: &str) {
        let head = opts.head;
        let a = read(served.get_opts(at, opts.clone()).await, head).await;
        let b = read(store.get_opts(at, opts).await, head).await;
        assert_eq!(a, b, "get {case}");
    }

    fn ranged(r: GetRange) -> GetOptions { GetOptions { range: Some(r), ..Default::default() } }

    /// A listing, sorted by path (a store's own order is its business).
    async fn listed(s: BoxStream<'static, object_store::Result<ObjectMeta>>) -> Result<Vec<ObjectMeta>, &'static str> {
        let mut all: Vec<ObjectMeta> = s.try_collect().await.map_err(|e| variant(&e))?;
        all.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
        Ok(all)
    }

    /// A delimited listing, both sorted.
    async fn delimited(r: object_store::Result<ListResult>) -> Result<(Vec<ObjectMeta>, Vec<String>), &'static str> {
        let r = r.map_err(|e| variant(&e))?;
        let mut objects = r.objects;
        objects.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
        let mut prefixes: Vec<String> = r.common_prefixes.iter().map(Path::to_string).collect();
        prefixes.sort();
        Ok((objects, prefixes))
    }

    /// The whole checklist against one store, once through the door and once on the store itself.
    /// `updates`: the store changes an object in place (a memory store does; a local disk refuses).
    async fn check(store: Store, updates: bool) {
        let at = serve_store(store.clone()).await;
        let served = Served::new(&at);
        let path = Path::from("k/one");

        // put, and what the put answers is what the store has
        let put = served.put(&path, PutPayload::from_static(b"hello")).await.expect("put through the Served");
        let head = store.head(&path).await.expect("the store has the object");
        assert_eq!((&put.e_tag, &put.version), (&head.e_tag, &head.version), "put: the PutResult is the store's");
        let e_tag = head.e_tag.clone().expect("an e-tag");

        // gets: the whole object, every kind of range, a range past the end, Suffix(0), HEAD
        for (case, opts) in [
            ("whole", GetOptions::default()),
            ("2..5", ranged(GetRange::Bounded(2..5))),
            ("0..5, ending on the last byte", ranged(GetRange::Bounded(0..5))),
            ("an offset", ranged(GetRange::Offset(2))),
            ("a suffix", ranged(GetRange::Suffix(3))),
            ("a range past the end", ranged(GetRange::Bounded(3..100))),
            ("suffix 0", ranged(GetRange::Suffix(0))),
            ("head", GetOptions { head: true, ..Default::default() }),
        ] {
            both_reads(&served, &store, &path, opts, case).await;
        }

        // an empty object, whole and with a suffix
        let empty = Path::from("k/empty");
        served.put(&empty, PutPayload::default()).await.expect("put an empty object");
        both_reads(&served, &store, &empty, GetOptions::default(), "an empty object, whole").await;
        both_reads(&served, &store, &empty, ranged(GetRange::Suffix(5)), "an empty object, suffix 5").await;

        // a 9 MiB object: streamed, whole and by a range
        let big = Path::from("k/big");
        let bytes: Vec<u8> = (0..9 * MIB).map(|i| (i % 251) as u8).collect();
        served.put(&big, PutPayload::from(bytes)).await.expect("put 9 MiB");
        both_reads(&served, &store, &big, GetOptions::default(), "9 MiB, whole").await;
        both_reads(&served, &store, &big, ranged(GetRange::Bounded(1..9_000_000)), "9 MiB, 1..9000000").await;

        // conditional gets, and a missing path
        both_reads(&served, &store, &path, GetOptions { if_none_match: Some(e_tag.clone()), ..Default::default() }, "if_none_match its e-tag").await;
        both_reads(&served, &store, &path, GetOptions { if_match: Some("wrong-etag".into()), ..Default::default() }, "if_match a wrong e-tag").await;
        both_reads(&served, &store, &path, GetOptions { if_match: Some(e_tag.clone()), ..Default::default() }, "if_match the e-tag").await;
        both_reads(&served, &store, &Path::from("k/missing"), GetOptions::default(), "a missing path").await;

        // creates: the second is AlreadyExists on both sides
        let fresh = Path::from("k/fresh");
        let create = || PutOptions { mode: PutMode::Create, ..Default::default() };
        served.put_opts(&fresh, PutPayload::from_static(b"a"), create()).await.expect("the first create");
        assert_eq!(
            outcome(served.put_opts(&fresh, PutPayload::from_static(b"b"), create()).await),
            outcome(store.put_opts(&fresh, PutPayload::from_static(b"b"), create()).await),
            "create twice"
        );

        // updates: a wrong e-tag is refused; the right one changes the bytes where the store allows it
        let update = |e_tag: &str| PutOptions { mode: PutMode::Update(UpdateVersion { e_tag: Some(e_tag.into()), version: None }), ..Default::default() };
        assert_eq!(
            outcome(served.put_opts(&path, PutPayload::from_static(b"nope"), update("wrong-etag")).await),
            outcome(store.put_opts(&path, PutPayload::from_static(b"nope"), update("wrong-etag")).await),
            "update with a wrong e-tag"
        );
        if updates {
            served.put_opts(&path, PutPayload::from_static(b"changed"), update(&e_tag)).await.expect("update with the right e-tag");
            both_reads(&served, &store, &path, GetOptions::default(), "after an update").await;
        } else {
            assert_eq!(
                outcome(served.put_opts(&path, PutPayload::from_static(b"changed"), update(&e_tag)).await),
                Err("NotImplemented"),
                "an update the store refuses by name"
            );
        }

        // a path with every awkward character: put, get, list, copy and delete under one Path
        let awkward = Path::from("files/a b#%é?.txt");
        served.put(&awkward, PutPayload::from_static(b"awkward")).await.expect("put an awkward path");
        both_reads(&served, &store, &awkward, GetOptions::default(), "an awkward path").await;
        let files = Path::from("files");
        assert_eq!(listed(served.list(Some(&files))).await, listed(store.list(Some(&files))).await, "list an awkward path");
        let copied = Path::from("files/copy b#%é?.txt");
        served.copy_opts(&awkward, &copied, CopyOptions::default()).await.expect("copy an awkward path");
        both_reads(&served, &store, &copied, GetOptions::default(), "a copy of an awkward path").await;
        served.delete(&awkward).await.expect("delete an awkward path");
        both_reads(&served, &store, &awkward, GetOptions::default(), "a deleted awkward path").await;

        // copies: Create onto an existing path is AlreadyExists; a copy reads back its bytes
        let k_copy = Path::from("k/copy");
        assert_eq!(
            outcome(served.copy_opts(&path, &path, CopyOptions { mode: CopyMode::Create, ..Default::default() }).await),
            outcome(store.copy_opts(&path, &path, CopyOptions { mode: CopyMode::Create, ..Default::default() }).await),
            "copy Create onto an existing path"
        );
        served.copy_opts(&path, &k_copy, CopyOptions::default()).await.expect("copy");
        both_reads(&served, &store, &k_copy, GetOptions::default(), "a copy").await;

        // deletes: the path is gone, and a delete of a missing path is Ok
        served.delete(&k_copy).await.expect("delete");
        both_reads(&served, &store, &k_copy, GetOptions::default(), "after a delete").await;
        served.delete(&Path::from("k/never")).await.expect("a delete of a missing path is Ok");

        // a multipart upload of three parts reads back as their concatenation
        let multi = Path::from("k/multi");
        let mut upload = served.put_multipart_opts(&multi, PutMultipartOptions::default()).await.expect("start an upload");
        for part in ["one-", "two-", "three"] {
            upload.put_part(PutPayload::from_static(part.as_bytes())).await.expect("a part");
        }
        upload.complete().await.expect("complete");
        both_reads(&served, &store, &multi, GetOptions::default(), "multipart").await;

        // what the door doesn't carry is refused by name, before anything is sent
        let with_attribute = PutOptions { attributes: [(Attribute::ContentType, "text/plain")].into_iter().collect(), ..Default::default() };
        assert_eq!(outcome(served.put_opts(&fresh, PutPayload::from_static(b"x"), with_attribute).await), Err("NotImplemented"), "an attribute");
        let since = GetOptions { if_modified_since: Some(DateTime::from_timestamp_nanos(0)), ..Default::default() };
        assert_eq!(outcome(served.get_opts(&path, since).await), Err("NotImplemented"), "if_modified_since");

        // listings: 2,500 objects under p/ and one under p/q/
        for i in 0..2_500 {
            served.put(&Path::from(format!("p/obj-{i:05}")), PutPayload::from_static(b"x")).await.expect("put");
        }
        served.put(&Path::from("p/q/x"), PutPayload::from_static(b"x")).await.expect("put");
        let p = Path::from("p");
        let all = listed(store.list(Some(&p))).await;
        assert_eq!(all.as_ref().map(Vec::len), Ok(2501), "the store lists 2,501");
        assert_eq!(listed(served.list(Some(&p))).await, all, "list p");
        let offset = all.as_ref().expect("a listing")[999].location.clone();
        assert_eq!(
            listed(served.list_with_offset(Some(&p), &offset)).await,
            listed(store.list_with_offset(Some(&p), &offset)).await,
            "list_with_offset from the 1,000th"
        );
        let split = delimited(served.list_with_delimiter(Some(&p)).await).await;
        assert_eq!(split, delimited(store.list_with_delimiter(Some(&p)).await).await, "list_with_delimiter p");
        let (objects, prefixes) = split.expect("a delimited listing");
        assert_eq!((objects.len(), prefixes), (2500, vec!["p/q".to_string()]), "p/'s objects and prefixes");

        // the awkward answers: a copy's and a listing's errors and variants agree (above); a Range the
        // door can't read is a 400 with the door's header, from a client that never sends it
        let raw = reqwest::Client::new().get(format!("http://{at}/cluster/store/k/one")).header("range", "bytes=x").send().await.expect("a request");
        assert_eq!(
            (raw.status().as_u16(), raw.headers().get("x-pondra-store").and_then(|v| v.to_str().ok()).map(str::to_string)),
            (400, Some("1".to_string())),
            "a Range the door can't read"
        );

        // a node without a door answers Generic, naming the door
        let plain = serve(Router::new()).await;
        let err = Served::new(&plain).get(&path).await.expect_err("no door, no object");
        assert!(matches!(err, E::Generic { .. }) && err.to_string().contains("without a store door"), "no door: {err}");
    }

    /// Retries, in front of the door: 503 to the first requests it sees, then the door's answers.
    async fn check_retries(store: Store) {
        let fails = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(AtomicUsize::new(0));
        let (f, s) = (fails.clone(), seen.clone());
        let flaky = Router::new()
            .nest_service("/cluster/store", door(store.clone()))
            .layer(middleware::from_fn(move |req: axum::extract::Request, next: middleware::Next| {
                let (f, s) = (f.clone(), s.clone());
                async move {
                    s.fetch_add(1, SeqCst);
                    if f.fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1)).is_ok() {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    next.run(req).await
                }
            }));
        let via = Served::new(&serve(flaky).await);
        store.put(&Path::from("k/one"), PutPayload::from_static(b"hello")).await.expect("put on the store");

        fails.store(2, SeqCst);
        seen.store(0, SeqCst);
        via.get(&Path::from("k/one")).await.expect("a get answered 503 twice is sent again");
        assert_eq!(seen.load(SeqCst), 3, "a get is tried 3 times");

        fails.store(1, SeqCst);
        seen.store(0, SeqCst);
        let refused = Path::from("k/refused");
        let err = via
            .put_opts(&refused, PutPayload::from_static(b"z"), PutOptions { mode: PutMode::Create, ..Default::default() })
            .await
            .expect_err("a create answered 503 is an error at once");
        assert_eq!((variant(&err), seen.load(SeqCst)), ("Generic", 1), "a conditional write is sent once");
        assert!(matches!(store.head(&refused).await, Err(E::NotFound { .. })), "the store holds nothing");
    }

    /// A request its holder never answers (nothing listens there) is `Unreached`, through anyhow's chain: a node opening its
    /// lake waits for its holder on one (`node::run`). An answer, even a refusal, is not.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_holder_that_never_answers_is_unreached() {
        let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let at = gone.local_addr().unwrap().to_string();
        drop(gone); // (its port, with nothing listening)
        let err = Served::new(&at).head(&Path::from("_moving")).await.expect_err("nothing listens");
        assert!(crate::served_store::unreached(&anyhow::Error::from(err).context("opening the lake")), "no answer is Unreached");
        let plain = serve(Router::new()).await;
        let err = Served::new(&plain).head(&Path::from("_moving")).await.expect_err("no door");
        assert!(!crate::served_store::unreached(&anyhow::Error::from(err)), "an answer is not Unreached");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_served_store_answers_as_the_store_does() {
        let memory: Store = Arc::new(InMemory::new());
        check(memory.clone(), true).await;
        check_retries(memory).await;

        let dir = std::env::temp_dir().join(format!("pondra-served-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let disk: Store = Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());
        check(disk, false).await;
        std::fs::remove_dir_all(&dir).ok();

        // (a lake's folder as `open_store` opens it: it takes the conditional overwrites)
        let dir = std::env::temp_dir().join(format!("pondra-served-folder-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let folder: Store = Arc::new(crate::folders::Local(LocalFileSystem::new_with_prefix(&dir).unwrap()));
        check(folder, true).await;
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A joined page's store reads the lake's files through its node, as the node's own store answers them: a whole read,
    /// a suffix, a head, a listing and a missing file. The catalog and every write are refused by name, and nothing is written.
    #[tokio::test]
    async fn a_joined_page_reads_a_lakes_files_through_its_node() {
        let store: Store = Arc::new(InMemory::new());
        store.put(&Path::from("data/t/a.parquet"), PutPayload::from_static(b"0123456789")).await.expect("a data file");
        store.put(&Path::from("catalog/x"), PutPayload::from_static(b"catalog")).await.expect("a catalog object");
        let at = serve(Router::new().nest_service("/store", files_door(store.clone()))).await;
        let joined = crate::joined::Joined::new(&format!("http://{at}"), "Bearer page-session");
        let file = Path::from("data/t/a.parquet");

        let whole = joined.get(&file).await.expect("a get");
        assert_eq!(whole.meta.size, 10, "the size the door sends");
        assert_eq!(whole.bytes().await.expect("the bytes").to_vec(), b"0123456789".to_vec());
        let tail = joined.get_opts(&file, ranged(GetRange::Suffix(4))).await.expect("a suffix get");
        assert_eq!(tail.range, 6..10, "the span the door answers");
        assert_eq!(tail.bytes().await.expect("the bytes").to_vec(), b"6789".to_vec());
        assert_eq!(joined.head(&file).await.expect("a head").size, 10);

        let found = listed(joined.list(Some(&Path::from("data")))).await.expect("a listing");
        assert_eq!(found.iter().map(|m| m.location.to_string()).collect::<Vec<_>>(), ["data/t/a.parquet"]);
        let split = joined.list_with_delimiter(Some(&Path::from("data/t"))).await.expect("a delimited listing");
        assert_eq!(split.objects.len(), 1, "the file, under its folder");

        let missing = joined.get(&Path::from("data/x")).await.expect_err("a missing file");
        assert!(matches!(missing, E::NotFound { .. }), "a missing file: {missing}");
        let catalog = joined.get(&Path::from("catalog/x")).await.expect_err("a catalog object");
        assert!(matches!(catalog, E::NotFound { .. }), "the catalog is not there for a page: {catalog}");
        assert!(listed(joined.list(Some(&Path::from("catalog")))).await.expect("a listing of the catalog").is_empty(), "nor is a listing of it");
        let write = joined.put(&Path::from("data/t/b.parquet"), PutPayload::from_static(b"new")).await.expect_err("a put");
        assert!(matches!(write, E::NotSupported { .. }), "a put is refused by name: {write}");
        store.head(&Path::from("data/t/b.parquet")).await.expect_err("a refused put wrote nothing");
    }
}
