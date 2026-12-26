//! A machine's folders as the floors' stores (redesign §9, step 16 piece C2), which only the hosts install
//! (`buckets::Buckets::folder`, `Buckets::spill`; `hosted.rs`): a lake in a folder (`Local`, with the conditional overwrite
//! a folder refuses and its turns among the processes that share it), and the folder a lake in memory spills to past its
//! budget (`spill`, read a piece at a time). A page has no folder: it installs neither, and the floors refuse a folder by name.
use crate::buckets::{Store, PIECE};
use anyhow::Context;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{GetResultPayload, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use std::ops::Range;
use std::sync::Arc;

/// Makes a lake's folder where there is none, its user's alone: other users would read its catalog and keys. One already there
/// keeps its permissions. The one maker of a lake's folder, whatever opens it (a client that made its own left it open to
/// every user of the machine). A server's address (`localhost:8080`) is refused: it was made a new lake, empty, which then
/// knew none of the server's tables.
pub fn make(dir: &str) -> anyhow::Result<()> {
    let at = std::path::Path::new(dir);
    if let Some(name) = at.file_name().and_then(|n| n.to_str()).filter(|n| address(n) && !at.exists()) {
        return Err(pondra_base::codes::coded("22023", format!("{name} is a server's address, and no folder here has that name: connect to http://{name} (for a new lake in a folder named so, make the folder first)")));
    }
    let mut made = std::fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut made, 0o700);
    made.recursive(true).create(dir).with_context(|| format!("no folder {dir}"))
}

/// Is `name` a server's address: `localhost` or a host with a dot in it, then a port (`localhost:8080`, `10.0.0.5:8080`)? Not a
/// time (`12:30`), nor a name of one's own (`run:1`).
fn address(name: &str) -> bool {
    let host = |h: &str| h == "localhost" || (h.contains('.') && h.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '.'));
    name.split_once(':').is_some_and(|(h, port)| host(h) && port.parse::<u16>().is_ok())
}

/// A folder's store, made if it isn't there (`make`).
pub fn folder(url: &str) -> anyhow::Result<(String, Store)> {
    make(url)?;
    let dir = std::fs::canonicalize(url)?.to_string_lossy().trim_start_matches(r"\\?\").to_string(); // (Windows verbatim prefix)
    // (`Local`: SlateDB's collector advances its manifest and compactions boundary files with conditional
    // overwrites, and a folder that refuses them never deletes those files. The soak of one local lake
    // for 5 hours grew its catalog from 206 to 13,373 objects, and commits' p95 from 0.4 to 5.2 ms. The
    // boundary stays on (`boundary_files_enabled`): it is what lets a reader whose manifest's successor was
    // deleted list again. The lock in `Local` orders one process's updates only: a folder has one writer,
    // and a writer fenced by a newer one restarts (`fatal`).)
    // (each write is flushed to the disk, the file and then its folder, before it returns: a commit acknowledged on a
    // folder survives a power loss as one in a bucket does, and a catalog file renamed into place is never found
    // empty after one. It cost a one-client commit 1.0 ms at the median, 8 clients 10% of their commits a second and a
    // 1M-row INSERT 3%, on a sandbox's ext4: 10-31)
    Ok((dir.clone(), Arc::new(Local(LocalFileSystem::new_with_prefix(&dir)?.with_fsync(true)))))
}

/// A path on this machine as a `file://` URL, if it is one (`Buckets::file_url`).
pub fn file_url(path: &str) -> Option<url::Url> {
    url::Url::from_file_path(path).ok()
}

/// A local folder's store. `LocalFileSystem` refuses a conditional overwrite (`PutMode::Update`), and
/// SlateDB's collector advances its boundary files with one: from the collector's second pass on, its
/// manifest and compactions passes failed and deleted nothing. So an `Update` here is a head and an
/// overwrite with the e-tag checked between them (a folder's version is its e-tag alone: `version` is
/// None there); every other call is the folder's own.
#[derive(Debug)]
pub struct Local(pub LocalFileSystem);

/// One process's conditional updates of a folder take turns here, so a check and the overwrite after it
/// never interleave. (Not `Lake::replace`'s `ONE`, which is held across its own put.)
static UPDATES: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

impl std::fmt::Display for Local {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.0.fmt(f) }
}

#[async_trait::async_trait]
impl ObjectStore for Local {
    async fn put_opts(&self, at: &Path, body: object_store::PutPayload, opts: PutOptions) -> object_store::Result<object_store::PutResult> {
        /// Processes sharing a folder (nodes on one NFS, EFS or Filestore share, the chart's `sharedStorage`) take their
        /// turns through a lock on this file in its root (`flock`, which an NFS client takes on the server): any node saves
        /// a user's file with `if_match` (`Lake::replace`), and two saves through two nodes both passed the check (T13,
        /// 12-05). Its name ends `#0`, the form of object_store's own files in flight, which a folder's listing leaves out.
        const TURNS: &str = ".pondra-updates#0";
        /// This process's turn among the processes that share the folder, held until the file is dropped. None where the
        /// file system takes no locks (an NFS share mounted `nolock`): said once, and one process's turns (`UPDATES`) are
        /// all there is, as before.
        async fn turn(at: std::path::PathBuf) -> Option<std::fs::File> {
            static SAID: std::sync::Once = std::sync::Once::new();
            let file = at.clone();
            let locked = tokio::task::spawn_blocking(move || -> std::io::Result<std::fs::File> {
                let f = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(&file)?;
                f.lock()?;
                Ok(f)
            })
            .await;
            match locked {
                Ok(Ok(f)) => Some(f),
                Ok(Err(e)) => {
                    SAID.call_once(|| eprintln!("no lock on {} ({e}): only one process may write this folder", at.display()));
                    None
                }
                Err(_) => None,
            }
        }
        let PutMode::Update(version) = &opts.mode else { return self.0.put_opts(at, body, opts).await };
        let _turn = UPDATES.lock().await;
        let _shared = turn(self.0.path_to_filesystem(&Path::from("_"))?.with_file_name(TURNS)).await; // (the other processes')
        let refused = |why: String| object_store::Error::Precondition { path: at.to_string(), source: why.into() };
        let current = match self.0.head(at).await {
            Ok(meta) => meta.e_tag,
            Err(object_store::Error::NotFound { .. }) => return Err(refused("there is no object to update".into())),
            Err(e) => return Err(e),
        };
        if current != version.e_tag {
            return Err(refused(format!("its e-tag is {current:?}, not {:?}", version.e_tag)));
        }
        // (the attributes stay: LocalFileSystem refuses them by name, before it writes anything)
        self.0.put_opts(at, body, PutOptions { mode: PutMode::Overwrite, ..opts }).await
    }
    async fn put_multipart_opts(&self, at: &Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(at, opts).await
    }
    async fn get_opts(&self, at: &Path, opts: object_store::GetOptions) -> object_store::Result<object_store::GetResult> { self.0.get_opts(at, opts).await }
    async fn get_ranges(&self, at: &Path, ranges: &[std::ops::Range<u64>]) -> object_store::Result<Vec<bytes::Bytes>> { self.0.get_ranges(at, ranges).await }
    fn delete_stream(&self, at: futures::stream::BoxStream<'static, object_store::Result<Path>>) -> futures::stream::BoxStream<'static, object_store::Result<Path>> { self.0.delete_stream(at) }
    fn list(&self, prefix: Option<&Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> { self.0.list(prefix) }
    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> { self.0.list_with_offset(prefix, offset) }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> { self.0.list_with_delimiter(prefix).await }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: object_store::CopyOptions) -> object_store::Result<()> { self.0.copy_opts(from, to, opts).await }
    async fn rename_opts(&self, from: &Path, to: &Path, opts: object_store::RenameOptions) -> object_store::Result<()> { self.0.rename_opts(from, to, opts).await }
}

/// The store of the folder at `dir` a lake in memory spills its objects to (its platform's `"memory"` space: `memory_lake`'s
/// `Disk`): the folder's own, each file read a piece at a time (`Pieces`).
pub fn spill(dir: &std::path::Path) -> object_store::Result<Store> { Ok(Arc::new(Pieces(LocalFileSystem::new_with_prefix(dir)?))) }

/// A spill folder's store: the folder's own, but a file it reads comes as a stream of pieces (`pieces`), not as the file's own
/// stream, which reads 8 KB a blocking call and made queries over a spilled lake 1.4x slower.
#[derive(Debug)]
struct Pieces(LocalFileSystem);

impl std::fmt::Display for Pieces {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { self.0.fmt(f) }
}

#[async_trait::async_trait]
impl ObjectStore for Pieces {
    async fn put_opts(&self, at: &Path, body: object_store::PutPayload, opts: PutOptions) -> object_store::Result<object_store::PutResult> { self.0.put_opts(at, body, opts).await }
    async fn put_multipart_opts(&self, at: &Path, opts: object_store::PutMultipartOptions) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.0.put_multipart_opts(at, opts).await
    }
    async fn get_opts(&self, at: &Path, opts: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
        let mut found = self.0.get_opts(at, opts).await?;
        if let GetResultPayload::File(file, _) = found.payload {
            found.payload = GetResultPayload::Stream(pieces(file, found.range.clone(), PIECE).map_err(read_failed).boxed());
        }
        Ok(found)
    }
    async fn get_ranges(&self, at: &Path, ranges: &[Range<u64>]) -> object_store::Result<Vec<bytes::Bytes>> { self.0.get_ranges(at, ranges).await }
    fn delete_stream(&self, at: BoxStream<'static, object_store::Result<Path>>) -> BoxStream<'static, object_store::Result<Path>> { self.0.delete_stream(at) }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> { self.0.list(prefix) }
    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> { self.0.list_with_offset(prefix, offset) }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<object_store::ListResult> { self.0.list_with_delimiter(prefix).await }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: object_store::CopyOptions) -> object_store::Result<()> { self.0.copy_opts(from, to, opts).await }
    async fn rename_opts(&self, from: &Path, to: &Path, opts: object_store::RenameOptions) -> object_store::Result<()> { self.0.rename_opts(from, to, opts).await }
}

/// What one blocking call reads of a file on this machine that a query names (`buckets::streamed`).
pub const STEP: u64 = 1 << 20;

/// `range` of a file as a stream of pieces of at most `piece` bytes, each read in one blocking call: a file's own stream, as its
/// store gives it, reads 8 KB a call, each handed to another thread, which took longer than what most readers do with the bytes.
/// The file stays open while it is read: deleted or replaced meanwhile, it still reads as it was.
pub fn pieces(file: std::fs::File, range: Range<u64>, piece: u64) -> impl futures::Stream<Item = std::io::Result<bytes::Bytes>> + Send + 'static {
    futures::stream::try_unfold((file, range.start), move |(mut file, at)| async move {
        if at >= range.end {
            return Ok(None);
        }
        let len = (range.end - at).min(piece);
        let read = tokio::task::spawn_blocking(move || {
            use std::io::{Read, Seek, SeekFrom};
            let mut bytes = Vec::with_capacity(len as usize);
            file.seek(SeekFrom::Start(at))?;
            if (&mut file).take(len).read_to_end(&mut bytes)? as u64 != len {
                return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "the file became shorter while it was read"));
            }
            Ok((file, bytes))
        });
        let (file, bytes) = read.await.map_err(std::io::Error::other)??;
        Ok(Some((bytes::Bytes::from(bytes), (file, at + len))))
    })
}

/// A spilled file's read that failed.
fn read_failed(e: std::io::Error) -> object_store::Error { object_store::Error::Generic { store: "memory", source: format!("reading a lake's file spilled to disk: {e}").into() } }

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn a_new_lake_s_folder_is_its_user_s_alone() {
        let at = std::env::temp_dir().join(format!("pondra-made-{}", std::process::id()));
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let named = |p: &std::path::Path| p.to_str().unwrap().to_string();
        folder(&named(&at.join("a/lake"))).unwrap();
        assert_eq!((mode(&at.join("a")), mode(&at.join("a/lake"))), (0o700, 0o700));
        // (one already there keeps its permissions)
        std::fs::set_permissions(at.join("a"), std::fs::Permissions::from_mode(0o755)).unwrap();
        make(&named(&at.join("a"))).unwrap();
        assert_eq!(mode(&at.join("a")), 0o755);
        // (a server's address is no new lake's name, but a folder there already has the name it has)
        let e = make(&named(&at.join("localhost:8080"))).unwrap_err().to_string();
        assert!(e.contains("http://localhost:8080") && !at.join("localhost:8080").exists(), "{e}");
        std::fs::create_dir(at.join("localhost:8080")).unwrap();
        make(&named(&at.join("localhost:8080"))).unwrap();
        std::fs::remove_dir_all(&at).unwrap();
    }

    #[test]
    fn a_host_and_its_port_is_an_address() {
        for name in ["localhost:8080", "10.0.0.5:8080", "db-1.example.org:80"] {
            assert!(address(name), "{name}");
        }
        for name in ["lake", "12:30", "backup-2026-12-24T12:30", "run:1", "a b.c:80", "localhost:", "localhost:99999", ":8080"] {
            assert!(!address(name), "{name}");
        }
    }

    /// Any range of a file, in pieces of the size asked, whole after the file is deleted; one that became shorter is an error, never fewer bytes.
    #[tokio::test]
    async fn a_file_is_streamed_in_pieces() {
        let at = std::env::temp_dir().join(format!("pondra-pieces-{}", std::process::id()));
        let bytes: Vec<u8> = (0..1000u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(&at, &bytes).unwrap();
        let open = || std::fs::File::open(&at).unwrap();
        for (range, piece, sizes) in [(0..1000, 400, vec![400, 400, 200]), (100..900, 400, vec![400, 400]), (7..8, 400, vec![1]), (5..5, 400, vec![]), (0..1000, 1000, vec![1000])] {
            let got: Vec<bytes::Bytes> = pieces(open(), range.clone(), piece).try_collect().await.unwrap();
            assert_eq!(got.iter().map(|b| b.len()).collect::<Vec<_>>(), sizes, "{range:?}");
            assert_eq!(got.concat(), bytes[range.start as usize..range.end as usize], "{range:?}");
        }
        let whole = pieces(open(), 0..1000, 400);
        std::fs::remove_file(&at).unwrap(); // (still open: it reads as it was)
        assert_eq!(whole.try_collect::<Vec<_>>().await.unwrap().concat(), bytes);
        std::fs::write(&at, &bytes).unwrap();
        let mut short = Box::pin(pieces(open(), 0..1000, 400));
        assert_eq!(short.next().await.unwrap().unwrap().len(), 400);
        std::fs::OpenOptions::new().write(true).open(&at).unwrap().set_len(600).unwrap();
        assert_eq!(short.next().await.unwrap().unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
        std::fs::remove_file(&at).unwrap();
    }
}
