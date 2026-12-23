//! This machine as its OS says (redesign §8, step 2): the native [`Machine`](crate::machine::Machine) and
//! [`Net`](crate::net::Net), which the program and a library's process install at their start (`cli::main`,
//! `Node::start`). Linux reads `/proc` and the cgroup's limit; elsewhere the OS's own calls (sysinfo); the free disk is
//! `statvfs` on Unix.
use crate::machine::Machine;
use std::path::Path;
use std::sync::OnceLock;

/// The machine this process runs on.
#[derive(Default)]
pub struct Os {
    // (read once: the machine's memory and name don't change while it runs)
    ram: OnceLock<Option<usize>>,
    name: OnceLock<Option<String>>,
}

impl Machine for Os {
    /// The machine's memory: `/proc/meminfo` on Linux, the OS's own call elsewhere. Less when a cgroup limits this
    /// process (a container, a service with `MemoryMax`): `/proc/meminfo` is the host's, and a node in a 4 GB container
    /// on a 64 GB host sized its queries for 64 and was killed.
    fn ram(&self) -> Option<usize> { *self.ram.get_or_init(read_ram) }

    /// The machine's name, as the OS says (its host name).
    fn name(&self) -> Option<&str> { self.name.get_or_init(sysinfo::System::host_name).as_deref() }

    /// This process's resident memory: `/proc/self/statm` on Linux, the OS's own call elsewhere.
    fn resident(&self) -> Option<usize> {
        let proc = std::fs::read_to_string("/proc/self/statm").ok().and_then(|s| s.split_whitespace().nth(1)?.parse::<usize>().ok());
        proc.map(|pages| pages * page_size()).or_else(|| {
            use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System};
            let (pid, mut s) = (sysinfo::get_current_pid().ok()?, System::new());
            s.refresh_processes_specifics(ProcessesToUpdate::Some(&[pid]), false, ProcessRefreshKind::nothing().with_memory());
            Some(s.process(pid)?.memory() as usize).filter(|&b| b > 0)
        })
    }

    /// The machine's cores (its cgroup's, as the standard library reads them), else 2.
    fn cores(&self) -> usize { std::thread::available_parallelism().map_or(2, |n| n.get()) }

    /// The kernel's own id of this start, or the time it was at.
    fn boot(&self) -> Option<String> {
        let id = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").ok().map(|id| id.trim().to_string());
        id.or_else(|| Some(sysinfo::System::boot_time()).filter(|t| *t > 0).map(|t| t.to_string()))
    }

    fn space(&self, dir: &Path) -> Option<(u64, u64)> {
        #[cfg(unix)]
        {
            let at = std::ffi::CString::new(dir.ancestors().find(|a| a.exists())?.as_os_str().as_encoded_bytes()).ok()?;
            let s = unsafe {
                let mut s: libc::statvfs = std::mem::zeroed();
                (libc::statvfs(at.as_ptr(), &mut s) == 0).then_some(s)
            }?;
            Some((s.f_bavail as u64 * s.f_frsize as u64, s.f_blocks as u64 * s.f_frsize as u64))
        }
        #[cfg(not(unix))]
        {
            let _ = dir;
            None
        }
    }

    /// `ulimit -n`, the soft limit, on Unix. (Windows limits no process's sockets so. sysinfo's own answer is a constant on a Mac.)
    fn files(&self) -> Option<usize> {
        #[cfg(unix)]
        {
            let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
            let read = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == 0;
            read.then(|| usize::try_from(limit.rlim_cur).unwrap_or(usize::MAX))
        }
        #[cfg(not(unix))]
        {
            None
        }
    }
}

fn read_ram() -> Option<usize> {
    let proc = std::fs::read_to_string("/proc/meminfo").ok().and_then(|m| m.lines().find_map(|l| l.strip_prefix("MemTotal:")?.trim().strip_suffix("kB")?.trim().parse::<usize>().ok()));
    proc.map(|kb| (kb << 10).min(cgroup_memory().unwrap_or(usize::MAX))).or_else(|| {
        let s = sysinfo::System::new_with_specifics(sysinfo::RefreshKind::nothing().with_memory(sysinfo::MemoryRefreshKind::nothing().with_ram()));
        Some(s.total_memory() as usize).filter(|&b| b > 0)
    })
}

/// The least memory limit of this process's cgroups and their parents (v2 `memory.max`, v1
/// `memory.limit_in_bytes`; "max" or none: no limit). In a container the cgroup is its root.
fn cgroup_memory() -> Option<usize> {
    let groups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let limits = groups.lines().filter_map(|line| {
        let (controllers, path) = line.split_once(':')?.1.split_once(':')?; // "0::/path" (v2), "4:memory:/path" (v1)
        let (base, file) = match controllers {
            "" => ("/sys/fs/cgroup", "memory.max"),
            c if c.split(',').any(|c| c == "memory") => ("/sys/fs/cgroup/memory", "memory.limit_in_bytes"),
            _ => return None,
        };
        let read = |dir: &std::path::Path| std::fs::read_to_string(format!("{base}{}/{file}", dir.display())).ok()?.trim().parse::<usize>().ok();
        std::path::Path::new(path).ancestors().filter_map(read).min()
    });
    limits.min()
}

/// The size of a page in bytes, which `/proc/self/statm` counts in: 4 KB, or 64 KB on some arm64 builds
/// (where a count of pages read as 4 KB pages was 16 times too little). Asked each time: glibc answers
/// from memory, and a static would be a node's state for nothing.
fn page_size() -> usize {
    #[cfg(unix)]
    {
        let bytes = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if bytes > 0 {
            return bytes as usize;
        }
    }
    4096
}

/// How this process's nodes reach the network (`net::Net`): each policy's client as `net::Clients` makes it, and the
/// lake's nodes' through the lake's TLS, with this process's token (`node_state::process_token`) and who calls, kept in
/// `dial` (made again when the token or the certificate shown changes). A node's own calls take its own token, its lake's key when the process has
/// none (`dial::http(node)`, `NodeState::token`).
#[derive(Default)]
pub struct Net {
    clients: crate::net::Clients,
    cluster: std::sync::Mutex<Option<(Option<String>, u64, reqwest::Client)>>,
}

impl crate::net::Net for Net {
    fn client(&self, policy: crate::net::Policy) -> reqwest::Client {
        match policy {
            crate::net::Policy::Cluster => crate::dial::held(&self.cluster, crate::node_state::process_token(), |t| crate::dial::for_nodes(self, t, crate::node_state::BUILD)),
            other => crate::net::Net::client(&self.clients, other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `resident` counts bytes: `/proc/self/statm` counts pages, and the page size is the OS's (64 KB on
    /// some arm64 builds), so it agrees with `VmRSS` in kilobytes. (On 4 KB pages the old constant passed
    /// too; it is the arm64 case this guards.)
    #[cfg(target_os = "linux")]
    #[test]
    fn resident_is_in_bytes_as_the_page_size_says() {
        let block = vec![1u8; 100 << 20]; // (written, so resident)
        std::hint::black_box(&block);
        let ours = Os::default().resident().expect("resident memory");
        let status = std::fs::read_to_string("/proc/self/status").expect("the process's status");
        let kb: usize = status.lines().find_map(|l| l.strip_prefix("VmRSS:")?.trim().strip_suffix("kB")?.trim().parse().ok()).expect("VmRSS");
        let theirs = kb << 10;
        assert!(ours.abs_diff(theirs) * 4 <= theirs, "resident {ours} bytes, VmRSS {theirs} bytes");
    }

    /// The machine reads its memory, its cores, how many files it may open and the free room of a folder's disk.
    #[cfg(unix)]
    #[test]
    fn this_machine_says_its_memory_its_cores_and_a_disks_room() {
        let os = Os::default();
        assert!(os.ram().is_some_and(|b| b > 0) && os.cores() >= 1 && os.files().is_some_and(|n| n > 0));
        let (free, total) = os.space(&std::env::temp_dir().join("not-made-yet")).expect("the temp folder's disk");
        assert!(total > 0 && free <= total, "free {free} of {total}");
    }

    /// Runs `check` in a child of this test binary (test `name`), with `env` set and the process's tokens unset otherwise:
    /// a node's token is the environment's.
    fn in_child(name: &str, env: &[(&str, &str)], check: impl FnOnce(String) -> futures::future::BoxFuture<'static, ()>) {
        const CHILD: &str = "PONDRA_TEST_TOKEN_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let mut child = std::process::Command::new(std::env::current_exe().unwrap());
            child.args(["--exact", name, "--test-threads=1"]).env(CHILD, "1");
            ["PONDRA_TOKEN", "PONDRA_ADMIN_TOKEN", "PONDRA_NODE_KEY"].iter().for_each(|t| _ = child.env_remove(t));
            env.iter().for_each(|(k, v)| _ = child.env(k, v));
            let out = child.output().unwrap();
            assert!(out.status.success() && String::from_utf8_lossy(&out.stdout).contains("1 passed"), "the child's own check: {}", String::from_utf8_lossy(&out.stdout));
            return;
        }
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let at = format!("http://{}", listener.local_addr().unwrap());
            // (each request answered with the Authorization it carried, or "none")
            tokio::spawn(async move {
                loop {
                    let Ok((mut s, _)) = listener.accept().await else { return };
                    let mut b = [0u8; 4096];
                    let n = s.read(&mut b).await.unwrap_or(0);
                    let asked = String::from_utf8_lossy(&b[..n]).to_string();
                    let auth = asked.lines().find_map(|l| l.split_once(':').filter(|(k, _)| k.eq_ignore_ascii_case("authorization")).map(|(_, v)| v.trim().to_string()));
                    let said = auth.unwrap_or_else(|| "none".into());
                    let _ = s.write_all(format!("HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{said}", said.len()).as_bytes()).await;
                }
            });
            check(at).await;
        });
    }

    /// The lake's nodes are called with the node's token, and nothing else this node calls out to is: not a service
    /// someone named, nor this machine's own child.
    #[test]
    fn only_the_nodes_are_sent_the_nodes_token() {
        in_child("os::tests::only_the_nodes_are_sent_the_nodes_token", &[("PONDRA_ADMIN_TOKEN", "the-nodes-token")], |at| {
            Box::pin(async move {
                use crate::net::Policy;
                let net = Net::default();
                for (policy, sent) in [(Policy::Cluster, "Bearer the-nodes-token"), (Policy::ENDPOINT, "none"), (Policy::Endpoint { origin_only: true }, "none"), (Policy::Local, "none")] {
                    let got = crate::net::Net::client(&net, policy).get(&at).send().await.unwrap().text().await.unwrap();
                    assert_eq!(got, sent, "{policy:?}");
                }
            })
        });
    }

    /// Two nodes in one process, of two lakes, each call their lake's nodes with their own lake's key when the process has no
    /// token of its own (`NodeState::token`): neither is sent the other's, and the process's own client carries neither.
    #[test]
    fn two_nodes_each_send_their_own_lakes_key() {
        in_child("os::tests::two_nodes_each_send_their_own_lakes_key", &[], |at| {
            Box::pin(async move {
                let (a, b) = (crate::node_state::NodeState::unhosted(), crate::node_state::NodeState::unhosted());
                crate::calls::set_node_key(&a, "lake-a-key".into());
                crate::calls::set_node_key(&b, "lake-b-key".into());
                for (node, sent) in [(&a, "Bearer lake-a-key"), (&b, "Bearer lake-b-key")] {
                    let reply = crate::calls::call(node, &at, crate::calls::Call::get("/cluster/visible")).await.unwrap();
                    assert_eq!(reply.text().await.unwrap(), sent);
                }
                let process = crate::net::Net::client(&Net::default(), crate::net::Policy::Cluster);
                assert_eq!(process.get(&at).send().await.unwrap().text().await.unwrap(), "none");
            })
        });
    }
}
