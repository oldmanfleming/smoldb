use assert_cmd::prelude::*;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use smoldb::Client;
use std::net::{SocketAddr, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const ADDR: &str = "127.0.0.1:4011";
const NUM_OPS: u64 = 1000;
const POOL_SIZE: usize = 10;
const STORAGE_TYPES: &[&str] = &["bitcask", "sled"];

fn get_bench(c: &mut Criterion) {
    bench_op(c, "get_bench", true, get_key);
}

fn set_bench(c: &mut Criterion) {
    bench_op(c, "set_bench", false, set_key);
}

fn get_and_set_bench(c: &mut Criterion) {
    bench_op(c, "get_and_set_bench", false, |client, i| {
        set_key(client, i);
        get_key(client, i);
    });
}

/// Benchmarks an operation applied to NUM_OPS keys, spread across POOL_SIZE threads, for each storage engine.
/// If preload is set, every key is written once before measuring.
fn bench_op(c: &mut Criterion, group_name: &str, preload: bool, op: fn(&Client, u64)) {
    let mut group = c.benchmark_group(group_name);
    let addr: SocketAddr = ADDR.parse().unwrap();
    let keys: Vec<u64> = (0..NUM_OPS).collect();

    for &storage in STORAGE_TYPES {
        let server = ServerProcess::start(storage, addr);
        let client = Client::connect(addr, POOL_SIZE);
        if preload {
            run_dynamic(&client, &keys, set_key);
        }

        group.bench_with_input(
            BenchmarkId::new(group_name, format!("{:?}", storage)),
            &storage,
            |b, _| b.iter(|| run_dynamic(&client, &keys, op)),
        );
        // server is dropped here, stopping the server before the next engine starts on the same port.
        drop(server);
    }
    group.finish();
}

/// Spawns threads that each work on ops until size of keys has been achieved.
fn run_dynamic(client: &Client, keys: &[u64], op: fn(&Client, u64)) {
    let next = AtomicUsize::new(0);
    thread::scope(|s| {
        for _ in 0..POOL_SIZE {
            s.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= keys.len() {
                    break;
                }
                op(client, keys[i]);
            });
        }
    });
}

fn set_key(client: &Client, i: u64) {
    client
        .set(format!("key{}", i), "value".to_string())
        .unwrap();
}

fn get_key(client: &Client, i: u64) {
    let val = client.get(format!("key{}", i)).unwrap();
    assert_eq!(val, Some("value".to_string()));
}

/// A running smoldb server process. The server is killed and reaped on drop.
struct ServerProcess {
    child: Child,
    _dir: TempDir, // keeps the data directory alive for as long as the server runs
}

impl ServerProcess {
    fn start(storage_type: &str, addr: SocketAddr) -> Self {
        let dir = TempDir::new().unwrap();
        let child = Command::cargo_bin("smoldb")
            .unwrap()
            .args(["--storage", storage_type, "--addr", &addr.to_string()])
            .current_dir(dir.path())
            // keep server logs out of criterion's output (remove these to debug a failing server)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        wait_until_listening(addr);
        ServerProcess { child, _dir: dir }
    }
}

impl Drop for ServerProcess {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Polls until the server accepts connections, so the bench doesn't rely on a fixed startup sleep.
fn wait_until_listening(addr: SocketAddr) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while TcpStream::connect(addr).is_err() {
        assert!(
            Instant::now() < deadline,
            "server did not start listening on {addr}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

criterion_group!(benches, get_bench, set_bench, get_and_set_bench);
criterion_main!(benches);
