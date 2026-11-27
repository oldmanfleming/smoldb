use std::collections::VecDeque;
use std::net::{SocketAddr, TcpStream};
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Condvar, Mutex};

use crate::{net, ClientError};

use super::ClientResult;

/// Wrapper around the pooled TCP Stream connection.
/// Returns connection to the pool when dropped.
#[derive(Debug)]
pub struct Connection {
    stream: Option<TcpStream>, // Option to allow an owned value of TcpStream to be acquired during drop
    pool: Arc<Pool>,
    healthy: bool,
}

impl Connection {
    fn new(stream: TcpStream, pool: Arc<Pool>) -> Connection {
        Connection {
            stream: Some(stream),
            pool,
            // connection defensively begins as unhealthy to ensure callers clarify when a successful interaction has occurred.
            // the alternative would open the opportunity for incorrect error handling to introduce a bug.
            healthy: false,
        }
    }

    pub fn mark_healthy(&mut self) {
        self.healthy = true;
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Some(stream) = self.stream.take() {
            if self.healthy {
                self.pool.return_stream(stream);
            } else {
                self.pool.discard_stream(stream);
            }
        }
    }
}

impl Deref for Connection {
    type Target = TcpStream;

    fn deref(&self) -> &Self::Target {
        self.stream.as_ref().unwrap()
    }
}

impl DerefMut for Connection {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.stream.as_mut().unwrap()
    }
}

#[derive(Debug)]
pub struct Pool {
    addr: SocketAddr,
    state: Mutex<PoolState>,
    available: Condvar,
    max_size: usize,
}

impl Pool {
    /// Create a new Pool with the given address and max size.
    /// Connections are created lazily and thus calling new is not necessarily
    /// indicative of connections being created successfully or the current number of connections in the pool.
    pub fn new(addr: SocketAddr, max_size: usize) -> Arc<Self> {
        assert!(max_size > 0);

        let inner = PoolState {
            idle: VecDeque::with_capacity(max_size),
            total: 0,
        };
        Arc::new(Pool {
            addr,
            state: Mutex::new(inner),
            available: Condvar::new(),
            max_size,
        })
    }

    /// Get a connection from the pool.
    /// If the pool is full, this will block until a connection is available.
    /// If the pool is empty of availabile connections but not at max capacity, a new connection will be created.
    pub fn get(self: &Arc<Pool>) -> ClientResult<Connection> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());

        while state.total == self.max_size && state.idle.is_empty() {
            state = self
                .available
                .wait(state)
                .unwrap_or_else(|e| e.into_inner());
        }

        if let Some(stream) = state.idle.pop_front() {
            return Ok(Connection::new(stream, self.clone()));
        }

        state.total += 1;
        drop(state);

        match net::open_connection(self.addr) {
            Ok(stream) => Ok(Connection::new(stream, self.clone())),
            Err(e) => {
                let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
                state.total -= 1;
                self.available.notify_one();
                Err(ClientError::Net(e))
            }
        }
    }

    fn return_stream(&self, stream: TcpStream) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.idle.push_back(stream);
        drop(state);
        self.available.notify_one();
    }

    fn discard_stream(&self, stream: TcpStream) {
        drop(stream);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.total -= 1;
        drop(state);
        self.available.notify_one();
    }
}

#[derive(Debug)]
struct PoolState {
    idle: VecDeque<TcpStream>,
    total: usize,
}

#[cfg(test)]
mod tests {
    use std::{
        net::TcpListener,
        sync::atomic::{AtomicUsize, Ordering},
        thread::{self},
        time::{Duration, Instant},
    };

    use super::*;

    #[test]
    fn test_pool() {
        let (addr, accepted) = spawn_test_server();
        let max_size = 2;
        let pool = Pool::new(addr, max_size);

        let mut conn1 = pool.get().unwrap();
        let mut conn2 = pool.get().unwrap();
        conn1.mark_healthy();
        drop(conn1);
        let mut conn3 = pool.get().unwrap();

        conn2.mark_healthy();
        drop(conn2);
        conn3.mark_healthy();
        drop(conn3);

        assert_eq!(pool.state.lock().unwrap().idle.len(), 2);
        wait_for_accepts(&accepted, 2);

        let mut conn4 = pool.get().unwrap();
        let mut conn5 = pool.get().unwrap();

        assert_eq!(pool.state.lock().unwrap().idle.len(), 0);
        wait_for_accepts(&accepted, 2);

        conn4.mark_healthy();
        drop(conn4);
        conn5.mark_healthy();
        drop(conn5);

        assert_eq!(pool.state.lock().unwrap().idle.len(), 2);
        wait_for_accepts(&accepted, 2);
    }

    #[test]
    fn test_discard_frees_slot() {
        let (addr, accepted) = spawn_test_server();
        let max_size = 1;
        let pool = Pool::new(addr, max_size);

        let conn = pool.get().unwrap();
        drop(conn); // conn is not marked as healthy
        let s = pool.state.lock().unwrap();
        assert_eq!((s.idle.len(), s.total), (0, 0));
        wait_for_accepts(&accepted, 1);
        drop(s);

        let mut conn = pool.get().unwrap(); // we expect a fresh connection to be opened
        conn.mark_healthy();
        drop(conn);
        let s = pool.state.lock().unwrap();
        assert_eq!((s.idle.len(), s.total), (1, 1));
        drop(s);
        wait_for_accepts(&accepted, 2);
    }

    #[test]
    fn test_discard_wakes_waiter() {
        let (addr, accepted) = spawn_test_server();
        let pool = Pool::new(addr, 1);

        let conn1 = pool.get().unwrap();
        let waiter = thread::spawn({
            let p = pool.clone();
            move || p.get().unwrap() // should block until parent thread frees the single connection
        });
        thread::sleep(Duration::from_millis(50));
        drop(conn1); // conn is not marked as healthy
        let conn2 = waiter.join().unwrap();
        let s = pool.state.lock().unwrap();
        assert_eq!((s.idle.len(), s.total), (0, 1));
        wait_for_accepts(&accepted, 2);
        drop(s);
        drop(conn2);
    }

    #[test]
    fn test_return_wakes_waiter() {
        let (addr, accepted) = spawn_test_server();
        let pool = Pool::new(addr, 1);

        let mut conn1 = pool.get().unwrap();
        let waiter = thread::spawn({
            let p = pool.clone();
            move || p.get().unwrap() // should block until parent thread frees the single connection
        });
        thread::sleep(Duration::from_millis(50));
        conn1.mark_healthy();
        drop(conn1);
        let conn2 = waiter.join().unwrap();
        let s = pool.state.lock().unwrap();
        assert_eq!((s.idle.len(), s.total), (0, 1));
        wait_for_accepts(&accepted, 1);
        drop(s);
        drop(conn2);
    }

    #[test]
    fn test_pool_concurrent() {
        let (addr, accepted) = spawn_test_server();
        let max_size = 2;
        let pool = Pool::new(addr, max_size);

        assert_eq!(pool.state.lock().unwrap().idle.len(), 0);

        let f1 = thread::spawn({
            let p = pool.clone();
            move || p.get().unwrap()
        });
        let f2 = thread::spawn({
            let p = pool.clone();
            move || p.get().unwrap()
        });

        let mut conn1 = f1.join().unwrap();
        let mut conn2 = f2.join().unwrap();

        assert_eq!(pool.state.lock().unwrap().idle.len(), 0);
        wait_for_accepts(&accepted, 2);

        conn1.mark_healthy();
        drop(conn1);
        conn2.mark_healthy();
        drop(conn2);

        assert_eq!(pool.state.lock().unwrap().idle.len(), 2);
        wait_for_accepts(&accepted, 2);

        let f3 = thread::spawn({
            let p = pool.clone();
            move || p.get().unwrap()
        });
        let f4 = thread::spawn({
            let p = pool.clone();
            move || p.get().unwrap()
        });
        let mut conn3 = f3.join().unwrap();
        let mut conn4 = f4.join().unwrap();

        assert_eq!(pool.state.lock().unwrap().idle.len(), 0);
        wait_for_accepts(&accepted, 2);

        conn3.mark_healthy();
        drop(conn3);
        conn4.mark_healthy();
        drop(conn4);

        assert_eq!(pool.state.lock().unwrap().idle.len(), 2);
        wait_for_accepts(&accepted, 2);
    }

    #[test]
    fn test_pool_concurrent_gets() {
        let (addr, accepted) = spawn_test_server();
        let max_size = 2;
        let pool = Pool::new(addr, max_size);

        let handles = (0..100)
            .map(|_| {
                let pool = pool.clone();
                thread::spawn(move || {
                    let mut conn = pool.get().unwrap();
                    thread::sleep(Duration::from_millis(5));
                    conn.mark_healthy();
                    drop(conn);
                })
            })
            .collect::<Vec<_>>();

        for handle in handles {
            handle.join().unwrap();
        }
        wait_for_accepts(&accepted, 2);
    }

    // Spawn a listener and provide a counter for opened connections
    // that can be asserted on
    fn spawn_test_server() -> (SocketAddr, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let accepted = Arc::new(AtomicUsize::new(0));
        let counter = accepted.clone();
        thread::spawn(move || {
            while let Ok((socket, _)) = listener.accept() {
                counter.fetch_add(1, Ordering::SeqCst);
                let _ = socket;
            }
        });
        (addr, accepted)
    }

    // Returns from calling .get() on the pool does not necessarily mean that the listener
    // has had time to accept the connection and incremented the counter. This helper is
    // intended to wait for that to occur.
    fn wait_for_accepts(accepted: &AtomicUsize, expected: usize) {
        let deadline = Instant::now() + Duration::from_secs(1);
        while accepted.load(Ordering::SeqCst) < expected {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {expected} accepts"
            );
            thread::yield_now();
        }
        assert_eq!(accepted.load(Ordering::SeqCst), expected);
    }
}
