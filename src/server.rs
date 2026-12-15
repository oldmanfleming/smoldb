mod raft;
mod storage;

pub use storage::{Bitcask, Sled, Storage, StorageError};

use std::collections::HashMap;
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::{io, sync::atomic::AtomicBool};

use thiserror::Error;
use tracing::{debug, error, info, info_span};

use crate::net::{
    Command, GetResult, ListResult, NetError, NetRead, NetWrite, RemoveResult, SetResult,
};

#[derive(Error, Debug)]
pub enum ServerError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error("Storage error: {0}")]
    StorageError(#[from] StorageError),

    #[error("Networking error: {0}")]
    Net(#[from] NetError),
}

pub type ServerResult<T> = std::result::Result<T, ServerError>;

pub struct Server {
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    connections: Arc<Mutex<HashMap<u64, TcpStream>>>,
    handles: Vec<JoinHandle<()>>,
    next_id: u64,
}

pub struct ShutdownHandle {
    addr: SocketAddr,
    shutdown: Arc<AtomicBool>,
}

impl ShutdownHandle {
    pub fn shutdown(&self) {
        if self.shutdown.swap(true, Ordering::AcqRel) {
            // We are already shutting down. Just return.
            return;
        }
        // We connect to our own server from the background thread to wake the server
        // from any blocking accept() call and force it to check the shutdown flag
        let _ = TcpStream::connect(self.addr);
    }
}

impl Server {
    pub fn bind(addr: SocketAddr) -> ServerResult<Self> {
        let listener = TcpListener::bind(addr)?;
        let shutdown = Arc::new(AtomicBool::new(false));
        let connections = Arc::default();
        let handles = Vec::new();
        let counter = 0;
        Ok(Server {
            listener,
            shutdown,
            connections,
            handles,
            next_id: counter,
        })
    }

    pub fn shutdown_handle(&self) -> ServerResult<ShutdownHandle> {
        let addr = self.listener.local_addr()?;
        Ok(ShutdownHandle {
            addr,
            shutdown: self.shutdown.clone(),
        })
    }

    pub fn local_addr(&self) -> ServerResult<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    /// Instruct the Server to begin accepting connections and server requests
    /// using the provided Storage engine. This is a blocking call.
    pub fn listen<S: Storage>(&mut self, storage: S) -> ServerResult<()> {
        // keep track of conns and thread handles to attempt gracefull shutdown
        for stream in self.listener.incoming() {
            if self.shutdown.load(Ordering::Acquire) {
                info!("initiating server shutdown");
                break;
            }

            // accepting, modifying and cloning the stream should not cause the server to exit
            let stream = match stream {
                Ok(s) => s,
                Err(e) => {
                    error!("accept failed: {e}");
                    continue;
                }
            };
            if let Err(e) = stream.set_nodelay(true) {
                error!("setting nodelay failed on stream: {e}");
                continue;
            }
            let peer_addr = match stream.peer_addr() {
                Ok(a) => a,
                Err(e) => {
                    error!("peer_addr failed: {e}");
                    continue;
                }
            };
            let clone = match stream.try_clone() {
                Ok(c) => c,
                Err(e) => {
                    error!("stream clone failed: {e}");
                    continue;
                }
            };

            let id = self.next_id;
            self.next_id += 1;
            self.connections.lock().unwrap().insert(id, clone);

            let span = info_span!("conn", id, peer = %peer_addr);

            let handle = thread::spawn({
                let conns = self.connections.clone();
                let storage = storage.clone();
                move || {
                    let _guard = span.enter();
                    debug!("connection established");
                    match Self::serve(stream, storage) {
                        Ok(()) => debug!("connection closed"),
                        Err(e) => error!("connection unexpectedly closed: {e}"),
                    };
                    conns.lock().unwrap().remove(&id);
                }
            });
            self.handles.retain(|h: &JoinHandle<()>| !h.is_finished()); // clean any finished handles so the vec doesn't grow indefinitely
            self.handles.push(handle);
        }

        // inflight connections need to be closed
        for conn in self.connections.lock().unwrap().values() {
            let _ = conn.shutdown(Shutdown::Both); // ignore results as this is best-effort
        }
        for handle in self.handles.drain(..) {
            let _ = handle.join(); // ignore results as this is best-effort
        }
        Ok(())
    }

    fn serve<S: Storage>(mut stream: TcpStream, storage: S) -> ServerResult<()> {
        loop {
            let result = stream.read_data::<Command>();
            let command = match result {
                Ok(r) => r,
                // if the connection was closed, we should not consider this an error.
                Err(NetError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),

                Err(e) => return Err(e.into()),
            };
            match command {
                Command::Get { key } => {
                    debug!("get {}", &key);
                    let response = match storage.get(key) {
                        Ok(value) => GetResult::Ok(value),
                        Err(e) => GetResult::Err(e.to_string()),
                    };
                    stream.write_data(response)?;
                }
                Command::Set { key, value } => {
                    debug!("set {} {}", &key, &value);
                    let response = match storage.set(key, value) {
                        Ok(()) => SetResult::Ok(()),
                        Err(e) => SetResult::Err(e.to_string()),
                    };
                    stream.write_data(response)?;
                }
                Command::Remove { key } => {
                    debug!("remove {}", &key);
                    let response = match storage.remove(key) {
                        Ok(()) => RemoveResult::Ok(()),
                        Err(e) => RemoveResult::Err(e.to_string()),
                    };
                    stream.write_data(response)?;
                }
                Command::List => {
                    debug!("list");
                    let keys = storage.list_keys();
                    let response = ListResult::Ok(keys);
                    stream.write_data(response)?;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tempfile::TempDir;

    use crate::{Bitcask, Client};

    use super::*;

    #[test]
    fn serves_and_shuts_down() {
        let dir = TempDir::new().unwrap();
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = server.local_addr().unwrap();
        let handle = server.shutdown_handle().unwrap();
        let storage = Bitcask::open(dir.path()).unwrap();
        let t = thread::spawn(move || server.listen(storage));

        let client = Client::connect(addr, 2);
        client.set("k".into(), "v".into()).unwrap();
        assert_eq!(client.get("k".into()).unwrap(), Some("v".into()));

        handle.shutdown();
        t.join().unwrap().unwrap(); // returns only once every connection thread has exited
    }

    #[test]
    fn no_leaked_connections() {
        let dir = TempDir::new().unwrap();
        let mut server = Server::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = server.local_addr().unwrap();
        let handle = server.shutdown_handle().unwrap();
        let conns = server.connections.clone(); // keep an external reference to the internal count for assertions.
        let storage = Bitcask::open(dir.path()).unwrap();
        let t = thread::spawn(move || server.listen(storage).unwrap());

        // The pool connects lazily, so make requests to actually open connections.
        for i in 0..5 {
            let client = Client::connect(addr, 2);
            client.set(format!("k{i}"), "v".into()).unwrap();
            wait_until(|| !conns.lock().unwrap().is_empty());
            drop(client); // closes its pooled connection(s)
        }

        // Assert before shutdown force-closes and joins everything,
        // which would hide a connection that's never cleaned up on its own.
        wait_until(|| conns.lock().unwrap().is_empty());

        handle.shutdown();
        t.join().unwrap();
    }

    fn wait_until(cond: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while !cond() {
            assert!(
                std::time::Instant::now() < deadline,
                "condition not met within 2s"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }
}
