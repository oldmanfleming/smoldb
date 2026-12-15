mod pool;

use crate::{
    client::pool::Pool,
    net::{Command, GetResult, ListResult, NetError, NetRead, NetWrite, RemoveResult, SetResult},
};
use serde::de::DeserializeOwned;
use std::{net::SocketAddr, sync::Arc};
use thiserror::Error;

#[derive(Error, Debug)]
pub enum ClientError {
    #[error("Networking error: {0}")]
    Net(#[from] NetError),

    #[error("Server error: {0}")]
    Server(String),
}

pub type ClientResult<T> = std::result::Result<T, ClientError>;

#[derive(Clone)]
pub struct Client {
    pool: Arc<Pool>,
}

impl Client {
    /// Connects to the smoldb server at the given address.
    pub fn connect(addr: SocketAddr, pool_size: usize) -> Self {
        let pool = Pool::new(addr, pool_size);
        Self { pool }
    }

    /// Gets the string value of a given string key.
    pub fn get(&self, key: String) -> ClientResult<Option<String>> {
        match self.call(Command::Get { key })? {
            GetResult::Ok(value) => Ok(value),
            GetResult::Err(e) => Err(ClientError::Server(e)),
        }
    }

    /// Sets the value of a string key to a string.
    pub fn set(&self, key: String, value: String) -> ClientResult<()> {
        match self.call(Command::Set { key, value })? {
            SetResult::Ok(()) => Ok(()),
            SetResult::Err(e) => Err(ClientError::Server(e)),
        }
    }

    /// Remove a given key.
    pub fn remove(&self, key: String) -> ClientResult<()> {
        match self.call(Command::Remove { key })? {
            RemoveResult::Ok(()) => Ok(()),
            RemoveResult::Err(e) => Err(ClientError::Server(e)),
        }
    }

    /// List all keys.
    pub fn list(&self) -> ClientResult<Vec<String>> {
        match self.call(Command::List)? {
            ListResult::Ok(keys) => Ok(keys),
            ListResult::Err(e) => Err(ClientError::Server(e)),
        }
    }

    fn call<R: DeserializeOwned>(&self, command: Command) -> ClientResult<R> {
        let mut conn = self.pool.get()?;
        conn.write_data(command)?;
        let result: R = conn.read_data()?;
        conn.mark_healthy();
        Ok(result)
    }
}
