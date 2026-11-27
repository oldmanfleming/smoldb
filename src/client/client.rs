use crate::net::{
    GetResponse, ListResponse, NetError, NetRead, NetWrite, RemoveResponse, Request, SetResponse,
};
use serde::de::DeserializeOwned;
use std::{net::SocketAddr, sync::Arc};
use thiserror::Error;

use super::pool::Pool;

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
        match self.call(Request::Get { key })? {
            GetResponse::Ok(value) => Ok(value),
            GetResponse::Err(e) => Err(ClientError::Server(e)),
        }
    }

    /// Sets the value of a string key to a string.
    pub fn set(&self, key: String, value: String) -> ClientResult<()> {
        match self.call(Request::Set { key, value })? {
            SetResponse::Ok(()) => Ok(()),
            SetResponse::Err(e) => Err(ClientError::Server(e)),
        }
    }

    /// Remove a given key.
    pub fn remove(&self, key: String) -> ClientResult<()> {
        match self.call(Request::Remove { key })? {
            RemoveResponse::Ok(()) => Ok(()),
            RemoveResponse::Err(e) => Err(ClientError::Server(e)),
        }
    }

    /// List all keys.
    pub fn list(&self) -> ClientResult<Vec<String>> {
        match self.call(Request::List)? {
            ListResponse::Ok(keys) => Ok(keys),
            ListResponse::Err(e) => Err(ClientError::Server(e)),
        }
    }

    fn call<R: DeserializeOwned>(&self, request: Request) -> ClientResult<R> {
        let mut conn = self.pool.get()?;
        conn.write_msg(request)?;
        let response: R = conn.read_msg()?;
        conn.mark_healthy();
        Ok(response)
    }
}
