use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};

use byteorder::{BigEndian, ReadBytesExt};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Error, Debug)]
pub enum NetError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Serde error: {0}")]
    Serde(#[from] bincode::Error),

    #[error("Unexpected error: {0}")]
    Unexpected(String),
}

pub type NetResult<T> = std::result::Result<T, NetError>;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum Command {
    Get { key: String },
    Set { key: String, value: String },
    Remove { key: String },
    List,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum GetResult {
    Ok(Option<String>),
    Err(String),
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum SetResult {
    Ok(()),
    Err(String),
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum RemoveResult {
    Ok(()),
    Err(String),
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum ListResult {
    Ok(Vec<String>),
    Err(String),
}

pub fn open_connection(addr: SocketAddr) -> NetResult<TcpStream> {
    let conn = TcpStream::connect(addr)?;
    conn.set_nodelay(true)?;
    Ok(conn)
}

/// Helper trait for interacting with a tcp stream using the defined network protocol.
pub trait NetRead {
    fn read_data<E: DeserializeOwned>(&mut self) -> NetResult<E>;
}

/// Helper trait for interacting with a tcp stream using the defined network protocol.
pub trait NetWrite {
    fn write_data<E: Serialize>(&mut self, command: E) -> NetResult<()>;
}

impl<R: Read> NetRead for R {
    fn read_data<E: DeserializeOwned>(&mut self) -> NetResult<E> {
        let len = self.read_u32::<BigEndian>()?;
        let mut buffer = vec![0u8; len as usize];
        self.read_exact(&mut buffer)?;
        Ok(bincode::deserialize(&buffer)?)
    }
}

impl<W: Write> NetWrite for W {
    fn write_data<E: Serialize>(&mut self, msg: E) -> NetResult<()> {
        let ser = bincode::serialize(&msg)?;
        let len = u32::try_from(ser.len())
            .map_err(|_| NetError::Unexpected("message too large".into()))?;
        let mut buffer = Vec::with_capacity(4 + ser.len());
        buffer.extend_from_slice(&len.to_be_bytes());
        buffer.extend_from_slice(&ser);
        self.write_all(&buffer)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_round_trip() {
        let msg = Command::Set {
            key: "k".into(),
            value: "v".into(),
        };

        let mut buf = Vec::new();
        buf.write_data(&msg).unwrap();

        let mut reader = &buf[..];
        let decoded: Command = reader.read_data().unwrap();
        assert_eq!(decoded, msg);
        assert!(reader.is_empty(), "found extra bytes");
    }

    #[test]
    fn multiple_frames() {
        let mut buf = Vec::new();
        buf.write_data(Command::Get { key: "a".into() }).unwrap();
        buf.write_data(Command::List).unwrap();
        buf.write_data(Command::Remove { key: "b".into() }).unwrap();

        let mut r = &buf[..];
        assert_eq!(
            r.read_data::<Command>().unwrap(),
            Command::Get { key: "a".into() }
        );
        assert_eq!(r.read_data::<Command>().unwrap(), Command::List);
        assert_eq!(
            r.read_data::<Command>().unwrap(),
            Command::Remove { key: "b".into() }
        );
        assert!(r.is_empty());
    }

    #[test]
    fn wire_format_is_u32_be_length_prefix() {
        let mut buf = Vec::new();
        buf.write_data(Command::List).unwrap();

        let body = bincode::serialize(&Command::List).unwrap();
        assert_eq!(&buf[..4], &(body.len() as u32).to_be_bytes());
        assert_eq!(&buf[4..], &body[..]);
    }

    #[test]
    fn eof_and_truncation_are_errors() {
        let mut empty: &[u8] = &[];
        assert!(empty.read_data::<Command>().is_err());

        let mut buf = Vec::new();
        buf.write_data(Command::Get { key: "abc".into() }).unwrap();
        let mut truncated = &buf[..buf.len() - 1];
        assert!(truncated.read_data::<Command>().is_err());
    }
}
