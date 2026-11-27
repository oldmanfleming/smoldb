use std::{env::current_dir, io, net::SocketAddr};

use clap::{Parser, ValueEnum};
use smoldb::{Bitcask, Server, ServerError, Sled, StorageError};
use thiserror::Error;
use tracing::{info, Level};
use tracing_subscriber::FmtSubscriber;

const DEFAULT_ADDR: &str = "127.0.0.1:4001";

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Cli {
    #[arg(short, long)]
    storage: Option<CliStorageType>,

    #[arg(short, long, default_value = DEFAULT_ADDR)]
    addr: SocketAddr,
}

#[derive(Debug, Copy, Clone, PartialEq, ValueEnum)]
enum CliStorageType {
    Bitcask,
    Sled,
}

pub type CliResult<T> = std::result::Result<T, CliError>;

#[derive(Error, Debug)]
pub enum CliError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error("Storage error: {0}")]
    StorageError(#[from] StorageError),

    #[error("Server error: {0}")]
    ServerError(#[from] ServerError),

    #[error("Signal handler error: {0}")]
    SignalError(#[from] ctrlc::Error),
}

fn main() -> CliResult<()> {
    init_tracing();

    let cli = Cli::parse();
    let addr = cli.addr;
    let current_dir = current_dir()?;
    let storage = cli.storage;

    info!("smoldb {}", env!("CARGO_PKG_VERSION"));
    info!("storage engine: {:?}", storage);
    info!("working directory: {:?}", current_dir);
    info!("listening on {}", addr);

    let mut server = Server::bind(addr)?;
    let handle = server.shutdown_handle()?;

    ctrlc::set_handler(move || handle.shutdown())?;

    match storage.unwrap_or(CliStorageType::Bitcask) {
        CliStorageType::Bitcask => server.listen(Bitcask::open(&current_dir)?),
        CliStorageType::Sled => server.listen(Sled::open(&current_dir)?),
    }?;

    info!("server stopped");

    Ok(())
}

#[cfg(debug_assertions)]
fn init_tracing() {
    let subscriber = FmtSubscriber::builder()
        .with_writer(std::io::stderr)
        .with_max_level(Level::DEBUG)
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();
}

#[cfg(not(debug_assertions))]
fn init_tracing() {
    let subscriber = FmtSubscriber::builder()
        .with_writer(std::io::stderr)
        .with_max_level(Level::INFO)
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();
}
