//! Every command the server runs, from `MONITOR` on a connection of its own.

use zqlz_core::{ConnectionConfig, Result, ZqlzError};

use super::{dedicated::Dedicated, resp::Frame};

/// Closes its connection, which ends `MONITOR`, when dropped.
pub struct RedisMonitor {
    connection: Dedicated,
}

impl RedisMonitor {
    /// Needs a Tokio runtime.
    pub async fn open(config: &ConnectionConfig) -> Result<Self> {
        let mut connection = Dedicated::open(config).await?;
        connection.send(&redis::cmd("MONITOR")).await?;
        match connection.read().await? {
            Frame::Error(error) => Err(ZqlzError::Driver(error)),
            _ => Ok(Self { connection }),
        }
    }

    /// The next line as the server writes it, like
    /// `1700000000.123456 [0 127.0.0.1:52345] "SET" "key" "value"`.
    pub async fn next(&mut self) -> Result<String> {
        loop {
            match self.connection.read().await? {
                Frame::Error(error) => return Err(ZqlzError::Driver(error)),
                frame => {
                    if let Some(line) = frame.text() {
                        return Ok(line);
                    }
                }
            }
        }
    }
}
