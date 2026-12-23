//! RESP2 replies read straight off a dedicated connection, which keeps pushing them after a
//! `SUBSCRIBE` or `MONITOR` instead of answering one command at a time.

use std::{future::Future, pin::Pin};

use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};
use zqlz_core::{Result, ZqlzError};

#[derive(Debug, Clone, PartialEq)]
pub(super) enum Frame {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Frame>>),
}

impl Frame {
    pub(super) fn text(&self) -> Option<String> {
        match self {
            Frame::Simple(text) => Some(text.clone()),
            Frame::Bulk(Some(bytes)) => Some(String::from_utf8_lossy(bytes).into_owned()),
            Frame::Integer(number) => Some(number.to_string()),
            _ => None,
        }
    }
}

type FrameFuture<'a> = Pin<Box<dyn Future<Output = Result<Frame>> + Send + 'a>>;

pub(super) fn read_frame<R: AsyncBufRead + Unpin + Send>(reader: &mut R) -> FrameFuture<'_> {
    Box::pin(async move {
        let line = read_line(reader).await?;
        let (kind, rest) = line
            .split_first()
            .ok_or_else(|| protocol_error("an empty line"))?;
        let rest = String::from_utf8_lossy(rest).into_owned();
        match kind {
            b'+' => Ok(Frame::Simple(rest)),
            b'-' => Ok(Frame::Error(rest)),
            b':' => Ok(Frame::Integer(parse_length(&rest)?)),
            b'$' => {
                let Ok(length) = usize::try_from(parse_length(&rest)?) else {
                    return Ok(Frame::Bulk(None));
                };
                let mut bytes = vec![0; length + 2];
                reader.read_exact(&mut bytes).await.map_err(closed)?;
                bytes.truncate(length);
                Ok(Frame::Bulk(Some(bytes)))
            }
            b'*' => {
                let Ok(count) = usize::try_from(parse_length(&rest)?) else {
                    return Ok(Frame::Array(None));
                };
                let mut items = Vec::with_capacity(count.min(1024));
                for _ in 0..count {
                    items.push(read_frame(reader).await?);
                }
                Ok(Frame::Array(Some(items)))
            }
            other => Err(protocol_error(&format!("type byte {:?}", *other as char))),
        }
    })
}

async fn read_line<R: AsyncBufRead + Unpin>(reader: &mut R) -> Result<Vec<u8>> {
    let mut line = Vec::new();
    let read = reader.read_until(b'\n', &mut line).await.map_err(closed)?;
    if read == 0 {
        return Err(ZqlzError::Connection(
            "Redis closed the connection".to_string(),
        ));
    }
    while matches!(line.last(), Some(b'\n' | b'\r')) {
        line.pop();
    }
    Ok(line)
}

fn parse_length(text: &str) -> Result<i64> {
    text.parse()
        .map_err(|_| protocol_error(&format!("number {text:?}")))
}

fn closed(error: std::io::Error) -> ZqlzError {
    ZqlzError::Connection(format!("Lost the Redis connection: {error}"))
}

fn protocol_error(what: &str) -> ZqlzError {
    ZqlzError::Driver(format!("Redis sent {what}, which is not RESP2"))
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn frames(bytes: &[u8]) -> Vec<Result<Frame>> {
        let mut reader = bytes;
        let mut frames = Vec::new();
        loop {
            let frame = read_frame(&mut reader).await;
            let end = frame.is_err();
            frames.push(frame);
            if end {
                return frames;
            }
        }
    }

    #[tokio::test]
    async fn reads_pushed_messages_back_to_back() {
        let frames = frames(
            b"*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$5\r\na\r\nb!\r\n\
              +1700000000.1 [0 127.0.0.1:1] \"GET\" \"k\"\r\n\
              -ERR unknown command\r\n:42\r\n$-1\r\n*-1\r\n",
        )
        .await;
        let bulk = |text: &str| Frame::Bulk(Some(text.as_bytes().to_vec()));
        assert_eq!(
            frames[0].as_ref().ok(),
            Some(&Frame::Array(Some(vec![
                bulk("message"),
                bulk("news"),
                bulk("a\r\nb!")
            ])))
        );
        assert_eq!(
            frames[1].as_ref().ok().and_then(Frame::text).as_deref(),
            Some("1700000000.1 [0 127.0.0.1:1] \"GET\" \"k\"")
        );
        assert_eq!(
            frames[2].as_ref().ok(),
            Some(&Frame::Error("ERR unknown command".to_string()))
        );
        assert_eq!(frames[3].as_ref().ok(), Some(&Frame::Integer(42)));
        assert_eq!(frames[4].as_ref().ok(), Some(&Frame::Bulk(None)));
        assert_eq!(frames[5].as_ref().ok(), Some(&Frame::Array(None)));
        assert!(
            frames[6]
                .as_ref()
                .is_err_and(|error| error.to_string().contains("closed"))
        );
    }

    #[tokio::test]
    async fn a_cut_off_reply_is_a_lost_connection() {
        let frames = frames(b"$10\r\nabc").await;
        assert!(frames[0].is_err());
    }
}
