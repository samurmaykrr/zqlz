//! Pub/Sub messages on a connection of their own.

use std::collections::VecDeque;

use zqlz_core::{ConnectionConfig, Result, ZqlzError};

use super::{dedicated::Dedicated, resp::Frame};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RedisSubscriptions {
    pub channels: Vec<String>,
    pub patterns: Vec<String>,
    /// `SSUBSCRIBE`, Redis 7 and later.
    pub shard_channels: Vec<String>,
}

impl RedisSubscriptions {
    pub fn is_empty(&self) -> bool {
        self.channels.is_empty() && self.patterns.is_empty() && self.shard_channels.is_empty()
    }

    fn commands(&self) -> impl Iterator<Item = (&'static str, &[String])> {
        [
            ("SUBSCRIBE", self.channels.as_slice()),
            ("PSUBSCRIBE", self.patterns.as_slice()),
            ("SSUBSCRIBE", self.shard_channels.as_slice()),
        ]
        .into_iter()
        .filter(|(_, names)| !names.is_empty())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisPubSubMessage {
    pub channel: String,
    /// The pattern that matched, for `PSUBSCRIBE`.
    pub pattern: Option<String>,
    pub sharded: bool,
    pub payload: Vec<u8>,
}

/// Closes its connection when dropped.
pub struct RedisSubscriber {
    connection: Dedicated,
    /// Arrived before the last subscription was confirmed.
    early: VecDeque<RedisPubSubMessage>,
}

impl RedisSubscriber {
    /// Subscribes to everything in `subscriptions`; fails when the server refuses any of it.
    /// Needs a Tokio runtime.
    pub async fn open(
        config: &ConnectionConfig,
        subscriptions: &RedisSubscriptions,
    ) -> Result<Self> {
        if subscriptions.is_empty() {
            return Err(ZqlzError::Driver("Nothing to subscribe to".to_string()));
        }
        let mut connection = Dedicated::open(config).await?;
        let mut unconfirmed = 0;
        for (command, names) in subscriptions.commands() {
            let mut command = redis::cmd(command);
            command.arg(names);
            connection.send(&command).await?;
            unconfirmed += names.len();
        }
        let mut early = VecDeque::new();
        while unconfirmed > 0 {
            match connection_frame(&mut connection).await? {
                Reply::Message(message) => early.push_back(message),
                Reply::Confirmed => unconfirmed -= 1,
                Reply::Other => {}
            }
        }
        Ok(Self { connection, early })
    }

    /// Waits for the next message.
    pub async fn next(&mut self) -> Result<RedisPubSubMessage> {
        if let Some(message) = self.early.pop_front() {
            return Ok(message);
        }
        loop {
            match connection_frame(&mut self.connection).await? {
                Reply::Message(message) => return Ok(message),
                Reply::Confirmed | Reply::Other => {}
            }
        }
    }
}

async fn connection_frame(connection: &mut Dedicated) -> Result<Reply> {
    match connection.read().await? {
        Frame::Error(error) => Err(ZqlzError::Driver(error)),
        frame => Ok(Reply::of(frame)),
    }
}

enum Reply {
    Message(RedisPubSubMessage),
    Confirmed,
    Other,
}

impl Reply {
    fn of(frame: Frame) -> Self {
        let Frame::Array(Some(items)) = frame else {
            return Self::Other;
        };
        let mut items = items.into_iter();
        let kind = items
            .next()
            .and_then(|kind| kind.text())
            .unwrap_or_default();
        let mut text = || items.next().and_then(|item| item.text());
        let message =
            |pattern: Option<String>, sharded: bool, channel, payload| match (channel, payload) {
                (Some(channel), Some(Frame::Bulk(Some(payload)))) => {
                    Self::Message(RedisPubSubMessage {
                        channel,
                        pattern,
                        sharded,
                        payload,
                    })
                }
                _ => Self::Other,
            };
        match kind.as_str() {
            "message" | "smessage" => {
                let channel = text();
                message(None, kind == "smessage", channel, items.next())
            }
            "pmessage" => {
                let pattern = text();
                let channel = text();
                message(pattern, false, channel, items.next())
            }
            "subscribe" | "psubscribe" | "ssubscribe" => Self::Confirmed,
            _ => Self::Other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(text: &str) -> Frame {
        Frame::Bulk(Some(text.as_bytes().to_vec()))
    }

    #[test]
    fn replies_tell_messages_from_confirmations() {
        let message = Reply::of(Frame::Array(Some(vec![
            bulk("pmessage"),
            bulk("news.*"),
            bulk("news.eu"),
            bulk("hi"),
        ])));
        let Reply::Message(message) = message else {
            panic!("a pmessage is a message");
        };
        assert_eq!(message.pattern.as_deref(), Some("news.*"));
        assert_eq!(message.channel, "news.eu");
        assert_eq!(message.payload, b"hi");

        let sharded = Reply::of(Frame::Array(Some(vec![
            bulk("smessage"),
            bulk("orders"),
            bulk("1"),
        ])));
        assert!(matches!(sharded, Reply::Message(message) if message.sharded));
        assert!(matches!(
            Reply::of(Frame::Array(Some(vec![
                bulk("ssubscribe"),
                bulk("orders"),
                Frame::Integer(1)
            ]))),
            Reply::Confirmed
        ));
        assert!(matches!(
            Reply::of(Frame::Simple("OK".into())),
            Reply::Other
        ));
    }
}
