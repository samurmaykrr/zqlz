//! Several console commands sent as one pipeline, optionally inside `MULTI`/`EXEC`. They change
//! the connection's state, so callers run them on a connection nobody else uses.

use zqlz_core::{Result, StatementResult, ZqlzError, split_redis_commands};

use super::connection::{RedisConnection, statement_result};

/// Commands that turn the connection into a listener, which a block never gets back from.
const LISTENING_COMMANDS: &[&str] = &["SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "MONITOR"];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RedisBlockMode {
    /// Wrapped in `MULTI`/`EXEC` unless the block has its own `MULTI`. Leading `WATCH`es stay
    /// in front of it.
    Transaction,
    Pipeline,
}

/// What one command of a block answered. Queued commands carry their `EXEC` reply.
#[derive(Debug)]
pub struct RedisBlockReply {
    pub command: String,
    pub result: StatementResult,
}

/// True when the block has a `MULTI` of its own.
pub fn block_opens_transaction(input: &str) -> bool {
    split_redis_commands(input)
        .is_ok_and(|commands| commands.iter().any(|tokens| is(tokens, "MULTI")))
}

/// Arguments the way the console reads them: split on whitespace and newlines, quotes keep spaces.
pub fn split_redis_arguments(input: &str) -> Result<Vec<String>> {
    Ok(split_redis_commands(input)?.into_iter().flatten().collect())
}

fn is(tokens: &[String], command: &str) -> bool {
    tokens
        .first()
        .is_some_and(|name| name.eq_ignore_ascii_case(command))
}

struct Planned {
    tokens: Vec<String>,
    /// False for the `MULTI` and `EXEC` the transaction mode adds.
    shown: bool,
}

fn plan(input: &str, mode: RedisBlockMode) -> Result<Vec<Planned>> {
    let commands = split_redis_commands(input)?;
    if commands.is_empty() {
        return Err(ZqlzError::Driver("Empty command".to_string()));
    }
    if let Some(tokens) = commands
        .iter()
        .find(|tokens| LISTENING_COMMANDS.iter().any(|command| is(tokens, command)))
    {
        return Err(ZqlzError::Driver(format!(
            "{} cannot run in a block",
            tokens[0].to_uppercase()
        )));
    }
    let explicit = commands.iter().any(|tokens| is(tokens, "MULTI"));
    let mut planned: Vec<Planned> = commands
        .into_iter()
        .map(|tokens| Planned {
            tokens,
            shown: true,
        })
        .collect();
    if mode == RedisBlockMode::Transaction && !explicit {
        let watches = planned
            .iter()
            .take_while(|planned| is(&planned.tokens, "WATCH") || is(&planned.tokens, "UNWATCH"))
            .count();
        let hidden = |command: &str| Planned {
            tokens: vec![command.to_string()],
            shown: false,
        };
        planned.insert(watches, hidden("MULTI"));
        planned.push(hidden("EXEC"));
    }
    Ok(planned)
}

/// The command as `redis-cli` would echo it, quoting arguments that need it.
fn display_command(tokens: &[String]) -> String {
    tokens
        .iter()
        .map(|token| {
            let plain = !token.is_empty()
                && !token
                    .chars()
                    .any(|character| character.is_whitespace() || matches!(character, '"' | '\''));
            if plain {
                token.clone()
            } else {
                format!("{token:?}")
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn failed(message: impl Into<String>) -> StatementResult {
    StatementResult {
        is_query: false,
        result: None,
        affected_rows: 0,
        error: Some(message.into()),
    }
}

fn reply_result(value: &redis::Value, tokens: &[String]) -> StatementResult {
    if let redis::Value::ServerError(error) = value {
        return failed(match error.details() {
            Some(detail) => format!("{} {detail}", error.code()),
            None => error.code().to_string(),
        });
    }
    let with_scores = tokens
        .iter()
        .any(|token| token.eq_ignore_ascii_case("WITHSCORES"));
    statement_result(value, with_scores, 0)
}

/// Pairs each shown command with its reply, and hands queued commands what `EXEC` answered
/// for them.
fn assemble(planned: &[Planned], values: &[redis::Value]) -> Vec<RedisBlockReply> {
    let mut replies: Vec<RedisBlockReply> = Vec::new();
    let mut queued: Vec<(usize, &[String])> = Vec::new();
    let mut in_transaction = false;
    for (planned, value) in planned.iter().zip(values) {
        let mut result = reply_result(value, &planned.tokens);
        let failed_now = result.error.is_some();
        if is(&planned.tokens, "EXEC") || is(&planned.tokens, "DISCARD") {
            let outcome: Option<String> = match value {
                redis::Value::Array(items) if is(&planned.tokens, "EXEC") => {
                    for ((index, tokens), item) in queued.iter().zip(items) {
                        if let Some(reply) = replies.get_mut(*index) {
                            reply.result = reply_result(item, tokens);
                        }
                    }
                    None
                }
                redis::Value::Nil => {
                    result = failed("Aborted: a watched key changed");
                    Some("Not run: a watched key changed".to_string())
                }
                redis::Value::ServerError(_) => result
                    .error
                    .clone()
                    .map(|error| format!("Not run: {error}")),
                _ => Some("Not run: the transaction was discarded".to_string()),
            };
            if let Some(outcome) = outcome {
                for (index, _) in &queued {
                    if let Some(reply) = replies.get_mut(*index)
                        && reply.result.error.is_none()
                    {
                        reply.result = failed(outcome.clone());
                    }
                }
            }
            in_transaction = false;
            queued.clear();
        } else if is(&planned.tokens, "MULTI") {
            if !failed_now {
                in_transaction = true;
                queued.clear();
            }
        } else if in_transaction && !failed_now {
            queued.push((replies.len(), &planned.tokens));
        }
        if planned.shown {
            replies.push(RedisBlockReply {
                command: display_command(&planned.tokens),
                result,
            });
        }
    }
    replies
}

impl RedisConnection {
    /// Sends every command of `input` in one round trip and answers one reply per command.
    pub async fn run_block(
        &self,
        input: &str,
        mode: RedisBlockMode,
    ) -> Result<Vec<RedisBlockReply>> {
        let planned = plan(input, mode)?;
        let mut pipeline = redis::pipe();
        for planned in &planned {
            if let Some((name, arguments)) = planned.tokens.split_first() {
                pipeline.cmd(name).arg(arguments);
            }
        }
        let values = self.send_pipeline(&pipeline, planned.len()).await?;
        Ok(assemble(&planned, &values))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(value: &str) -> redis::Value {
        redis::Value::SimpleString(value.to_string())
    }

    fn error(code: &str, detail: &str) -> redis::Value {
        redis::parse_redis_value(format!("-{code} {detail}\r\n").as_bytes()).unwrap()
    }

    fn commands(planned: &[Planned]) -> Vec<String> {
        planned
            .iter()
            .map(|planned| planned.tokens.join(" "))
            .collect()
    }

    #[test]
    fn transactions_wrap_after_leading_watches() {
        let planned = plan("WATCH a\nSET a 1\nINCR b", RedisBlockMode::Transaction).unwrap();
        assert_eq!(
            commands(&planned),
            vec!["WATCH a", "MULTI", "SET a 1", "INCR b", "EXEC"]
        );
        assert!(!planned[1].shown && !planned[4].shown);
    }

    #[test]
    fn an_explicit_multi_is_kept_as_written() {
        let planned = plan("MULTI\nSET a 1\nEXEC", RedisBlockMode::Transaction).unwrap();
        assert_eq!(commands(&planned), vec!["MULTI", "SET a 1", "EXEC"]);
        assert!(block_opens_transaction("multi\nset a 1\nexec"));
        assert!(!block_opens_transaction("SET a MULTI"));
    }

    #[test]
    fn listening_commands_are_refused() {
        let error = plan("SET a 1\nSUBSCRIBE news", RedisBlockMode::Pipeline)
            .err()
            .unwrap();
        assert!(error.to_string().contains("SUBSCRIBE cannot run"));
    }

    #[test]
    fn queued_commands_show_what_exec_answered() {
        let planned = plan("SET a 1\nINCR a", RedisBlockMode::Transaction).unwrap();
        let replies = assemble(
            &planned,
            &[
                redis::Value::Okay,
                text("QUEUED"),
                text("QUEUED"),
                redis::Value::Array(vec![redis::Value::Okay, redis::Value::Int(2)]),
            ],
        );
        assert_eq!(replies.len(), 2);
        assert_eq!(replies[1].command, "INCR a");
        assert_eq!(replies[1].result.affected_rows, 2);
        assert!(replies.iter().all(|reply| reply.result.error.is_none()));
    }

    #[test]
    fn a_changed_watched_key_marks_every_queued_command() {
        let planned = plan("WATCH a\nSET a 1", RedisBlockMode::Transaction).unwrap();
        let replies = assemble(
            &planned,
            &[
                redis::Value::Okay,
                redis::Value::Okay,
                text("QUEUED"),
                redis::Value::Nil,
            ],
        );
        assert_eq!(
            replies[1].result.error.as_deref(),
            Some("Not run: a watched key changed")
        );
    }

    #[test]
    fn a_queueing_error_keeps_its_own_message() {
        let planned = plan("MULTI\nSET a\nINCR b\nEXEC", RedisBlockMode::Pipeline).unwrap();
        let replies = assemble(
            &planned,
            &[
                redis::Value::Okay,
                error("ERR", "wrong number of arguments for 'set' command"),
                text("QUEUED"),
                error(
                    "EXECABORT",
                    "Transaction discarded because of previous errors.",
                ),
            ],
        );
        assert_eq!(
            replies[1].result.error.as_deref(),
            Some("ERR wrong number of arguments for 'set' command")
        );
        assert!(
            replies[2]
                .result
                .error
                .as_deref()
                .is_some_and(|error| error.starts_with("Not run: EXECABORT"))
        );
        assert!(replies[3].result.error.is_some());
    }

    #[test]
    fn arguments_split_like_the_console() {
        assert_eq!(
            split_redis_arguments("user:1 \"two words\"\nthree").unwrap(),
            vec!["user:1", "two words", "three"]
        );
    }

    #[test]
    fn arguments_with_spaces_are_quoted_when_echoed() {
        assert_eq!(
            display_command(&["SET".into(), "my key".into(), "".into()]),
            r#"SET "my key" """#
        );
    }

    /// Needs `ZQLZ_IT_REDIS_URL`, like the Pro report tests.
    #[tokio::test]
    async fn blocks_run_against_a_real_server() {
        let Some(url) = zqlz_live_tests::variable("redis", "ZQLZ_IT_REDIS_URL") else {
            return;
        };
        let client = redis::Client::open(url.as_str()).unwrap();
        let connection = client.get_multiplexed_async_connection().await.unwrap();
        let connection = RedisConnection::new(
            super::super::connection::Link::Node(super::super::node::NodeConnection {
                connection,
                _ssh_tunnel: None,
            }),
            super::super::topology::Topology::Standalone,
            zqlz_core::ConnectionConfig::new("redis", "test"),
            None,
        );
        let replies = connection
            .run_block(
                "DEL it:block\nWATCH it:block\nSET it:block 1\nINCR it:block\nGET it:block",
                RedisBlockMode::Transaction,
            )
            .await
            .unwrap();
        assert_eq!(replies.len(), 5);
        assert_eq!(replies[3].result.affected_rows, 2);
        let pipelined = connection
            .run_block(
                "INCR it:block\nHGET it:block field",
                RedisBlockMode::Pipeline,
            )
            .await
            .unwrap();
        assert_eq!(pipelined[0].result.affected_rows, 3);
        assert!(
            pipelined[1]
                .result
                .error
                .as_deref()
                .is_some_and(|error| error.starts_with("WRONGTYPE"))
        );
    }
}
