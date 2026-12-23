//! Edits through the key-value store against a real server: `ZQLZ_IT_REDIS_URL=redis://host:port/db`.
//! Each test works under its own key prefix in database 14.

use std::sync::Arc;
use uuid::Uuid;
use zqlz_core::{
    Connection, ConnectionConfig, DatabaseDriver, KeyValueCellUpdateRequest, KeyValueKind,
    KeyValueSaveRequest, KeyValueStore, Value,
};
use zqlz_driver_redis::RedisDriver;

const DATABASE: &str = "14";

struct Session {
    url: String,
    connection: Arc<dyn Connection>,
    other_client: redis::aio::MultiplexedConnection,
    prefix: String,
}

impl Session {
    async fn start() -> Option<Self> {
        let url = url::Url::parse(&std::env::var("ZQLZ_IT_REDIS_URL").ok()?).ok()?;
        let host = url.host_str()?.to_string();
        let port = url.port().unwrap_or(6379);
        let config = ConnectionConfig::new("redis", "Redis edits")
            .with_param("host", host.clone())
            .with_param("port", port.to_string())
            .with_param("database", DATABASE.to_string());
        let connection = RedisDriver::new().connect(&config).await.expect("connect");
        let client =
            redis::Client::open(format!("redis://{host}:{port}/{DATABASE}")).expect("raw client");
        let other_client = client
            .get_multiplexed_async_connection()
            .await
            .expect("raw connection");
        Some(Self {
            url: format!("redis://{host}:{port}/{DATABASE}"),
            connection,
            other_client,
            prefix: format!("zqlz:edits:{}:", Uuid::new_v4()),
        })
    }

    fn key(&self, name: &str) -> String {
        format!("{}{name}", self.prefix)
    }

    fn store(&self) -> &dyn KeyValueStore {
        self.connection
            .as_key_value_store()
            .expect("key-value store")
    }

    async fn raw<T: redis::FromRedisValue>(&self, arguments: &[&[u8]]) -> T {
        let mut command = redis::cmd(std::str::from_utf8(arguments[0]).expect("command name"));
        for argument in &arguments[1..] {
            command.arg(*argument);
        }
        let mut client = self.other_client.clone();
        command.query_async(&mut client).await.expect("raw command")
    }

    async fn pttl(&self, key: &str) -> i64 {
        self.raw(&[b"PTTL", key.as_bytes()]).await
    }

    fn save(
        &self,
        original: &str,
        new: &str,
        kind: KeyValueKind,
        value: &str,
    ) -> KeyValueSaveRequest {
        KeyValueSaveRequest {
            original_key: original.to_string(),
            new_key: new.to_string(),
            kind,
            serialized_value: value.to_string(),
            ttl_seconds: None,
            temporary_key: format!("{}tmp:{}", self.prefix, Uuid::new_v4()),
            keep_ttl: false,
            expected_digest: None,
        }
    }

    async fn stream_info(&self, stream: &str) -> std::collections::HashMap<String, String> {
        let reply: redis::Value = self.raw(&[b"XINFO", b"STREAM", stream.as_bytes()]).await;
        let redis::Value::Array(items) = reply else {
            panic!("XINFO reply {reply:?}");
        };
        let text = |value: &redis::Value| match value {
            redis::Value::BulkString(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            redis::Value::SimpleString(text) => text.clone(),
            redis::Value::Int(number) => number.to_string(),
            other => format!("{other:?}"),
        };
        items
            .chunks(2)
            .map(|pair| (text(&pair[0]), text(&pair[1])))
            .collect()
    }

    fn cell(
        &self,
        key: &str,
        kind: KeyValueKind,
        column: &str,
        new_value: &str,
        row: &[&str],
    ) -> KeyValueCellUpdateRequest {
        KeyValueCellUpdateRequest {
            key: key.to_string(),
            kind,
            column_name: column.to_string(),
            new_value: Some(Value::String(new_value.to_string())),
            row_values: row
                .iter()
                .map(|text| Value::String(text.to_string()))
                .collect(),
        }
    }
}

macro_rules! session {
    () => {
        match Session::start().await {
            Some(session) => session,
            None => {
                eprintln!("skipping; set ZQLZ_IT_REDIS_URL");
                return;
            }
        }
    };
}

#[tokio::test]
async fn saving_keeps_the_expiry_to_the_millisecond() {
    let session = session!();
    let key = session.key("kept");
    let _: () = session
        .raw(&[b"SET", key.as_bytes(), b"old", b"PX", b"1500"])
        .await;
    let mut request = session.save(&key, &key, KeyValueKind::String, "new");
    request.keep_ttl = true;
    session.store().save_key(request).await.expect("save");

    let value: Vec<u8> = session.raw(&[b"GET", key.as_bytes()]).await;
    assert_eq!(value, b"new");
    let remaining = session.pttl(&key).await;
    assert!((1..=1500).contains(&remaining), "PTTL {remaining}");
}

#[tokio::test]
async fn a_renamed_key_keeps_its_expiry_too() {
    let session = session!();
    let (from, to) = (session.key("from"), session.key("to"));
    let _: () = session
        .raw(&[b"SET", from.as_bytes(), b"old", b"PX", b"90000"])
        .await;
    let mut request = session.save(&from, &to, KeyValueKind::String, "new");
    request.keep_ttl = true;
    session.store().save_key(request).await.expect("rename");

    let gone: i64 = session.raw(&[b"EXISTS", from.as_bytes()]).await;
    assert_eq!(gone, 0);
    let remaining = session.pttl(&to).await;
    assert!((80_000..=90_000).contains(&remaining), "PTTL {remaining}");
}

#[tokio::test]
async fn a_ttl_can_be_set_and_then_removed() {
    let session = session!();
    let key = session.key("ttl");
    let mut request = session.save("", &key, KeyValueKind::String, "v");
    request.ttl_seconds = Some(100);
    session
        .store()
        .save_key(request)
        .await
        .expect("create with ttl");
    let remaining = session.pttl(&key).await;
    assert!((99_000..=100_000).contains(&remaining), "PTTL {remaining}");

    session
        .store()
        .save_key(session.save(&key, &key, KeyValueKind::String, "v2"))
        .await
        .expect("save without ttl");
    assert_eq!(session.pttl(&key).await, -1);
}

#[tokio::test]
async fn saving_refuses_a_collection_another_client_changed() {
    let session = session!();
    let key = session.key("list");
    let _: i64 = session.raw(&[b"RPUSH", key.as_bytes(), b"a", b"b"]).await;
    let digest = session.store().key_digest(&key).await.expect("digest");
    assert!(digest.is_some());

    let _: i64 = session
        .raw(&[b"RPUSH", key.as_bytes(), b"from-someone-else"])
        .await;

    let mut request = session.save(&key, &key, KeyValueKind::List, r#"["a","b","mine"]"#);
    request.expected_digest = digest;
    let error = session
        .store()
        .save_key(request)
        .await
        .expect_err("conflict");
    assert!(error.to_string().contains("changed"), "{error}");

    let items: Vec<String> = session.raw(&[b"LRANGE", key.as_bytes(), b"0", b"-1"]).await;
    assert_eq!(items, ["a", "b", "from-someone-else"]);
    let leftovers: Vec<String> = session
        .raw(&[b"KEYS", format!("{}tmp:*", session.prefix).as_bytes()])
        .await;
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

#[tokio::test]
async fn saving_does_not_bring_back_a_key_that_expired_while_open() {
    let session = session!();
    let key = session.key("expiring");
    let _: i64 = session.raw(&[b"RPUSH", key.as_bytes(), b"a"]).await;
    let digest = session.store().key_digest(&key).await.expect("digest");
    let _: i64 = session.raw(&[b"DEL", key.as_bytes()]).await;

    let mut request = session.save(&key, &key, KeyValueKind::List, r#"["a","b"]"#);
    request.expected_digest = digest;
    session.store().save_key(request).await.expect_err("gone");
    let exists: i64 = session.raw(&[b"EXISTS", key.as_bytes()]).await;
    assert_eq!(exists, 0);
}

#[tokio::test]
async fn a_save_with_the_loaded_digest_goes_through_and_returns_the_next_one() {
    let session = session!();
    let key = session.key("fresh");
    let _: i64 = session.raw(&[b"SADD", key.as_bytes(), b"a"]).await;
    let digest = session.store().key_digest(&key).await.expect("digest");

    let mut request = session.save(&key, &key, KeyValueKind::Set, r#"["a","b"]"#);
    request.expected_digest = digest.clone();
    let outcome = session.store().save_key(request).await.expect("save");
    assert_ne!(outcome.digest, digest);
    assert_eq!(
        outcome.digest,
        session.store().key_digest(&key).await.expect("digest")
    );

    let mut again = session.save(&key, &key, KeyValueKind::Set, r#"["a","b","c"]"#);
    again.expected_digest = outcome.digest;
    session.store().save_key(again).await.expect("second save");
}

#[tokio::test]
async fn awkward_values_come_back_as_they_went_in() {
    let session = session!();
    let key = session.key("awkward");
    let items = [
        "",
        " ",
        "NULL",
        "(nil)",
        "007",
        "1e3",
        "12345678901234567890",
        "a\nb\r\nc",
        "with \"quotes\" and 'single'",
        "emoji 🦀 and nul \u{0}",
        r#"{"b":1,  "a":[1,2]}"#,
        "dup",
        "dup",
    ];
    let payload = serde_json::to_string(&items).expect("json");
    session
        .store()
        .save_key(session.save("", &key, KeyValueKind::List, &payload))
        .await
        .expect("save");
    let stored: Vec<Vec<u8>> = session.raw(&[b"LRANGE", key.as_bytes(), b"0", b"-1"]).await;
    let expected: Vec<Vec<u8>> = items.iter().map(|item| item.as_bytes().to_vec()).collect();
    assert_eq!(stored, expected);

    let string_key = session.key("awkward-string");
    session
        .store()
        .save_key(session.save("", &string_key, KeyValueKind::String, "\n  {\"a\":1}  \n"))
        .await
        .expect("save string");
    let stored: Vec<u8> = session.raw(&[b"GET", string_key.as_bytes()]).await;
    assert_eq!(stored, b"\n  {\"a\":1}  \n");
}

#[tokio::test]
async fn a_failed_save_leaves_the_key_and_no_temporary_behind() {
    let session = session!();
    let key = session.key("intact");
    let _: i64 = session.raw(&[b"RPUSH", key.as_bytes(), b"a", b"b"]).await;
    let error = session
        .store()
        .save_key(session.save(&key, &key, KeyValueKind::List, "[]"))
        .await
        .expect_err("empty list");
    assert!(error.to_string().contains("empty"), "{error}");
    let items: Vec<String> = session.raw(&[b"LRANGE", key.as_bytes(), b"0", b"-1"]).await;
    assert_eq!(items, ["a", "b"]);

    let error = session
        .store()
        .save_key(session.save(&key, &key, KeyValueKind::ZSet, r#"{"m":"not a number"}"#))
        .await
        .expect_err("bad score");
    assert!(!error.to_string().is_empty());
    let items: Vec<String> = session.raw(&[b"LRANGE", key.as_bytes(), b"0", b"-1"]).await;
    assert_eq!(items, ["a", "b"]);
}

#[tokio::test]
async fn editing_a_list_cell_refuses_when_another_client_shifted_the_index() {
    let session = session!();
    let key = session.key("shifted");
    let _: i64 = session
        .raw(&[b"RPUSH", key.as_bytes(), b"a", b"b", b"b", b"c"])
        .await;
    let _: i64 = session.raw(&[b"LPUSH", key.as_bytes(), b"pushed"]).await;

    let error = session
        .store()
        .update_key_cell(session.cell(&key, KeyValueKind::List, "value", "edited", &["1", "b"]))
        .await
        .expect_err("index 1 holds another element now");
    assert!(error.to_string().contains("changed"), "{error}");
    let items: Vec<String> = session.raw(&[b"LRANGE", key.as_bytes(), b"0", b"-1"]).await;
    assert_eq!(items, ["pushed", "a", "b", "b", "c"]);

    session
        .store()
        .update_key_cell(session.cell(&key, KeyValueKind::List, "value", "edited", &["3", "b"]))
        .await
        .expect("the right index");
    let items: Vec<String> = session.raw(&[b"LRANGE", key.as_bytes(), b"0", b"-1"]).await;
    assert_eq!(items, ["pushed", "a", "b", "edited", "c"]);
}

#[tokio::test]
async fn renaming_a_hash_field_moves_its_value_and_never_onto_another_field() {
    let session = session!();
    let key = session.key("hash");
    let _: i64 = session
        .raw(&[b"HSET", key.as_bytes(), b"one", b"1", b"two", b"2"])
        .await;

    let error = session
        .store()
        .update_key_cell(session.cell(&key, KeyValueKind::Hash, "field", "two", &["one", "1"]))
        .await
        .expect_err("two exists");
    assert!(error.to_string().contains("already exists"), "{error}");
    let fields: std::collections::BTreeMap<String, String> =
        session.raw(&[b"HGETALL", key.as_bytes()]).await;
    assert_eq!(fields.len(), 2);
    assert_eq!(fields["one"], "1");
    assert_eq!(fields["two"], "2");

    session
        .store()
        .update_key_cell(session.cell(&key, KeyValueKind::Hash, "field", "uno", &["one", "1"]))
        .await
        .expect("rename");
    let fields: std::collections::BTreeMap<String, String> =
        session.raw(&[b"HGETALL", key.as_bytes()]).await;
    assert_eq!(fields.len(), 2);
    assert_eq!(fields["uno"], "1");
    assert_eq!(fields["two"], "2");
}

#[tokio::test]
async fn a_hash_value_edit_refuses_when_another_client_changed_it() {
    let session = session!();
    let key = session.key("hash-value");
    let _: i64 = session
        .raw(&[b"HSET", key.as_bytes(), b"f", b"theirs"])
        .await;
    let error = session
        .store()
        .update_key_cell(session.cell(&key, KeyValueKind::Hash, "value", "mine", &["f", "ours"]))
        .await
        .expect_err("changed");
    assert!(error.to_string().contains("changed"), "{error}");
    let value: String = session.raw(&[b"HGET", key.as_bytes(), b"f"]).await;
    assert_eq!(value, "theirs");

    session
        .store()
        .update_key_cell(session.cell(&key, KeyValueKind::Hash, "value", "mine", &["f", "theirs"]))
        .await
        .expect("unchanged");
    let value: String = session.raw(&[b"HGET", key.as_bytes(), b"f"]).await;
    assert_eq!(value, "mine");
}

#[tokio::test]
async fn a_string_cell_edit_keeps_the_ttl_and_never_overwrites_another_type() {
    let session = session!();
    let key = session.key("cell-string");
    let _: () = session
        .raw(&[b"SET", key.as_bytes(), b"old", b"PX", b"1500"])
        .await;
    session
        .store()
        .update_key_cell(session.cell(&key, KeyValueKind::String, "value", "new", &["0", "old"]))
        .await
        .expect("edit");
    let remaining = session.pttl(&key).await;
    assert!((1..=1500).contains(&remaining), "PTTL {remaining}");

    let other = session.key("cell-turned-list");
    let _: i64 = session.raw(&[b"RPUSH", other.as_bytes(), b"a"]).await;
    let error = session
        .store()
        .update_key_cell(session.cell(&other, KeyValueKind::String, "value", "x", &["0", "a"]))
        .await
        .expect_err("not a string now");
    assert!(error.to_string().contains("changed"), "{error}");
    let kind: String = session.raw(&[b"TYPE", other.as_bytes()]).await;
    assert_eq!(kind, "list");
}

#[tokio::test]
async fn a_sorted_set_score_edit_takes_infinity_and_skips_removed_members() {
    let session = session!();
    let key = session.key("zset");
    let _: i64 = session.raw(&[b"ZADD", key.as_bytes(), b"1", b"m"]).await;
    session
        .store()
        .update_key_cell(session.cell(&key, KeyValueKind::ZSet, "score", "inf", &["m", "1"]))
        .await
        .expect("inf");
    let score: String = session.raw(&[b"ZSCORE", key.as_bytes(), b"m"]).await;
    assert_eq!(score, "inf");

    let _: i64 = session.raw(&[b"ZREM", key.as_bytes(), b"m"]).await;
    session
        .store()
        .update_key_cell(session.cell(&key, KeyValueKind::ZSet, "score", "2", &["m", "inf"]))
        .await
        .expect_err("member is gone");
    let exists: i64 = session.raw(&[b"EXISTS", key.as_bytes()]).await;
    assert_eq!(exists, 0);
}

#[tokio::test]
async fn a_sorted_set_saves_infinite_and_huge_scores_as_they_are() {
    let session = session!();
    let key = session.key("scores");
    session
        .store()
        .save_key(session.save(
            "",
            &key,
            KeyValueKind::ZSet,
            r#"{"up":"inf","down":"-inf","tenth":"0.1","big":"9007199254740993"}"#,
        ))
        .await
        .expect("save");
    let scores: Vec<String> = session
        .raw(&[b"ZRANGE", key.as_bytes(), b"0", b"-1", b"WITHSCORES"])
        .await;
    assert_eq!(
        scores,
        [
            "down",
            "-inf",
            "tenth",
            "0.1",
            "big",
            "9007199254740992",
            "up",
            "inf"
        ]
    );
}

#[tokio::test]
async fn a_new_key_never_replaces_an_existing_one() {
    let session = session!();
    let key = session.key("taken");
    let _: () = session.raw(&[b"SET", key.as_bytes(), b"precious"]).await;
    let error = session
        .store()
        .save_key(session.save("", &key, KeyValueKind::String, "intruder"))
        .await
        .expect_err("exists");
    assert!(error.to_string().contains("already exists"), "{error}");
    let value: String = session.raw(&[b"GET", key.as_bytes()]).await;
    assert_eq!(value, "precious");
}

#[tokio::test]
async fn a_binary_cell_edit_stores_the_bytes_not_their_hex_text() {
    let session = session!();
    let key = session.key("cell-bytes");
    let _: () = session.raw(&[b"SET", key.as_bytes(), b"old"]).await;
    let bytes = vec![0x00, 0xff, 0xfe, b'a'];
    session
        .store()
        .update_key_cell(KeyValueCellUpdateRequest {
            key: key.clone(),
            kind: KeyValueKind::String,
            column_name: "value".to_string(),
            new_value: Some(Value::Bytes(bytes.clone())),
            row_values: vec![Value::String("0".into()), Value::String("old".into())],
        })
        .await
        .expect("edit");
    let stored: Vec<u8> = session.raw(&[b"GET", key.as_bytes()]).await;
    assert_eq!(stored, bytes);
}

/// A write that lands after the rename's digest check must make the rename refuse or survive it;
/// the original's delete must never take the write along.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rename_never_deletes_a_write_that_lands_after_its_check() {
    use std::sync::atomic::{AtomicU64, Ordering};

    let session = session!();
    let original = session.key("race:original");
    let go = Arc::new(AtomicU64::new(0));
    let done = Arc::new(AtomicU64::new(0));
    let delay_nanos = Arc::new(AtomicU64::new(0));
    let writer = {
        let (go, done, delay_nanos) = (go.clone(), done.clone(), delay_nanos.clone());
        let (url, original) = (session.url.clone(), original.clone());
        std::thread::spawn(move || {
            let mut connection = redis::Client::open(url)
                .and_then(|client| client.get_connection())
                .expect("writer connection");
            let mut seen = 0;
            loop {
                let turn = go.load(Ordering::Acquire);
                if turn == u64::MAX {
                    return;
                }
                if turn == seen {
                    std::hint::spin_loop();
                    continue;
                }
                seen = turn;
                let started = std::time::Instant::now();
                let wait = std::time::Duration::from_nanos(delay_nanos.load(Ordering::Acquire));
                while started.elapsed() < wait {
                    std::hint::spin_loop();
                }
                redis::cmd("RPUSH")
                    .arg(&original)
                    .arg("w")
                    .query::<i64>(&mut connection)
                    .expect("writer push");
                done.store(seen, Ordering::Release);
            }
        })
    };

    let mut lost = Vec::new();
    for turn in 1..=600u64 {
        let renamed = session.key(&format!("race:renamed:{turn}"));
        let _: i64 = session.raw(&[b"DEL", original.as_bytes()]).await;
        let _: i64 = session.raw(&[b"RPUSH", original.as_bytes(), b"a"]).await;
        let digest = session
            .store()
            .key_digest(&original)
            .await
            .expect("digest")
            .expect("digest of an existing key");
        delay_nanos.store((turn % 40) * 10_000, Ordering::Release);
        go.store(turn, Ordering::Release);
        let mut request = session.save(&original, &renamed, KeyValueKind::List, r#"["mine"]"#);
        request.expected_digest = Some(digest);
        let saved = session.store().save_key(request).await;
        while done.load(Ordering::Acquire) != turn {
            tokio::task::yield_now().await;
        }
        let remaining: Vec<String> = session
            .raw(&[b"LRANGE", original.as_bytes(), b"0", b"-1"])
            .await;
        let expected: &[&str] = if saved.is_ok() { &["w"] } else { &["a", "w"] };
        if remaining != expected {
            lost.push(format!(
                "turn {turn}: save {:?}, original now {remaining:?}",
                saved.map(|_| ())
            ));
        }
        let _: i64 = session.raw(&[b"DEL", renamed.as_bytes()]).await;
    }
    go.store(u64::MAX, Ordering::Release);
    writer.join().expect("writer");
    let _: i64 = session.raw(&[b"DEL", original.as_bytes()]).await;
    assert!(lost.is_empty(), "{} writes lost: {:?}", lost.len(), &lost[..lost.len().min(3)]);
}

#[tokio::test]
async fn saving_a_stream_keeps_its_last_id_and_the_count_of_entries_ever_added() {
    let session = session!();
    let stream = session.key("stream");
    for id in ["1-1", "2-1", "3-1"] {
        let _: String = session
            .raw(&[b"XADD", stream.as_bytes(), id.as_bytes(), b"n", id.as_bytes()])
            .await;
    }
    let _: i64 = session.raw(&[b"XDEL", stream.as_bytes(), b"3-1"]).await;
    let before = session.stream_info(&stream).await;
    assert_eq!(before["last-generated-id"], "3-1");
    assert_eq!(before["entries-added"], "3");

    let value = r#"[{"id":"1-1","fields":{"n":"edited"}},{"id":"2-1","fields":{"n":"2-1"}}]"#;
    session
        .store()
        .save_key(session.save(&stream, &stream, KeyValueKind::Stream, value))
        .await
        .expect("save the stream");

    let after = session.stream_info(&stream).await;
    assert_eq!(after["length"], "2");
    assert_eq!(after["last-generated-id"], "3-1");
    assert_eq!(after["entries-added"], "3");
    assert_eq!(after["max-deleted-entry-id"], "3-1");
    let next: String = session
        .raw(&[b"XADD", stream.as_bytes(), b"*", b"n", b"after"])
        .await;
    assert_ne!(next, "3-1");
    assert!(
        next.split('-').next().and_then(|ms| ms.parse::<u64>().ok()) > Some(3),
        "{next}"
    );

    let value = r#"[{"id":"2-1","fields":{"n":"2-1"}},{"id":"9999999999999-0","fields":{"n":"new"}}]"#;
    session
        .store()
        .save_key(session.save(&stream, &stream, KeyValueKind::Stream, value))
        .await
        .expect("save a stream with a new entry and one entry removed");
    let after = session.stream_info(&stream).await;
    assert_eq!(after["last-generated-id"], "9999999999999-0");
    assert_eq!(
        after["entries-added"].parse::<u64>().expect("count"),
        5,
        "3 before, one added by XADD, one added by the save"
    );
    let _: i64 = session.raw(&[b"DEL", stream.as_bytes()]).await;
}
