//! `zqlz mcp` answers over stdio and exits when the client closes stdin.
// Blocking on the CLI binary is the point of this test; no UI thread to stall.
#![allow(clippy::disallowed_methods)]

use std::io::{BufRead as _, BufReader, Write as _};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[test]
fn answers_initialize_and_exits_on_stdin_eof() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_zqlz"))
        .args(["mcp"])
        .env(
            "ZQLZ_IPC_SOCKET",
            std::env::temp_dir().join("zqlz-mcp-test-none.sock"),
        )
        .env("ZQLZ_MCP_NO_LAUNCH", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn zqlz mcp");
    let mut stdin = child.stdin.take().expect("stdin");
    writeln!(
        stdin,
        r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":"2025-06-18","capabilities":{{}},"clientInfo":{{"name":"t","version":"1"}}}}}}"#
    )
    .expect("write initialize");
    let mut stdout = BufReader::new(child.stdout.take().expect("stdout"));
    let mut response = String::new();
    stdout.read_line(&mut response).expect("read response");
    assert!(
        response.contains(r#""protocolVersion":"2025-06-18""#),
        "{response}"
    );
    drop(stdin);

    let deadline = Instant::now() + Duration::from_secs(20);
    while child.try_wait().expect("poll zqlz mcp").is_none() {
        if Instant::now() > deadline {
            child.kill().ok();
            panic!("zqlz mcp did not exit after stdin closed");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[cfg(unix)]
mod fake_app {
    use super::*;
    use serde_json::{Value, json};
    use std::io::Read as _;
    use std::os::unix::net::UnixListener;
    use std::process::{Child, ChildStdin, ChildStdout};
    use std::sync::{Arc, Mutex};

    /// Answers `AgentTools` with each entry of `agent_tools` in turn (the last
    /// repeats; `None` closes the socket like an app that does not know the
    /// request) and every other request with `"done"`.
    fn start_fake_app(agent_tools: Vec<Option<Value>>) -> std::path::PathBuf {
        let dir = std::path::PathBuf::from("/tmp").join(format!(
            "zqlz-mcp-{}",
            &uuid::Uuid::new_v4().to_string()[..8]
        ));
        std::fs::create_dir_all(&dir).expect("create socket dir");
        let socket = dir.join("ipc.sock");
        let listener = UnixListener::bind(&socket).expect("bind fake app");
        let queue = Arc::new(Mutex::new((agent_tools, 0usize)));
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let queue = queue.clone();
                std::thread::spawn(move || {
                    let mut len = [0u8; 4];
                    if stream.read_exact(&mut len).is_err() {
                        return;
                    }
                    let mut body = vec![0u8; u32::from_be_bytes(len) as usize];
                    if stream.read_exact(&mut body).is_err() {
                        return;
                    }
                    let Ok(request) = serde_json::from_slice::<Value>(&body) else {
                        return;
                    };
                    let payload = if request["type"] == "AgentTools" {
                        let mut queue = queue.lock().expect("queue lock");
                        let index = queue.1.min(queue.0.len() - 1);
                        queue.1 += 1;
                        match queue.0[index].clone() {
                            Some(definitions) => json!({"type": "Json", "payload": definitions}),
                            None => return,
                        }
                    } else {
                        json!({"type": "Json", "payload": "done"})
                    };
                    let bytes = serde_json::to_vec(&payload).expect("encode response");
                    stream
                        .write_all(&(bytes.len() as u32).to_be_bytes())
                        .and_then(|()| stream.write_all(&bytes))
                        .ok();
                });
            }
        });
        socket
    }

    struct Session {
        child: Child,
        stdin: ChildStdin,
        stdout: BufReader<ChildStdout>,
        next_id: u64,
    }

    impl Session {
        fn start(socket: &std::path::Path) -> Self {
            let mut child = Command::new(env!("CARGO_BIN_EXE_zqlz"))
                .args(["mcp"])
                .env("ZQLZ_IPC_SOCKET", socket)
                .env("ZQLZ_MCP_NO_LAUNCH", "1")
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .expect("spawn zqlz mcp");
            let stdin = child.stdin.take().expect("stdin");
            let stdout = BufReader::new(child.stdout.take().expect("stdout"));
            Self {
                child,
                stdin,
                stdout,
                next_id: 0,
            }
        }

        fn read(&mut self) -> Value {
            let mut line = String::new();
            self.stdout.read_line(&mut line).expect("read line");
            serde_json::from_str(&line).expect("json line")
        }

        fn request(&mut self, method: &str, params: Value) -> Vec<Value> {
            self.next_id += 1;
            let id = self.next_id;
            writeln!(
                self.stdin,
                "{}",
                json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
            )
            .expect("write request");
            let mut messages = Vec::new();
            loop {
                let message = self.read();
                let done = message["id"] == id;
                messages.push(message);
                if done {
                    return messages;
                }
            }
        }

        fn initialize(&mut self) -> Value {
            self.request(
                "initialize",
                json!({"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}),
            )
            .pop()
            .expect("initialize response")
        }

        fn tool_names(&mut self) -> Vec<String> {
            let response = self.request("tools/list", json!({})).pop().expect("list");
            response["result"]["tools"]
                .as_array()
                .expect("tools")
                .iter()
                .map(|tool| tool["name"].as_str().expect("name").to_string())
                .collect()
        }
    }

    impl Drop for Session {
        fn drop(&mut self) {
            self.child.kill().ok();
            self.child.wait().ok();
        }
    }

    fn pro_definition() -> Value {
        json!({"name": "propose_change_set", "description": "d", "inputSchema": {"type": "object"}})
    }

    #[test]
    fn initialize_advertises_list_changed() {
        let socket = start_fake_app(vec![Some(json!([]))]);
        let mut session = Session::start(&socket);
        let response = session.initialize();
        assert_eq!(
            response["result"]["capabilities"]["tools"]["listChanged"],
            true
        );
    }

    #[test]
    fn pro_tools_are_listed_when_the_app_offers_them() {
        let socket = start_fake_app(vec![Some(json!([pro_definition()]))]);
        let mut session = Session::start(&socket);
        session.initialize();
        let names = session.tool_names();
        assert!(
            names.contains(&"propose_change_set".to_string()),
            "{names:?}"
        );
        assert!(names.contains(&"get_context".to_string()), "{names:?}");
    }

    #[test]
    fn list_changed_is_sent_when_pro_tools_appear_after_a_call() {
        let socket = start_fake_app(vec![Some(json!([])), Some(json!([pro_definition()]))]);
        let mut session = Session::start(&socket);
        session.initialize();
        assert!(
            !session
                .tool_names()
                .contains(&"propose_change_set".to_string())
        );
        let messages = session.request(
            "tools/call",
            json!({"name": "get_context", "arguments": {}}),
        );
        assert!(
            messages
                .iter()
                .any(|message| message["method"] == "notifications/tools/list_changed"),
            "{messages:?}"
        );
        assert!(
            session
                .tool_names()
                .contains(&"propose_change_set".to_string())
        );
    }

    #[test]
    fn an_app_that_drops_agent_tools_keeps_the_free_list() {
        let socket = start_fake_app(vec![None]);
        let mut session = Session::start(&socket);
        session.initialize();
        let names = session.tool_names();
        assert!(names.contains(&"get_context".to_string()), "{names:?}");
        assert!(!names.contains(&"propose_change_set".to_string()));
        let messages = session.request(
            "tools/call",
            json!({"name": "get_context", "arguments": {}}),
        );
        assert!(
            messages
                .iter()
                .all(|message| message["method"] != "notifications/tools/list_changed")
        );
    }
}
