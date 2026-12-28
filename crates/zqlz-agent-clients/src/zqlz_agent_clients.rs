//! Detect, connect and remove MCP clients so they can launch `zqlz mcp`.
//!
//! Shared by the `zqlz setup` subcommand and the Settings page. Every function takes
//! a [`Paths`] so tests run against a temp dir instead of the real home.

use anyhow::{Context as _, Result, anyhow, bail};
use jsonc_parser::ParseOptions;
use jsonc_parser::cst::{CstInputValue, CstRootNode};
use serde_json::{Map, Value, json};
use std::fs;
use std::path::{Path, PathBuf};

const SERVER_KEY: &str = "zqlz";
const SERVER_ARGS: [&str; 1] = ["mcp"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Client {
    ClaudeCode,
    ClaudeDesktop,
    Cursor,
    VsCode,
    VsCodeInsiders,
    Codex,
    GeminiCli,
    Zed,
    Windsurf,
}

impl Client {
    pub const ALL: [Client; 9] = [
        Client::ClaudeCode,
        Client::ClaudeDesktop,
        Client::Cursor,
        Client::VsCode,
        Client::VsCodeInsiders,
        Client::Codex,
        Client::GeminiCli,
        Client::Zed,
        Client::Windsurf,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Client::ClaudeCode => "Claude Code",
            Client::ClaudeDesktop => "Claude Desktop",
            Client::Cursor => "Cursor",
            Client::VsCode => "VS Code",
            Client::VsCodeInsiders => "VS Code Insiders",
            Client::Codex => "Codex",
            Client::GeminiCli => "Gemini CLI",
            Client::Zed => "Zed",
            Client::Windsurf => "Windsurf",
        }
    }

    pub fn slug(self) -> &'static str {
        match self {
            Client::ClaudeCode => "claude-code",
            Client::ClaudeDesktop => "claude-desktop",
            Client::Cursor => "cursor",
            Client::VsCode => "vscode",
            Client::VsCodeInsiders => "vscode-insiders",
            Client::Codex => "codex",
            Client::GeminiCli => "gemini",
            Client::Zed => "zed",
            Client::Windsurf => "windsurf",
        }
    }

    pub fn from_slug(slug: &str) -> Option<Client> {
        Client::ALL.into_iter().find(|client| client.slug() == slug)
    }

    pub fn needs_restart(self) -> bool {
        matches!(
            self,
            Client::ClaudeDesktop | Client::Cursor | Client::Windsurf
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    NotInstalled,
    NotConnected,
    Connected,
    Stale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectOutcome {
    AlreadyConnected,
    Connected,
    Updated,
}

#[derive(Debug, Clone)]
pub struct Paths {
    pub home: PathBuf,
    /// XDG config dir on Linux, `%APPDATA%` on Windows.
    pub config: PathBuf,
    /// macOS `~/Library/Application Support`.
    pub app_support: PathBuf,
    pub codex_home: PathBuf,
    /// `claude` binary used to register Claude Code; GUI apps have no shell PATH.
    pub claude_binary: Option<PathBuf>,
}

impl Paths {
    /// No `claude` binary, Codex under `<home>/.codex`.
    pub fn new(home: PathBuf, config: PathBuf, app_support: PathBuf) -> Self {
        Self {
            codex_home: home.join(".codex"),
            home,
            config,
            app_support,
            claude_binary: None,
        }
    }

    pub fn from_env() -> Result<Self> {
        let home = dirs::home_dir().context("could not determine the home directory")?;
        let (config, app_support) = if cfg!(target_os = "windows") {
            let appdata = dirs::config_dir().context("could not determine %APPDATA%")?;
            (appdata.clone(), appdata)
        } else if cfg!(target_os = "macos") {
            let xdg = std::env::var_os("XDG_CONFIG_HOME")
                .map(PathBuf::from)
                .filter(|path| path.is_absolute())
                .unwrap_or_else(|| home.join(".config"));
            // dirs 4 reports ~/Library/Application Support as the config dir on macOS
            let app_support = dirs::config_dir()
                .unwrap_or_else(|| home.join("Library").join("Application Support"));
            (xdg, app_support)
        } else {
            let config = dirs::config_dir().unwrap_or_else(|| home.join(".config"));
            (config.clone(), config)
        };
        let mut paths = Self::new(home, config, app_support);
        if let Some(codex_home) = std::env::var_os("CODEX_HOME").filter(|value| !value.is_empty()) {
            paths.codex_home = PathBuf::from(codex_home);
        }
        paths.claude_binary = find_claude_binary(&paths.home);
        Ok(paths)
    }
}

fn find_claude_binary(home: &Path) -> Option<PathBuf> {
    let names: &[&str] = if cfg!(target_os = "windows") {
        &["claude.exe", "claude.cmd"]
    } else {
        &["claude"]
    };
    let mut directories: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|value| std::env::split_paths(&value).collect())
        .unwrap_or_default();
    directories.push(home.join(".local").join("bin"));
    directories.push(home.join(".claude").join("local"));
    directories
        .iter()
        .flat_map(|directory| names.iter().map(move |name| directory.join(name)))
        .find(|candidate| candidate.is_file())
}

enum Format {
    Json {
        root_key: &'static str,
        entry: fn(&str) -> Value,
    },
    Toml,
}

fn plain_entry(command: &str) -> Value {
    json!({ "command": command, "args": SERVER_ARGS })
}

fn stdio_entry(command: &str) -> Value {
    json!({ "type": "stdio", "command": command, "args": SERVER_ARGS })
}

fn claude_code_entry(command: &str) -> Value {
    json!({ "type": "stdio", "command": command, "args": SERVER_ARGS, "env": {} })
}

fn zed_entry(command: &str) -> Value {
    json!({ "source": "custom", "command": command, "args": SERVER_ARGS, "env": {} })
}

fn config_file(client: Client, paths: &Paths) -> PathBuf {
    let vscode_dir = if cfg!(target_os = "macos") {
        &paths.app_support
    } else {
        &paths.config
    };
    match client {
        Client::ClaudeCode => paths.home.join(".claude.json"),
        Client::ClaudeDesktop => {
            let base = if cfg!(target_os = "macos") {
                &paths.app_support
            } else {
                &paths.config
            };
            base.join("Claude").join("claude_desktop_config.json")
        }
        Client::Cursor => paths.home.join(".cursor").join("mcp.json"),
        Client::VsCode => vscode_dir.join("Code").join("User").join("mcp.json"),
        Client::VsCodeInsiders => vscode_dir
            .join("Code - Insiders")
            .join("User")
            .join("mcp.json"),
        Client::Codex => paths.codex_home.join("config.toml"),
        Client::GeminiCli => paths.home.join(".gemini").join("settings.json"),
        Client::Zed => {
            let base = if cfg!(target_os = "windows") {
                paths.config.join("Zed")
            } else {
                paths.home.join(".config").join("zed")
            };
            base.join("settings.json")
        }
        Client::Windsurf => paths
            .home
            .join(".codeium")
            .join("windsurf")
            .join("mcp_config.json"),
    }
}

/// Directory whose existence proves the client is installed.
fn detect_path(client: Client, paths: &Paths) -> PathBuf {
    match client {
        Client::ClaudeCode => paths.home.join(".claude"),
        Client::Codex => paths.codex_home.clone(),
        other => config_file(other, paths)
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_default(),
    }
}

fn format(client: Client) -> Format {
    match client {
        Client::ClaudeCode => Format::Json {
            root_key: "mcpServers",
            entry: claude_code_entry,
        },
        Client::ClaudeDesktop | Client::Cursor | Client::GeminiCli | Client::Windsurf => {
            Format::Json {
                root_key: "mcpServers",
                entry: plain_entry,
            }
        }
        Client::VsCode | Client::VsCodeInsiders => Format::Json {
            root_key: "servers",
            entry: stdio_entry,
        },
        Client::Zed => Format::Json {
            root_key: "context_servers",
            entry: zed_entry,
        },
        Client::Codex => Format::Toml,
    }
}

// Cursor's detect dir is the config's parent (~/.cursor), Windsurf's is ~/.codeium/windsurf,
// Gemini's is ~/.gemini; all match the parent rule above.
fn is_installed(client: Client, paths: &Paths) -> bool {
    detect_path(client, paths).is_dir()
        || config_file(client, paths).is_file()
        || (client == Client::ClaudeCode && paths.claude_binary.is_some())
}

struct Existing {
    command: Option<String>,
    args: Vec<String>,
}

fn read_json(path: &Path) -> Result<Option<CstRootNode>> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
    };
    parse_json(&text, path).map(Some)
}

/// Accepts the comments and trailing commas that Zed and VS Code allow, and nothing looser.
fn parse_json(text: &str, path: &Path) -> Result<CstRootNode> {
    let options = ParseOptions {
        allow_comments: true,
        allow_trailing_commas: true,
        allow_loose_object_property_names: false,
        allow_missing_commas: false,
        allow_single_quoted_strings: false,
        allow_hexadecimal_numbers: false,
        allow_unary_plus_numbers: false,
        allow_bare_decimal_point_numbers: false,
        allow_non_finite_numbers: false,
        allow_extended_string_escapes: false,
    };
    let root = CstRootNode::parse(text, &options)
        .map_err(|error| anyhow!("could not parse {}: {error}", path.display()))?;
    if root.value().is_some() && root.object_value().is_none() {
        bail!("{} is not a JSON object", path.display());
    }
    Ok(root)
}

fn read_toml(path: &Path) -> Result<Option<toml_edit::DocumentMut>> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
    };
    text.parse::<toml_edit::DocumentMut>()
        .map(Some)
        .map_err(|error| anyhow!("could not parse {}: {error}", path.display()))
}

fn existing_entry(client: Client, paths: &Paths) -> Result<Option<Existing>> {
    let path = config_file(client, paths);
    match format(client) {
        Format::Json { root_key, .. } => {
            let Some(root) = read_json(&path)? else {
                return Ok(None);
            };
            let Some(entry) = root
                .object_value()
                .and_then(|root| root.object_value(root_key))
                .and_then(|servers| servers.get(SERVER_KEY))
                .and_then(|entry| entry.to_serde_value())
            else {
                return Ok(None);
            };
            Ok(Some(Existing {
                command: entry
                    .get("command")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                args: entry
                    .get("args")
                    .and_then(Value::as_array)
                    .map(|args| {
                        args.iter()
                            .filter_map(|arg| arg.as_str().map(str::to_owned))
                            .collect()
                    })
                    .unwrap_or_default(),
            }))
        }
        Format::Toml => {
            let Some(document) = read_toml(&path)? else {
                return Ok(None);
            };
            let Some(entry) = document
                .get("mcp_servers")
                .and_then(|servers| servers.get(SERVER_KEY))
            else {
                return Ok(None);
            };
            Ok(Some(Existing {
                command: entry
                    .get("command")
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
                args: entry
                    .get("args")
                    .and_then(|v| v.as_array())
                    .map(|args| {
                        args.iter()
                            .filter_map(|arg| arg.as_str().map(str::to_owned))
                            .collect()
                    })
                    .unwrap_or_default(),
            }))
        }
    }
}

fn path_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

pub fn status(client: Client, paths: &Paths, zqlz: &Path) -> Result<Status> {
    if !is_installed(client, paths) {
        return Ok(Status::NotInstalled);
    }
    Ok(match existing_entry(client, paths)? {
        None => Status::NotConnected,
        Some(existing) => {
            let current = existing.command.as_deref() == Some(path_text(zqlz).as_str())
                && existing.args == SERVER_ARGS;
            if current {
                Status::Connected
            } else {
                Status::Stale
            }
        }
    })
}

pub fn connect(client: Client, paths: &Paths, zqlz: &Path) -> Result<ConnectOutcome> {
    let outcome = match status(client, paths, zqlz)? {
        Status::NotInstalled => bail!("{} is not installed", client.name()),
        Status::Connected => return Ok(ConnectOutcome::AlreadyConnected),
        Status::NotConnected => ConnectOutcome::Connected,
        Status::Stale => ConnectOutcome::Updated,
    };
    let command = path_text(zqlz);
    if let (Client::ClaudeCode, Some(binary)) = (client, &paths.claude_binary) {
        if outcome == ConnectOutcome::Updated {
            run_claude(binary, &["mcp", "remove", "--scope", "user", SERVER_KEY])?;
        }
        run_claude(
            binary,
            &[
                "mcp", "add", "--scope", "user", SERVER_KEY, "--", &command, "mcp",
            ],
        )?;
        return Ok(outcome);
    }
    let path = config_file(client, paths);
    match format(client) {
        Format::Json { root_key, entry } => {
            let root = match read_json(&path)? {
                Some(root) => root,
                None => parse_json("", &path)?,
            };
            set_json_entry(&root, root_key, &entry(&command), &path)?;
            write_atomic(&path, &root.to_string())?;
        }
        Format::Toml => {
            let mut document = read_toml(&path)?.unwrap_or_default();
            if document.get("mcp_servers").is_none() {
                let mut table = toml_edit::Table::new();
                table.set_implicit(true);
                document.insert("mcp_servers", toml_edit::Item::Table(table));
            }
            let servers = document["mcp_servers"]
                .as_table_like_mut()
                .ok_or_else(|| anyhow!("mcp_servers in {} is not a table", path.display()))?;
            servers.insert(SERVER_KEY, codex_entry(&command));
            write_atomic(&path, &document.to_string())?;
        }
    }
    Ok(outcome)
}

/// Returns whether our entry existed.
pub fn remove(client: Client, paths: &Paths) -> Result<bool> {
    if existing_entry(client, paths)?.is_none() {
        return Ok(false);
    }
    if let (Client::ClaudeCode, Some(binary)) = (client, &paths.claude_binary) {
        run_claude(binary, &["mcp", "remove", "--scope", "user", SERVER_KEY])?;
        return Ok(true);
    }
    let path = config_file(client, paths);
    match format(client) {
        Format::Json { root_key, .. } => {
            let Some(root) = read_json(&path)? else {
                return Ok(false);
            };
            let Some(entry) = root
                .object_value()
                .and_then(|root| root.object_value(root_key))
                .and_then(|servers| servers.get(SERVER_KEY))
            else {
                return Ok(false);
            };
            entry.remove();
            write_atomic(&path, &root.to_string())?;
            Ok(true)
        }
        Format::Toml => {
            let mut document = read_toml(&path)?.unwrap_or_default();
            let removed = document
                .get_mut("mcp_servers")
                .and_then(|servers| servers.as_table_like_mut())
                .and_then(|servers| servers.remove(SERVER_KEY))
                .is_some();
            if removed {
                write_atomic(&path, &document.to_string())?;
            }
            Ok(removed)
        }
    }
}

pub fn snippet(client: Client, zqlz: &Path) -> String {
    let command = path_text(zqlz);
    match format(client) {
        Format::Json { root_key, entry } => {
            let mut servers = Map::new();
            servers.insert(SERVER_KEY.to_owned(), entry(&command));
            let mut root = Map::new();
            root.insert(root_key.to_owned(), Value::Object(servers));
            serde_json::to_string_pretty(&Value::Object(root)).unwrap_or_default()
        }
        Format::Toml => {
            let mut servers = toml_edit::Table::new();
            servers.set_implicit(true);
            servers.insert(SERVER_KEY, codex_entry(&command));
            let mut document = toml_edit::DocumentMut::new();
            document.insert("mcp_servers", toml_edit::Item::Table(servers));
            document.to_string()
        }
    }
}

fn codex_entry(command: &str) -> toml_edit::Item {
    let mut table = toml_edit::Table::new();
    table.insert("command", toml_edit::value(command));
    let args: toml_edit::Array = SERVER_ARGS.into_iter().collect();
    table.insert("args", toml_edit::value(args));
    toml_edit::Item::Table(table)
}

/// Adds our entry, or corrects the one that is there without dropping what the user added to it.
fn set_json_entry(root: &CstRootNode, root_key: &str, entry: &Value, path: &Path) -> Result<()> {
    let servers = root
        .object_value_or_create()
        .and_then(|root| root.object_value_or_create(root_key))
        .ok_or_else(|| anyhow!("`{root_key}` in {} is not an object", path.display()))?;
    let Some(existing) = servers.get(SERVER_KEY) else {
        servers.append(SERVER_KEY, json_input(entry));
        return Ok(());
    };
    let (Some(existing_fields), Value::Object(fields)) = (existing.object_value(), entry) else {
        existing.set_value(json_input(entry));
        return Ok(());
    };
    for (name, value) in fields {
        match existing_fields.get(name) {
            None => {
                existing_fields.append(name, json_input(value));
            }
            Some(field) if name != "env" && field.to_serde_value().as_ref() != Some(value) => {
                field.set_value(json_input(value));
            }
            Some(_) => {}
        }
    }
    Ok(())
}

fn json_input(value: &Value) -> CstInputValue {
    match value {
        Value::Null => CstInputValue::Null,
        Value::Bool(value) => CstInputValue::Bool(*value),
        Value::Number(number) => CstInputValue::Number(number.to_string()),
        Value::String(text) => CstInputValue::String(text.clone()),
        Value::Array(values) => CstInputValue::Array(values.iter().map(json_input).collect()),
        Value::Object(fields) => CstInputValue::Object(
            fields
                .iter()
                .map(|(name, value)| (name.clone(), json_input(value)))
                .collect(),
        ),
    }
}

fn run_claude(binary: &Path, args: &[&str]) -> Result<()> {
    let output = smol::block_on(smol::process::Command::new(binary).args(args).output())
        .with_context(|| format!("running {}", binary.display()))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        bail!(
            "`claude {}` failed: {}{}",
            args.join(" "),
            stderr.trim(),
            stdout.trim()
        );
    }
    Ok(())
}

/// Writes through symlinks, keeps permissions, and leaves a one-time `.zqlz-backup`.
fn write_atomic(path: &Path, content: &str) -> Result<()> {
    let target = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    }
    let original = fs::metadata(&target).ok();
    if original.is_some() {
        let backup = sibling_with_suffix(&target, ".zqlz-backup");
        if !backup.exists() {
            fs::copy(&target, &backup)
                .with_context(|| format!("backing up {}", target.display()))?;
        }
    }
    let temporary = sibling_with_suffix(&target, ".tmp");
    let result = (|| -> Result<()> {
        fs::write(&temporary, content)
            .with_context(|| format!("writing {}", temporary.display()))?;
        if let Some(metadata) = &original {
            fs::set_permissions(&temporary, metadata.permissions())
                .with_context(|| format!("setting permissions on {}", temporary.display()))?;
        }
        fs::rename(&temporary, &target).with_context(|| format!("replacing {}", target.display()))
    })();
    if result.is_err() {
        // best effort: the write error is what the caller needs to see
        fs::remove_file(&temporary).ok();
    }
    result
}

fn sibling_with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path
        .file_name()
        .map(|name| name.to_os_string())
        .unwrap_or_default();
    name.push(suffix);
    path.with_file_name(name)
}

fn reject_unstable_location(path: &Path) -> Result<()> {
    let text = path.to_string_lossy().replace('\\', "/");
    if text.contains("/AppTranslocation/") || text.starts_with("/Volumes/") {
        bail!("Move ZQLZ to Applications first.");
    }
    Ok(())
}

/// Canonical path of the `zqlz` CLI that sits next to (or one level above) the app binary.
/// When called from the CLI itself, that is `current_exe`.
pub fn bundled_cli_path(current_exe: &Path) -> Result<PathBuf> {
    reject_unstable_location(current_exe)?;
    let executable = dunce::canonicalize(current_exe)
        .with_context(|| format!("resolving {}", current_exe.display()))?;
    reject_unstable_location(&executable)?;
    if executable.file_stem().is_some_and(|stem| stem == "zqlz") {
        return Ok(executable);
    }
    let directory = executable
        .parent()
        .ok_or_else(|| anyhow!("{} has no parent directory", executable.display()))?;
    let candidates = ["zqlz", "zqlz.exe"].into_iter().flat_map(|name| {
        [
            directory.join(name),
            directory.join("..").join("bin").join(name),
        ]
    });
    for candidate in candidates {
        if candidate.is_file() {
            let resolved = dunce::canonicalize(&candidate)
                .with_context(|| format!("resolving {}", candidate.display()))?;
            reject_unstable_location(&resolved)?;
            return Ok(resolved);
        }
    }
    bail!(
        "could not find the zqlz CLI next to {}",
        executable.display()
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    const JSON_CLIENTS: [Client; 8] = [
        Client::ClaudeCode,
        Client::ClaudeDesktop,
        Client::Cursor,
        Client::VsCode,
        Client::VsCodeInsiders,
        Client::GeminiCli,
        Client::Zed,
        Client::Windsurf,
    ];

    fn fixture(client: Client) -> Result<(TempDir, Paths)> {
        let dir = tempfile::tempdir()?;
        let root = dir.path().canonicalize()?;
        let paths = Paths::new(root.join("home"), root.join("config"), root.join("support"));
        fs::create_dir_all(detect_path(client, &paths))?;
        Ok((dir, paths))
    }

    fn root_key(client: Client) -> &'static str {
        match format(client) {
            Format::Json { root_key, .. } => root_key,
            Format::Toml => "",
        }
    }

    fn read_value(path: &Path) -> Result<Value> {
        Ok(serde_json::from_str(&fs::read_to_string(path)?)?)
    }

    fn zqlz() -> PathBuf {
        PathBuf::from("/opt/zqlz/bin/zqlz")
    }

    #[cfg(unix)]
    #[test]
    fn claude_code_shells_out_to_the_claude_cli() -> Result<()> {
        use std::os::unix::fs::PermissionsExt as _;

        let (dir, mut paths) = fixture(Client::ClaudeCode)?;
        let log = dir.path().join("claude.log");
        let binary = dir.path().join("claude");
        fs::write(
            &binary,
            format!("#!/bin/sh\necho \"$@\" >> '{}'\n", log.display()),
        )?;
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o755))?;
        paths.claude_binary = Some(binary);

        assert_eq!(
            connect(Client::ClaudeCode, &paths, &zqlz())?,
            ConnectOutcome::Connected
        );
        let stale =
            json!({ "mcpServers": { "zqlz": { "command": "/old/zqlz", "args": ["mcp"] } } });
        fs::write(config_file(Client::ClaudeCode, &paths), stale.to_string())?;
        assert_eq!(
            connect(Client::ClaudeCode, &paths, &zqlz())?,
            ConnectOutcome::Updated
        );
        assert!(remove(Client::ClaudeCode, &paths)?);
        assert_eq!(
            fs::read_to_string(&log)?,
            "mcp add --scope user zqlz -- /opt/zqlz/bin/zqlz mcp\n\
             mcp remove --scope user zqlz\n\
             mcp add --scope user zqlz -- /opt/zqlz/bin/zqlz mcp\n\
             mcp remove --scope user zqlz\n"
        );
        Ok(())
    }

    #[test]
    fn json_clients_lifecycle() -> Result<()> {
        for client in JSON_CLIENTS {
            let (_dir, paths) = fixture(client)?;
            let file = config_file(client, &paths);
            let key = root_key(client);
            let expected = match format(client) {
                Format::Json { entry, .. } => entry(&path_text(&zqlz())),
                Format::Toml => unreachable!(),
            };

            assert_eq!(status(client, &paths, &zqlz())?, Status::NotConnected);
            assert_eq!(connect(client, &paths, &zqlz())?, ConnectOutcome::Connected);
            assert_eq!(read_value(&file)?, json!({ key: { "zqlz": expected } }));
            assert!(!sibling_with_suffix(&file, ".zqlz-backup").exists());

            // another server is preserved byte-for-byte in value
            let other = json!({ "command": "node", "args": ["a.js"], "x": [1, {"y": null}] });
            fs::write(
                &file,
                serde_json::to_string(&json!({ "keep": 1, key: { "other": other } }))?,
            )?;
            assert_eq!(connect(client, &paths, &zqlz())?, ConnectOutcome::Connected);
            let value = read_value(&file)?;
            assert_eq!(value[key]["other"], other);
            assert_eq!(value[key]["zqlz"], expected);
            assert_eq!(value["keep"], 1);
            assert!(sibling_with_suffix(&file, ".zqlz-backup").exists());

            // second connect leaves the file alone
            let before = fs::read(&file)?;
            let modified = fs::metadata(&file)?.modified()?;
            assert_eq!(
                connect(client, &paths, &zqlz())?,
                ConnectOutcome::AlreadyConnected
            );
            assert_eq!(fs::read(&file)?, before);
            assert_eq!(fs::metadata(&file)?.modified()?, modified);

            // stale command
            let mut stale = read_value(&file)?;
            stale[key]["zqlz"]["command"] = json!("/old/zqlz");
            fs::write(&file, serde_json::to_string(&stale)?)?;
            assert_eq!(status(client, &paths, &zqlz())?, Status::Stale);
            assert_eq!(connect(client, &paths, &zqlz())?, ConnectOutcome::Updated);
            assert_eq!(status(client, &paths, &zqlz())?, Status::Connected);

            // remove only our key; backup stays the first original
            let backup = fs::read_to_string(sibling_with_suffix(&file, ".zqlz-backup"))?;
            assert!(remove(client, &paths)?);
            assert!(!remove(client, &paths)?);
            let value = read_value(&file)?;
            assert_eq!(value[key]["other"], other);
            assert!(value[key].get("zqlz").is_none());
            assert_eq!(
                fs::read_to_string(sibling_with_suffix(&file, ".zqlz-backup"))?,
                backup
            );
        }
        Ok(())
    }

    #[test]
    fn client_specific_shapes() -> Result<()> {
        let (_dir, paths) = fixture(Client::Zed)?;
        connect(Client::Zed, &paths, &zqlz())?;
        let zed = read_value(&config_file(Client::Zed, &paths))?;
        assert_eq!(zed["context_servers"]["zqlz"]["source"], "custom");

        let (_dir, paths) = fixture(Client::VsCode)?;
        connect(Client::VsCode, &paths, &zqlz())?;
        let vscode = read_value(&config_file(Client::VsCode, &paths))?;
        assert_eq!(vscode["servers"]["zqlz"]["type"], "stdio");
        Ok(())
    }

    #[test]
    fn malformed_json_errors_without_writing() -> Result<()> {
        for client in JSON_CLIENTS {
            let (_dir, paths) = fixture(client)?;
            let file = config_file(client, &paths);
            fs::write(&file, "{ // comment\n \"a\": 1,, }")?;
            let error = connect(client, &paths, &zqlz()).unwrap_err().to_string();
            assert!(error.contains(&file.display().to_string()), "{error}");
            assert_eq!(fs::read_to_string(&file)?, "{ // comment\n \"a\": 1,, }");
            assert!(!sibling_with_suffix(&file, ".tmp").exists());
            assert!(!sibling_with_suffix(&file, ".zqlz-backup").exists());
        }
        Ok(())
    }

    const COMMENTED_ZED_SETTINGS: &str = r#"// Zed settings
//
// For information on how to configure Zed, see the Zed documentation
{
  "theme": "One Dark", // dark is easier on the eyes
  /* servers I use every day */
  "context_servers": {
    // local docs
    "docs": { "command": "node",   "args": ["docs.js"] },
  },
  "vim_mode": true,
}
"#;

    #[test]
    fn commented_config_is_read_and_edited_in_place() -> Result<()> {
        for original in [
            COMMENTED_ZED_SETTINGS.to_owned(),
            COMMENTED_ZED_SETTINGS.replace('\n', "\r\n"),
        ] {
            let (_dir, paths) = fixture(Client::Zed)?;
            let file = config_file(Client::Zed, &paths);
            fs::write(&file, &original)?;

            assert_eq!(status(Client::Zed, &paths, &zqlz())?, Status::NotConnected);
            assert_eq!(
                connect(Client::Zed, &paths, &zqlz())?,
                ConnectOutcome::Connected
            );
            assert_eq!(status(Client::Zed, &paths, &zqlz())?, Status::Connected);

            let connected = fs::read_to_string(&file)?;
            let mut kept = connected.lines();
            for line in original.lines() {
                assert!(kept.any(|other| other == line), "{line:?} in {connected}");
            }
            assert_eq!(original.contains("\r\n"), connected.contains("\r\n"));

            assert!(remove(Client::Zed, &paths)?);
            assert_eq!(fs::read_to_string(&file)?, original);
        }
        Ok(())
    }

    #[test]
    fn reconnecting_keeps_what_the_user_added_to_our_entry() -> Result<()> {
        let (_dir, paths) = fixture(Client::VsCode)?;
        let file = config_file(Client::VsCode, &paths);
        fs::write(
            &file,
            r#"{
  "servers": {
    "zqlz": {
      "command": "/old/zqlz", // moved
      "args": ["mcp"],
      "env": { "RUST_LOG": "debug" }
    }
  }
}"#,
        )?;

        assert_eq!(status(Client::VsCode, &paths, &zqlz())?, Status::Stale);
        assert_eq!(
            connect(Client::VsCode, &paths, &zqlz())?,
            ConnectOutcome::Updated
        );

        assert_eq!(status(Client::VsCode, &paths, &zqlz())?, Status::Connected);
        let text = fs::read_to_string(&file)?;
        assert!(text.contains("// moved"), "{text}");
        assert!(text.contains(r#""env": { "RUST_LOG": "debug" }"#), "{text}");
        assert!(text.contains(r#""type": "stdio""#), "{text}");
        Ok(())
    }

    #[test]
    fn servers_of_another_shape_are_refused_without_writing() -> Result<()> {
        let (_dir, paths) = fixture(Client::Zed)?;
        let file = config_file(Client::Zed, &paths);
        for original in ["{ \"context_servers\": [] } // mine", "[] // mine"] {
            fs::write(&file, original)?;
            assert!(connect(Client::Zed, &paths, &zqlz()).is_err());
            assert_eq!(fs::read_to_string(&file)?, original);
        }
        Ok(())
    }

    #[test]
    fn not_installed_without_detect_dir() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let paths = Paths::new(
            dir.path().join("h"),
            dir.path().join("c"),
            dir.path().join("s"),
        );
        for client in Client::ALL {
            assert_eq!(status(client, &paths, &zqlz())?, Status::NotInstalled);
            assert!(connect(client, &paths, &zqlz()).is_err());
        }
        assert!(!dir.path().join("h").exists());
        Ok(())
    }

    #[test]
    fn codex_keeps_comments_and_other_tables() -> Result<()> {
        let (_dir, paths) = fixture(Client::Codex)?;
        let file = config_file(Client::Codex, &paths);
        let original =
            "# my codex config\nmodel = \"o3\"\n\n[mcp_servers.x]\ncommand = \"x\" # keep\n";
        fs::write(&file, original)?;
        assert_eq!(
            status(Client::Codex, &paths, &zqlz())?,
            Status::NotConnected
        );
        assert_eq!(
            connect(Client::Codex, &paths, &zqlz())?,
            ConnectOutcome::Connected
        );
        let text = fs::read_to_string(&file)?;
        assert!(text.contains("# my codex config") && text.contains("# keep"));
        assert!(text.contains("[mcp_servers.x]") && text.contains("[mcp_servers.zqlz]"));
        assert_eq!(status(Client::Codex, &paths, &zqlz())?, Status::Connected);
        assert_eq!(
            connect(Client::Codex, &paths, &zqlz())?,
            ConnectOutcome::AlreadyConnected
        );
        assert!(remove(Client::Codex, &paths)?);
        assert_eq!(fs::read_to_string(&file)?, original);
        Ok(())
    }

    #[test]
    fn codex_creates_missing_file_and_flags_stale() -> Result<()> {
        let (_dir, paths) = fixture(Client::Codex)?;
        connect(Client::Codex, &paths, &zqlz())?;
        assert_eq!(
            status(Client::Codex, &paths, Path::new("/elsewhere/zqlz"))?,
            Status::Stale
        );
        assert!(snippet(Client::Codex, &zqlz()).contains("[mcp_servers.zqlz]"));
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn symlinked_config_updates_target() -> Result<()> {
        let (dir, paths) = fixture(Client::Cursor)?;
        let file = config_file(Client::Cursor, &paths);
        let real = dir.path().join("dotfiles-mcp.json");
        fs::write(&real, "{}")?;
        std::os::unix::fs::symlink(&real, &file)?;
        connect(Client::Cursor, &paths, &zqlz())?;
        assert!(fs::symlink_metadata(&file)?.file_type().is_symlink());
        assert_eq!(
            read_value(&real)?["mcpServers"]["zqlz"]["command"],
            "/opt/zqlz/bin/zqlz"
        );
        Ok(())
    }

    #[test]
    fn bundled_cli_path_rejects_unstable_locations() {
        let translocated = Path::new(
            "/private/var/folders/x/AppTranslocation/y/ZQLZ.app/Contents/MacOS/zqlz-editor",
        );
        let error = bundled_cli_path(translocated).unwrap_err().to_string();
        assert_eq!(error, "Move ZQLZ to Applications first.");
        assert!(
            bundled_cli_path(Path::new(
                "/Volumes/ZQLZ/ZQLZ.app/Contents/MacOS/zqlz-editor"
            ))
            .is_err()
        );
    }

    #[test]
    fn bundled_cli_path_finds_sibling_and_bin() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dunce::canonicalize(dir.path())?;
        let macos = root.join("Contents").join("MacOS");
        let bin = root.join("Contents").join("bin");
        fs::create_dir_all(&macos)?;
        fs::create_dir_all(&bin)?;
        let app = macos.join("zqlz-editor");
        fs::write(&app, "")?;
        assert!(bundled_cli_path(&app).is_err());
        fs::write(bin.join("zqlz"), "")?;
        assert_eq!(bundled_cli_path(&app)?, bin.join("zqlz"));
        fs::write(macos.join("zqlz"), "")?;
        assert_eq!(bundled_cli_path(&app)?, macos.join("zqlz"));
        assert_eq!(bundled_cli_path(&macos.join("zqlz"))?, macos.join("zqlz"));
        Ok(())
    }
}
