# ZQLZ

ZQLZ is a native database IDE for PostgreSQL, MySQL/MariaDB, SQLite, Redis and more
([zqlz.dev](https://zqlz.dev)). This repository holds its open-source engine:

| Crate | What it is |
|---|---|
| `zqlz-drivers` | The database drivers |
| `zqlz-core` | Core types, including the check that decides whether SQL is read-only |
| `zqlz-schema-engine` | Schema introspection shared by the drivers |
| `zqlz-analyzer` | Query analysis and EXPLAIN plan parsing |
| `zqlz-internal-storage` | The local SQLite store and sealing of saved connection secrets |
| `zqlz-cli` | The `zqlz` command and its MCP server, which let your own AI agent work through the running app |
| `zqlz-agent-clients` | Detects and connects MCP clients (Claude Code, Cursor, Codex, …) |
| `zqlz-ipc` | The protocol the command and the app speak |

## Install the command

```sh
cargo install --locked --git https://github.com/samurmaykrr/zqlz zqlz-cli
```

`zqlz query`, `zqlz connections` and `zqlz schema` work on their own. `zqlz mcp` needs the desktop app
running.

## The desktop app

The ZQLZ desktop app is closed source from version 0.1.0. Download it from
[Releases](https://github.com/samurmaykrr/zqlz/releases), or:

```sh
# macOS (Apple Silicon)
brew tap samurmaykrr/zqlz && brew trust samurmaykrr/zqlz && brew install --cask zqlz

# Linux (x86_64)
curl -fsSL https://raw.githubusercontent.com/samurmaykrr/zqlz/main/script/install.sh | sh

# Windows
scoop bucket add zqlz https://github.com/samurmaykrr/scoop-zqlz; scoop install zqlz
```

Existing clones from before 0.1.0 can't pull across the new history: clone again, or run
`git fetch && git reset --hard origin/main`.

## Bugs

Report bugs in [Issues](https://github.com/samurmaykrr/zqlz/issues/new/choose). We don't accept pull requests.

## License

The code in this repository is licensed under [Apache-2.0](LICENSE).

Versions up to v0.0.12, including the desktop app, were published under GPL-3.0-or-later and remain
available under that license on the `legacy-gpl` branch and at tag `v0.0.12`.

The ZQLZ name and logo are covered by [TRADEMARKS.md](TRADEMARKS.md).
