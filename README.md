# ZQLZ

A database IDE built with Rust and GPUI.

![App](./ss.png)

## Databases

SQLite, PostgreSQL, MySQL, MariaDB, SQL Server, Turso, DuckDB, ClickHouse, MongoDB, and Redis. The [databases page](https://www.zqlz.dev/databases) lists what each driver covers.

The Windows build is 0.0.10. It does not include DuckDB, ClickHouse, or the MCP server yet.

## Agents

ZQLZ includes an MCP server, so Claude Code, Cursor, and other agents can query through your open window. Changes wait for your approval by default.

```sh
claude mcp add zqlz -- zqlz mcp
```

## Pricing

ZQLZ is free, needs no account, and has no telemetry. See [pricing](https://www.zqlz.dev/pricing).

## Install

```sh
# macOS (Apple Silicon)
brew tap samurmaykrr/zqlz && brew trust samurmaykrr/zqlz && brew install --cask zqlz

# Linux (x86_64)
curl -fsSL https://raw.githubusercontent.com/samurmaykrr/zqlz/main/script/install.sh | sh
```

On Windows, get the installer from the [download page](https://www.zqlz.dev/download).

## Running

### Prerequisites

- Rust 1.75 or later
- macOS 11 or later, Windows 10 or later, or Linux (macOS remains the primary and most routinely validated platform)

### Development

```bash
# GUI app
cargo run -p zqlz-app

# CLI (also acts as launcher when no subcommand is given)
cargo run -p zqlz-cli -- --help
```

### Release Build

```bash
cargo build --release

# GUI executable
./target/release/zqlz-editor

# CLI executable
./target/release/zqlz --help
```

## License

GPL-3.0-or-later. This covers version 0.0.12 and earlier. Later versions are free to use under their own [terms](https://www.zqlz.dev/terms).

The ZQLZ brand assets and official release infrastructure are separate from the GPL license.
