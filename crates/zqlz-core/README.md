# zqlz-core

Core abstractions shared by ZQLZ crates.

## Path helpers standard

Use `zqlz_core::paths` as the single source of truth for filesystem locations.
Do not rebuild these paths in individual crates with `dirs::*` + `join("zqlz")`.

Use these functions:

- `zqlz_core::paths::config_dir()`
- `zqlz_core::paths::data_dir()`
- `zqlz_core::paths::settings_file()`
- `zqlz_core::paths::themes_dir()`
- `zqlz_core::paths::layouts_dir()`
- `zqlz_core::paths::connections_file()`
- `zqlz_core::paths::query_history_file()`
- `zqlz_core::paths::schema_cache_dir()`
- `zqlz_core::paths::logs_dir()`
- `zqlz_core::paths::ipc_socket_path()`

This guarantees consistent behavior across Unix and Windows and avoids path drift.
