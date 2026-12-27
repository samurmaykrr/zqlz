//! Live driver tests skip when their server is not configured. `ZQLZ_IT_REQUIRED`, a comma-separated
//! list of servers, turns those skips into failures; CI names every server it starts there, so a
//! missing variable cannot pass for a test that ran.

/// The variable naming the servers whose tests may not skip.
pub const REQUIRED_ENV: &str = "ZQLZ_IT_REQUIRED";

/// Reports that a test of `server` does not run, and panics when `ZQLZ_IT_REQUIRED` names it.
#[track_caller]
pub fn skip(server: &str, reason: &str) {
    let required = std::env::var(REQUIRED_ENV).unwrap_or_default();
    assert!(
        !names(&required, server),
        "{server} is required by {REQUIRED_ENV}, but its test would skip: {reason}"
    );
    eprintln!("skipping {server} test: {reason}");
}

/// Whether `variable` is `1`; skips `server`'s test otherwise.
#[track_caller]
pub fn enabled(server: &str, variable: &str) -> bool {
    let enabled = std::env::var(variable).is_ok_and(|value| value == "1");
    if !enabled {
        skip(server, &format!("{variable} is not 1"));
    }
    enabled
}

/// The value of `variable`; skips `server`'s test when it is not set.
#[track_caller]
pub fn variable(server: &str, variable: &str) -> Option<String> {
    let value = std::env::var(variable).ok();
    if value.is_none() {
        skip(server, &format!("{variable} is not set"));
    }
    value
}

fn names(required: &str, server: &str) -> bool {
    required.split(',').any(|entry| entry.trim() == server)
}

#[cfg(test)]
mod tests {
    use super::names;

    #[test]
    fn a_server_is_required_only_by_its_own_name() {
        assert!(names("postgres, redis-cluster", "redis-cluster"));
        assert!(!names("postgres, redis-cluster", "redis"));
        assert!(!names("", "postgres"));
    }
}
