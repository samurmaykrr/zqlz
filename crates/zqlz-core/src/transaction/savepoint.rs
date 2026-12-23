//! Savepoint support for database transactions
//!
//! A named point within a transaction that can be rolled back to.

/// A savepoint within a transaction.
///
/// Savepoints allow you to create nested rollback points within a transaction.
/// You can rollback to a savepoint without affecting changes made before it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Savepoint {
    /// The name of the savepoint
    name: String,
}

impl Savepoint {
    /// Create a new savepoint with the given name.
    ///
    /// Savepoint names should follow database-specific naming rules.
    /// Most databases allow alphanumeric names with underscores.
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }

    /// Get the name of the savepoint.
    pub fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_savepoint_new() {
        let sp = Savepoint::new("test_savepoint");
        assert_eq!(sp.name(), "test_savepoint");
    }

    #[test]
    fn test_savepoint_from_string() {
        let sp = Savepoint::new(String::from("dynamic_name"));
        assert_eq!(sp.name(), "dynamic_name");
    }

    #[test]
    fn test_savepoint_equality() {
        let sp1 = Savepoint::new("same");
        let sp2 = Savepoint::new("same");
        let sp3 = Savepoint::new("different");

        assert_eq!(sp1, sp2);
        assert_ne!(sp1, sp3);
    }

    #[test]
    fn test_savepoint_clone() {
        let sp1 = Savepoint::new("original");
        let sp2 = sp1.clone();

        assert_eq!(sp1.name(), sp2.name());
    }

    #[test]
    fn test_savepoint_debug() {
        let sp = Savepoint::new("debug_test");
        let debug = format!("{:?}", sp);

        assert!(debug.contains("Savepoint"));
        assert!(debug.contains("debug_test"));
    }
}
