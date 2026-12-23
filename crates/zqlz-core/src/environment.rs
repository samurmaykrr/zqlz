use std::collections::HashMap;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Where a saved connection points. Stored in the connection's params under
/// [`Environment::PARAM_KEY`] so every reader and writer of a connection
/// (app storage, CLI, IPC, older versions) carries it along unchanged.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Environment {
    #[default]
    Local,
    Development,
    Staging,
    Production,
}

impl Environment {
    pub const ALL: [Self; 4] = [
        Self::Local,
        Self::Development,
        Self::Staging,
        Self::Production,
    ];

    pub const PARAM_KEY: &'static str = "environment";

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Development => "development",
            Self::Staging => "staging",
            Self::Production => "production",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::Local => "Local",
            Self::Development => "Development",
            Self::Staging => "Staging",
            Self::Production => "Production",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|environment| environment.as_str().eq_ignore_ascii_case(value.trim()))
    }

    /// Reads the environment from connection params; missing or unknown values are `Local`.
    pub fn from_params(params: &HashMap<String, String>) -> Self {
        params
            .get(Self::PARAM_KEY)
            .and_then(|value| Self::parse(value))
            .unwrap_or_default()
    }

    /// Writes the environment into connection params. `Local` removes the key so
    /// untagged connections stay byte-identical to what older versions wrote.
    pub fn write_to_params(self, params: &mut HashMap<String, String>) {
        if self == Self::Local {
            params.remove(Self::PARAM_KEY);
        } else {
            params.insert(Self::PARAM_KEY.to_string(), self.as_str().to_string());
        }
    }
}

impl Serialize for Environment {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for Environment {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Option::<String>::deserialize(deserializer)?;
        Ok(value.as_deref().and_then(Self::parse).unwrap_or_default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_or_unknown_is_local() {
        assert_eq!(
            Environment::from_params(&HashMap::new()),
            Environment::Local
        );
        let params = HashMap::from([("environment".to_string(), "prod-ish".to_string())]);
        assert_eq!(Environment::from_params(&params), Environment::Local);
        assert_eq!(
            serde_json::from_str::<Environment>("\"nonsense\"").ok(),
            Some(Environment::Local)
        );
        assert_eq!(
            serde_json::from_str::<Environment>("null").ok(),
            Some(Environment::Local)
        );
    }

    #[test]
    fn params_round_trip() {
        for environment in Environment::ALL {
            let mut params = HashMap::new();
            environment.write_to_params(&mut params);
            assert_eq!(Environment::from_params(&params), environment);
            let json = serde_json::to_string(&environment).unwrap_or_default();
            assert_eq!(
                serde_json::from_str::<Environment>(&json).ok(),
                Some(environment)
            );
        }
        let mut params = HashMap::new();
        Environment::Local.write_to_params(&mut params);
        assert!(params.is_empty());
    }
}
