use serde::Deserialize;
use std::{collections::HashMap, fs, time::Duration};

/// The games a server works for, and limits of their own where they have any.
#[derive(Debug)]
pub enum Allowlist {
    Everyone,
    Only(HashMap<String, Limits>),
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Limits {
    pub max_lobbies: Option<usize>,
    pub max_players: Option<u32>,
    /// Keys with the same group count their open lobbies together.
    pub group: Option<String>,
}

#[derive(Deserialize)]
struct File {
    projects: Vec<Project>,
}

#[derive(Deserialize)]
struct Project {
    key: String,
    max_lobbies: Option<usize>,
    max_players: Option<u32>,
    group: Option<String>,
}

impl Allowlist {
    pub fn limits(&self, key: &str) -> Option<Limits> {
        match self {
            Self::Everyone => Some(Limits::default()),
            Self::Only(projects) => projects.get(key).cloned(),
        }
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let file: File = serde_json::from_str(text).map_err(|error| error.to_string())?;
        let mut projects = HashMap::new();
        for Project { key, max_lobbies, max_players, group } in file.projects {
            if key.is_empty() {
                return Err("a project has an empty key".into());
            }
            if max_players.is_some_and(|players| players < 2) {
                return Err("max_players must be at least 2".into());
            }
            projects.insert(key, Limits { max_lobbies, max_players, group });
        }
        Ok(Self::Only(projects))
    }
}

pub fn is_address(source: &str) -> bool {
    source.starts_with("http://") || source.starts_with("https://")
}

/// Reads the list from a file or an address. Blocks. Errors never contain the token.
pub fn load(source: &str, token: Option<&str>) -> Result<Allowlist, String> {
    let text = if is_address(source) {
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(Duration::from_secs(10)))
            // A redirect could carry the token to another host.
            .max_redirects(0)
            .build()
            .into();
        let mut request = agent.get(source);
        if let Some(token) = token {
            request = request.header("Authorization", &format!("Bearer {token}"));
        }
        let mut response = request.call().map_err(|error| error.to_string())?;
        if response.status() != 200 {
            return Err(format!("answered {}", response.status()));
        }
        response.body_mut().read_to_string().map_err(|error| error.to_string())?
    } else {
        fs::read_to_string(source).map_err(|error| error.to_string())?
    };
    Allowlist::parse(&text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_serves_only_its_keys() {
        let list = Allowlist::parse(
            r#"{"projects":[{"key":"a"},{"key":"b","max_lobbies":3,"max_players":4,"group":"g"}]}"#,
        )
        .unwrap();
        assert_eq!(list.limits("a"), Some(Limits::default()));
        assert_eq!(
            list.limits("b"),
            Some(Limits { max_lobbies: Some(3), max_players: Some(4), group: Some("g".into()) })
        );
        assert_eq!(list.limits("c"), None);
        assert_eq!(Allowlist::parse(r#"{"projects":[]}"#).unwrap().limits("a"), None);
    }

    #[test]
    fn a_broken_list_is_an_error() {
        for bad in [
            "",
            "{}",
            "[]",
            r#"{"projects":[{"key":""}]}"#,
            r#"{"projects":[{"key":"a","max_players":1}]}"#,
            r#"{"projects":[{"key":"a","max_lobbies":-1}]}"#,
        ] {
            assert!(Allowlist::parse(bad).is_err(), "{bad}");
        }
    }
}
