use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::ProtoError;

const MAX_ID_LEN: usize = 64;

fn validate_identifier(kind: &'static str, raw: &str) -> Result<(), ProtoError> {
    if raw.is_empty() {
        return Err(ProtoError::InvalidId {
            kind,
            reason: "must not be empty",
        });
    }
    if raw.len() > MAX_ID_LEN {
        return Err(ProtoError::InvalidId {
            kind,
            reason: "exceeds 64 characters",
        });
    }
    let bytes = raw.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return Err(ProtoError::InvalidId {
            kind,
            reason: "must start with an ASCII alphanumeric character",
        });
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || *b == b'-' || *b == b'_')
    {
        return Err(ProtoError::InvalidId {
            kind,
            reason: "must contain only ASCII alphanumeric characters, '-', or '_'",
        });
    }
    Ok(())
}

macro_rules! define_id_type {
    ($name:ident, $kind:literal) => {
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(String);

        impl $name {
            pub fn new(raw: impl Into<String>) -> Result<Self, ProtoError> {
                let value = raw.into();
                validate_identifier($kind, &value)?;
                Ok(Self(value))
            }

            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl FromStr for $name {
            type Err = ProtoError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Self::new(s)
            }
        }

        impl TryFrom<String> for $name {
            type Error = ProtoError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::new(value)
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.0)
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let raw = String::deserialize(deserializer)?;
                Self::new(raw).map_err(serde::de::Error::custom)
            }
        }
    };
}

define_id_type!(SandboxId, "sandbox_id");
define_id_type!(OwnerId, "owner_id");
define_id_type!(WorkspaceId, "workspace_id");
define_id_type!(SnapshotId, "snapshot_id");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_identifiers() -> Result<(), ProtoError> {
        let id = SandboxId::new("sbx_01-abc")?;
        assert_eq!(id.as_str(), "sbx_01-abc");
        Ok(())
    }

    #[test]
    fn rejects_path_traversal_and_invalid_ids() {
        for bad in ["", "../escape", "/etc/passwd", "-leading-dash", "has space"] {
            assert!(
                SandboxId::new(bad).is_err(),
                "expected rejection for {bad:?}"
            );
        }
        let too_long = "a".repeat(65);
        assert!(SandboxId::new(too_long).is_err());
    }

    #[test]
    fn deserialization_enforces_validation() {
        let err = serde_json::from_str::<SandboxId>("\"../bad\"");
        assert!(err.is_err());
    }
}
