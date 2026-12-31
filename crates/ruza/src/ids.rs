//! Typed identifiers, so that a thread ID cannot be passed where a run ID is expected.

use serde::{Deserialize, Serialize};
use sqlx::{
    Sqlite,
    encode::IsNull,
    error::BoxDynError,
    sqlite::{SqliteArgumentsBuffer, SqliteTypeInfo, SqliteValueRef},
};

macro_rules! ids {
    ($($(#[$doc:meta])* $name:ident,)+) => {$(
        $(#[$doc])*
        ///
        /// Stored and serialized as a plain string. It can be read like a `&str`; make one from
        /// text that came from outside with `from`.
        #[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
        impl std::ops::Deref for $name {
            type Target = str;
            fn deref(&self) -> &str {
                &self.0
            }
        }
        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }
        impl std::borrow::Borrow<str> for $name {
            fn borrow(&self) -> &str {
                &self.0
            }
        }
        impl std::fmt::Display for $name {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.pad(&self.0)
            }
        }
        impl From<String> for $name {
            fn from(id: String) -> Self {
                Self(id)
            }
        }
        impl From<&str> for $name {
            fn from(id: &str) -> Self {
                Self(id.to_owned())
            }
        }
        impl From<&String> for $name {
            fn from(id: &String) -> Self {
                Self(id.clone())
            }
        }
        impl From<&$name> for $name {
            fn from(id: &$name) -> Self {
                id.clone()
            }
        }
        impl From<$name> for String {
            fn from(id: $name) -> Self {
                id.0
            }
        }
        impl From<&$name> for String {
            fn from(id: &$name) -> Self {
                id.0.clone()
            }
        }
        impl PartialEq<str> for $name {
            fn eq(&self, other: &str) -> bool {
                self.0 == other
            }
        }
        impl PartialEq<&$name> for $name {
            fn eq(&self, other: &&$name) -> bool {
                self.0 == other.0
            }
        }
        impl PartialEq<&str> for $name {
            fn eq(&self, other: &&str) -> bool {
                self.0 == *other
            }
        }
        impl PartialEq<String> for $name {
            fn eq(&self, other: &String) -> bool {
                self.0 == *other
            }
        }
        impl PartialEq<$name> for str {
            fn eq(&self, other: &$name) -> bool {
                self == other.0
            }
        }
        impl PartialEq<$name> for &str {
            fn eq(&self, other: &$name) -> bool {
                *self == other.0
            }
        }
        impl PartialEq<$name> for String {
            fn eq(&self, other: &$name) -> bool {
                *self == other.0
            }
        }
        impl PartialEq<serde_json::Value> for $name {
            fn eq(&self, other: &serde_json::Value) -> bool {
                other.as_str() == Some(self.0.as_str())
            }
        }
        impl PartialEq<$name> for serde_json::Value {
            fn eq(&self, other: &$name) -> bool {
                other == self
            }
        }
        impl PartialEq<&$name> for serde_json::Value {
            fn eq(&self, other: &&$name) -> bool {
                *self == **other
            }
        }
        impl schemars::JsonSchema for $name {
            fn inline_schema() -> bool {
                true
            }
            fn schema_name() -> std::borrow::Cow<'static, str> {
                String::schema_name()
            }
            fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
                String::json_schema(generator)
            }
        }
        impl sqlx::Type<Sqlite> for $name {
            fn type_info() -> SqliteTypeInfo {
                <String as sqlx::Type<Sqlite>>::type_info()
            }
            fn compatible(info: &SqliteTypeInfo) -> bool {
                <String as sqlx::Type<Sqlite>>::compatible(info)
            }
        }
        impl sqlx::Encode<'_, Sqlite> for $name {
            fn encode_by_ref(
                &self,
                arguments: &mut SqliteArgumentsBuffer,
            ) -> Result<IsNull, BoxDynError> {
                <String as sqlx::Encode<'_, Sqlite>>::encode_by_ref(&self.0, arguments)
            }
        }
        impl<'r> sqlx::Decode<'r, Sqlite> for $name {
            fn decode(value: SqliteValueRef<'r>) -> Result<Self, BoxDynError> {
                <String as sqlx::Decode<'r, Sqlite>>::decode(value).map(Self)
            }
        }
    )+};
}

ids! {
    /// Identifies a [`Thread`](crate::Thread).
    ThreadId,
    /// Identifies a [`Run`](crate::Run).
    ///
    /// Passing another kind of ID does not compile:
    ///
    /// ```compile_fail,E0308
    /// async fn stop(runtime: ruza::Runtime, thread: ruza::Thread) -> ruza::Result<ruza::Run> {
    ///     runtime.cancel(&thread.id).await
    /// }
    /// ```
    RunId,
    /// Identifies a tool call of a run, for approvals and for settling an unknown outcome.
    CallId,
}
