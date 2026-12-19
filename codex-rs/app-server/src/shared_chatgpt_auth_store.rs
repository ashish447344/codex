//! Redis home for a managed ChatGPT login shared by app-server processes.
//!
//! Installed only when the remote thread store is enabled, and reuses its Redis URL and
//! namespace. Each login is one key holding the exact auth.json document:
//!
//! - `{namespace}:chatgpt-auth:{account_id}:{user_id}`: the auth.json document (no expiry).
//! - `{namespace}:chatgpt-auth-lock:{account_id}:{user_id}`: the refresh lock, owned by one
//!   process at a time and released only by its owner.
//! - `{namespace}:chatgpt-auth-signed-out:{account_id}:{user_id}`: the `login_owner_id` of a
//!   login that was logged out, so other processes sign out too. Kept for 30 days.
//!
//! The lock and the marker live under their own prefixes, so
//! `SCAN {namespace}:chatgpt-auth:*` lists logins only.

use std::io;
use std::sync::LazyLock;
use std::time::Duration;

use codex_login::SharedChatgptAuthFuture;
use codex_login::SharedChatgptAuthIdentity;
use codex_login::SharedChatgptAuthStore;
use redis::aio::ConnectionManager;
use tokio::sync::OnceCell;

/// Bounds each Redis round trip so an unreachable server fails the refresh instead of hanging it.
const REDIS_OPERATION_TIMEOUT: Duration = Duration::from_secs(5);
/// Longer than any access token lives, so every process still holding the login sees the marker.
const SIGNED_OUT_MARKER_TTL: Duration = Duration::from_secs(30 * 24 * 60 * 60);

static UNLOCK_SCRIPT: LazyLock<redis::Script> = LazyLock::new(|| {
    redis::Script::new(
        r#"
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0
"#,
    )
});

pub(crate) struct RedisSharedChatgptAuthStore {
    redis_url: String,
    namespace: String,
    connection: OnceCell<ConnectionManager>,
}

// The URL usually embeds credentials, so it is never printed.
impl std::fmt::Debug for RedisSharedChatgptAuthStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisSharedChatgptAuthStore")
            .field("redis_url", &"<redacted>")
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

impl RedisSharedChatgptAuthStore {
    pub(crate) fn new(redis_url: String, namespace: String) -> Self {
        Self {
            redis_url,
            namespace,
            connection: OnceCell::new(),
        }
    }

    fn auth_key(&self, identity: &SharedChatgptAuthIdentity) -> String {
        format!(
            "{}:chatgpt-auth:{}:{}",
            self.namespace, identity.account_id, identity.user_id
        )
    }

    fn lock_key(&self, identity: &SharedChatgptAuthIdentity) -> String {
        format!(
            "{}:chatgpt-auth-lock:{}:{}",
            self.namespace, identity.account_id, identity.user_id
        )
    }

    fn signed_out_key(&self, identity: &SharedChatgptAuthIdentity) -> String {
        format!(
            "{}:chatgpt-auth-signed-out:{}:{}",
            self.namespace, identity.account_id, identity.user_id
        )
    }

    /// Connects once; a failed attempt is retried by the next operation.
    async fn connection(&self) -> io::Result<ConnectionManager> {
        self.connection
            .get_or_try_init(|| async {
                let client = redis::Client::open(self.redis_url.as_str())
                    .map_err(|error| redis_error("parse Redis URL", error))?;
                with_timeout("connect to Redis", client.get_connection_manager()).await
            })
            .await
            .cloned()
    }
}

impl SharedChatgptAuthStore for RedisSharedChatgptAuthStore {
    fn load<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
    ) -> SharedChatgptAuthFuture<'a, Option<String>> {
        Box::pin(async move {
            let mut redis = self.connection().await?;
            with_timeout(
                "read shared ChatGPT login",
                redis::cmd("GET")
                    .arg(self.auth_key(identity))
                    .query_async::<Option<String>>(&mut redis),
            )
            .await
        })
    }

    fn save<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
        auth_json: &'a str,
    ) -> SharedChatgptAuthFuture<'a, ()> {
        Box::pin(async move {
            let mut redis = self.connection().await?;
            with_timeout(
                "write shared ChatGPT login",
                redis::cmd("SET")
                    .arg(self.auth_key(identity))
                    .arg(auth_json)
                    .query_async::<()>(&mut redis),
            )
            .await
        })
    }

    fn try_lock<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
        owner: &'a str,
        ttl: Duration,
    ) -> SharedChatgptAuthFuture<'a, bool> {
        Box::pin(async move {
            let mut redis = self.connection().await?;
            let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
            let acquired: Option<String> = with_timeout(
                "take shared ChatGPT login lock",
                redis::cmd("SET")
                    .arg(self.lock_key(identity))
                    .arg(owner)
                    .arg("NX")
                    .arg("PX")
                    .arg(ttl_ms)
                    .query_async(&mut redis),
            )
            .await?;
            Ok(acquired.is_some())
        })
    }

    fn unlock<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
        owner: &'a str,
    ) -> SharedChatgptAuthFuture<'a, ()> {
        Box::pin(async move {
            let mut redis = self.connection().await?;
            let _: i64 = with_timeout(
                "release shared ChatGPT login lock",
                UNLOCK_SCRIPT
                    .key(self.lock_key(identity))
                    .arg(owner)
                    .invoke_async(&mut redis),
            )
            .await?;
            Ok(())
        })
    }

    fn remove_for_logout<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
        login_owner_id: &'a str,
    ) -> SharedChatgptAuthFuture<'a, ()> {
        Box::pin(async move {
            let mut redis = self.connection().await?;
            let ttl_ms = u64::try_from(SIGNED_OUT_MARKER_TTL.as_millis()).unwrap_or(u64::MAX);
            with_timeout(
                "remove shared ChatGPT login",
                redis::pipe()
                    .atomic()
                    .cmd("DEL")
                    .arg(self.auth_key(identity))
                    .ignore()
                    .cmd("SET")
                    .arg(self.signed_out_key(identity))
                    .arg(login_owner_id)
                    .arg("PX")
                    .arg(ttl_ms)
                    .ignore()
                    .query_async::<()>(&mut redis),
            )
            .await
        })
    }

    fn signed_out_login<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
    ) -> SharedChatgptAuthFuture<'a, Option<String>> {
        Box::pin(async move {
            let mut redis = self.connection().await?;
            with_timeout(
                "read ChatGPT sign-out marker",
                redis::cmd("GET")
                    .arg(self.signed_out_key(identity))
                    .query_async::<Option<String>>(&mut redis),
            )
            .await
        })
    }
}

async fn with_timeout<T>(
    action: &str,
    operation: impl std::future::Future<Output = redis::RedisResult<T>>,
) -> io::Result<T> {
    match tokio::time::timeout(REDIS_OPERATION_TIMEOUT, operation).await {
        Ok(result) => result.map_err(|error| redis_error(action, error)),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("{action}: Redis did not answer within {REDIS_OPERATION_TIMEOUT:?}"),
        )),
    }
}

fn redis_error(action: &str, error: redis::RedisError) -> io::Error {
    io::Error::other(format!("{action}: {error}"))
}

#[cfg(test)]
#[path = "shared_chatgpt_auth_store_tests.rs"]
mod tests;
