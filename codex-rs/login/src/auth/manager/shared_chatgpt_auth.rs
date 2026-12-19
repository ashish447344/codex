//! Keeps one managed ChatGPT login in step across processes that do not share a disk.
//!
//! A host (the app-server, when it runs with a remote thread store) installs a
//! [`SharedChatgptAuthStore`]. Before spending a refresh token, the manager adopts a newer
//! shared copy if another process already refreshed. Otherwise it takes the shared refresh
//! lock, refreshes, and publishes the new auth.json document. A store failure blocks the
//! refresh: refresh tokens are single-use, so refreshing without the lock could strand every
//! other process on a spent token.
//!
//! Logging out removes the shared copy and leaves a signed-out marker naming the login. Other
//! processes sign themselves out when they see the marker, either at their next refresh or
//! within a minute through [`AuthManager::start_shared_chatgpt_login_watch`].

use super::*;
use tokio::time::Instant as TokioInstant;
use tracing::error;
use tracing::info;
use tracing::warn;

/// How long one process may hold the refresh lock. Covers the 45-second token request plus
/// publish retries, so the lock cannot lapse while the new tokens are still being published.
const SHARED_REFRESH_LOCK_TTL: Duration = Duration::from_secs(90);
/// How long a refresh waits for another process's lock before failing. Slightly longer than
/// the lock lifetime, so a lock left by a crashed process expires before waiters give up.
const SHARED_REFRESH_LOCK_WAIT: Duration = Duration::from_secs(100);
const SHARED_REFRESH_LOCK_POLL: Duration = Duration::from_millis(250);
/// Publishing right after a refresh is retried while the lock is still held.
const SHARED_PUBLISH_ATTEMPTS: u32 = 3;
const SHARED_PUBLISH_RETRY_DELAY: Duration = Duration::from_millis(500);
/// After that, a background task keeps trying so other processes are not left on a spent token.
const SHARED_PUBLISH_BACKGROUND_INTERVAL: Duration = Duration::from_secs(5);
const SHARED_PUBLISH_BACKGROUND_LIMIT: Duration = Duration::from_secs(60 * 60);
/// How often an idle process checks whether its login was replaced or signed out elsewhere.
const SHARED_LOGIN_WATCH_INTERVAL: Duration = Duration::from_secs(60);
const SIGNED_OUT_ELSEWHERE_MESSAGE: &str =
    "This ChatGPT login was signed out on another machine. Please sign in again.";

/// Future returned by [`SharedChatgptAuthStore`] operations.
pub type SharedChatgptAuthFuture<'a, T> =
    Pin<Box<dyn Future<Output = std::io::Result<T>> + Send + 'a>>;

/// Cross-process home for one auth.json document per ChatGPT login.
///
/// Documents are stored exactly as auth.json is written, so a host can restore a pod by
/// writing the stored value to `$CODEX_HOME/auth.json` before starting Codex.
pub trait SharedChatgptAuthStore: Send + Sync {
    /// Returns the shared auth.json document for this login, if one exists.
    fn load<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
    ) -> SharedChatgptAuthFuture<'a, Option<String>>;

    /// Replaces the shared auth.json document for this login.
    fn save<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
        auth_json: &'a str,
    ) -> SharedChatgptAuthFuture<'a, ()>;

    /// Takes the login's refresh lock for `owner` unless another owner holds it.
    fn try_lock<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
        owner: &'a str,
        ttl: Duration,
    ) -> SharedChatgptAuthFuture<'a, bool>;

    /// Releases the refresh lock if `owner` still holds it.
    fn unlock<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
        owner: &'a str,
    ) -> SharedChatgptAuthFuture<'a, ()>;

    /// Deletes the shared copy and records that the login `login_owner_id` was signed out,
    /// in one step.
    fn remove_for_logout<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
        login_owner_id: &'a str,
    ) -> SharedChatgptAuthFuture<'a, ()>;

    /// Returns the `login_owner_id` of the login last signed out for this identity, if any.
    fn signed_out_login<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
    ) -> SharedChatgptAuthFuture<'a, Option<String>>;
}

/// Stable key for one ChatGPT login: the workspace and the user inside it.
///
/// Both ids survive token refreshes. Email is not used because it can change and the same
/// email can sign in to several workspaces, each with its own tokens.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SharedChatgptAuthIdentity {
    pub account_id: String,
    pub user_id: String,
}

impl SharedChatgptAuthIdentity {
    pub fn from_tokens(tokens: &TokenData) -> Option<Self> {
        let account_id = tokens
            .account_id
            .clone()
            .or_else(|| tokens.id_token.chatgpt_account_id.clone())?;
        let user_id = tokens.id_token.chatgpt_user_id.clone()?;
        if account_id.trim().is_empty() || user_id.trim().is_empty() {
            return None;
        }
        Some(Self {
            account_id,
            user_id,
        })
    }

    /// Identity of an auth.json document, when it holds a managed ChatGPT login.
    pub fn from_auth_dot_json(auth: &AuthDotJson) -> Option<Self> {
        if auth.resolved_mode() != AuthMode::Chatgpt {
            return None;
        }
        auth.tokens.as_ref().and_then(Self::from_tokens)
    }
}

/// Where the shared copy stands relative to this process's copy.
enum SharedCopy {
    Missing,
    /// Same refresh token; the document may still differ (for example a newer access token).
    Same(AuthDotJson),
    /// Another process refreshed or signed in more recently.
    Newer(AuthDotJson),
    /// This process holds the newer credentials (an earlier publish did not land).
    Older,
}

/// What checking the shared store did to this process's login.
pub(super) enum SharedReconcile {
    /// Nothing to take from the shared store.
    Unchanged,
    /// A newer shared copy replaced the local login.
    Adopted,
    /// The login was signed out on another machine; it was removed here too.
    SignedOutElsewhere,
}

/// Everything needed to sync one managed ChatGPT login.
pub(super) struct SharedChatgptContext {
    store: Arc<dyn SharedChatgptAuthStore>,
    identity: SharedChatgptAuthIdentity,
    local: AuthDotJson,
}

impl AuthManager {
    /// Installs, or removes with `None`, the cross-process store for managed ChatGPT logins.
    pub fn set_shared_chatgpt_auth_store(&self, store: Option<Arc<dyn SharedChatgptAuthStore>>) {
        if let Ok(mut guard) = self.shared_chatgpt_auth_store.write() {
            *guard = store;
        }
    }

    /// Publishes the current managed ChatGPT login to the shared store.
    ///
    /// Returns `Ok(false)` when no store is installed or the current login is not a managed
    /// ChatGPT login. A newer shared copy is left in place.
    pub async fn publish_chatgpt_auth_to_shared_store(&self) -> std::io::Result<bool> {
        let auth = self.auth_cached();
        let Some(context) = self.shared_chatgpt_context(auth.as_ref()) else {
            return Ok(false);
        };
        let SharedChatgptContext {
            store,
            identity,
            local,
        } = context;
        let owner = generate_state();
        let deadline = TokioInstant::now() + SHARED_REFRESH_LOCK_WAIT;
        while !store
            .try_lock(&identity, &owner, SHARED_REFRESH_LOCK_TTL)
            .await?
        {
            if TokioInstant::now() >= deadline {
                return Err(std::io::Error::other(
                    "timed out waiting for the shared ChatGPT login lock",
                ));
            }
            tokio::time::sleep(SHARED_REFRESH_LOCK_POLL).await;
        }
        let result = publish_unless_newer(store.as_ref(), &identity, &local).await;
        release_shared_lock(store.as_ref(), &identity, &owner).await;
        result.map(|()| true)
    }

    /// Checks the shared store once: adopts a newer copy, or signs out here if this login was
    /// signed out on another machine. Never calls OpenAI.
    pub async fn sync_shared_chatgpt_login(&self) -> Result<(), RefreshTokenError> {
        let _refresh_guard = self.refresh_lock.acquire().await.map_err(|_| {
            RefreshTokenError::Transient(std::io::Error::other(
                "Account refresh coordination is unavailable.",
            ))
        })?;
        let auth = self.auth_cached();
        let (Some(context), Some(CodexAuth::Chatgpt(chatgpt_auth))) =
            (self.shared_chatgpt_context(auth.as_ref()), auth.as_ref())
        else {
            return Ok(());
        };
        self.reconcile_with_shared_copy(&context, chatgpt_auth)
            .await
            .map(|_| ())
    }

    /// Checks the shared store once a minute, so a process that is not refreshing still
    /// notices a sign-out on another machine. Stops when the manager is dropped.
    pub fn start_shared_chatgpt_login_watch(self: &Arc<Self>) {
        let manager = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut ticks = tokio::time::interval(SHARED_LOGIN_WATCH_INTERVAL);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticks.tick().await;
            loop {
                ticks.tick().await;
                let Some(manager) = manager.upgrade() else {
                    return;
                };
                if let Err(err) = manager.sync_shared_chatgpt_login().await {
                    tracing::debug!("shared ChatGPT login check failed: {err}");
                }
            }
        });
    }

    /// Removes the shared copy of the current login before it is logged out, leaving a
    /// signed-out marker for other processes. Fails, without changing anything, if the store
    /// cannot be updated: otherwise other processes would keep a login that is about to be revoked.
    pub(super) async fn remove_shared_chatgpt_login_for_logout(&self) -> std::io::Result<()> {
        let auth = self.auth_cached();
        let Some(SharedChatgptContext {
            store,
            identity,
            local,
        }) = self.shared_chatgpt_context(auth.as_ref())
        else {
            return Ok(());
        };
        let login_owner_id = local
            .tokens
            .as_ref()
            .and_then(|tokens| tokens.login_owner_id.clone())
            .unwrap_or_default();
        let owner = generate_state();
        let deadline = TokioInstant::now() + SHARED_REFRESH_LOCK_WAIT;
        while !store
            .try_lock(&identity, &owner, SHARED_REFRESH_LOCK_TTL)
            .await?
        {
            if TokioInstant::now() >= deadline {
                return Err(std::io::Error::other(
                    "timed out waiting for the shared ChatGPT login lock",
                ));
            }
            tokio::time::sleep(SHARED_REFRESH_LOCK_POLL).await;
        }
        let result = store.remove_for_logout(&identity, &login_owner_id).await;
        release_shared_lock(store.as_ref(), &identity, &owner).await;
        result
    }

    /// Returns the store and identity when `auth` is a managed ChatGPT login that can be shared.
    pub(super) fn shared_chatgpt_context(
        &self,
        auth: Option<&CodexAuth>,
    ) -> Option<SharedChatgptContext> {
        if self.has_external_auth() {
            return None;
        }
        let Some(CodexAuth::Chatgpt(chatgpt_auth)) = auth else {
            return None;
        };
        let store = self
            .shared_chatgpt_auth_store
            .read()
            .ok()
            .and_then(|guard| guard.clone())?;
        let local = chatgpt_auth.current_auth_json()?;
        let Some(identity) = SharedChatgptAuthIdentity::from_auth_dot_json(&local) else {
            warn!(
                "ChatGPT login has no account id or user id; it cannot be shared and refreshes locally"
            );
            return None;
        };
        Some(SharedChatgptContext {
            store,
            identity,
            local,
        })
    }

    /// Brings the local login in line with the shared store: adopts a newer shared copy, or
    /// signs out here when the login was signed out on another machine.
    pub(super) async fn reconcile_with_shared_copy(
        &self,
        context: &SharedChatgptContext,
        chatgpt_auth: &ChatgptAuth,
    ) -> Result<SharedReconcile, RefreshTokenError> {
        let shared = load_shared_copy(context.store.as_ref(), &context.identity, &context.local)
            .await
            .map_err(shared_store_error)?;
        match shared {
            SharedCopy::Newer(shared) => {
                self.write_shared_copy_locally(chatgpt_auth.storage(), &context.identity, shared)
                    .await?;
                self.reload().await;
                info!("Adopted ChatGPT credentials refreshed by another process");
                Ok(SharedReconcile::Adopted)
            }
            SharedCopy::Missing => {
                let signed_out = context
                    .store
                    .signed_out_login(&context.identity)
                    .await
                    .map_err(shared_store_error)?;
                let local_owner = context
                    .local
                    .tokens
                    .as_ref()
                    .and_then(|tokens| tokens.login_owner_id.as_deref());
                // Logins from older builds have no owner id; any sign-out of the account covers them.
                let this_login_signed_out = signed_out.as_deref().is_some_and(|signed_out| {
                    local_owner.is_none_or(|local_owner| local_owner == signed_out)
                });
                if !this_login_signed_out {
                    return Ok(SharedReconcile::Unchanged);
                }
                // The tokens were already revoked by the machine that logged out.
                self.logout().await.map_err(RefreshTokenError::Transient)?;
                info!("ChatGPT login was signed out on another machine; signed out here too");
                Ok(SharedReconcile::SignedOutElsewhere)
            }
            SharedCopy::Same(_) | SharedCopy::Older => Ok(SharedReconcile::Unchanged),
        }
    }

    /// Refreshes a managed ChatGPT login while holding the shared refresh lock, then publishes it.
    pub(super) async fn refresh_chatgpt_with_shared_store(
        &self,
        context: SharedChatgptContext,
        chatgpt_auth: &ChatgptAuth,
        token_data: TokenData,
        reason: RefreshReason,
    ) -> Result<(), RefreshTokenError> {
        let owner = generate_state();
        let deadline = TokioInstant::now() + SHARED_REFRESH_LOCK_WAIT;
        loop {
            if context
                .store
                .try_lock(&context.identity, &owner, SHARED_REFRESH_LOCK_TTL)
                .await
                .map_err(shared_store_error)?
            {
                break;
            }
            // Another process is refreshing this login; use its result once it is published.
            match self
                .reconcile_with_shared_copy(&context, chatgpt_auth)
                .await?
            {
                SharedReconcile::Adopted => return Ok(()),
                SharedReconcile::SignedOutElsewhere => return Err(signed_out_elsewhere_error()),
                SharedReconcile::Unchanged => {}
            }
            if TokioInstant::now() >= deadline {
                return Err(RefreshTokenError::Transient(std::io::Error::other(
                    "timed out waiting for another process to refresh the shared ChatGPT login",
                )));
            }
            tokio::time::sleep(SHARED_REFRESH_LOCK_POLL).await;
        }

        let result = async {
            // The previous lock holder may have published, or signed out, just before releasing.
            match self
                .reconcile_with_shared_copy(&context, chatgpt_auth)
                .await?
            {
                SharedReconcile::Adopted => return Ok(()),
                SharedReconcile::SignedOutElsewhere => return Err(signed_out_elsewhere_error()),
                SharedReconcile::Unchanged => {}
            }
            Box::pin(self.refresh_and_persist_chatgpt_token(chatgpt_auth, token_data, reason))
                .await?;
            self.publish_refreshed_chatgpt_auth(&context).await;
            Ok(())
        }
        .await;
        release_shared_lock(context.store.as_ref(), &context.identity, &owner).await;
        result
    }

    /// Publishes freshly refreshed credentials while the refresh lock is held.
    async fn publish_refreshed_chatgpt_auth(&self, context: &SharedChatgptContext) {
        let Some(CodexAuth::Chatgpt(chatgpt_auth)) = self.auth_cached() else {
            return;
        };
        let Some(refreshed) = chatgpt_auth.current_auth_json() else {
            return;
        };
        if SharedChatgptAuthIdentity::from_auth_dot_json(&refreshed).as_ref()
            != Some(&context.identity)
        {
            return;
        }
        let mut attempt = 1;
        loop {
            match save_shared_copy(context.store.as_ref(), &context.identity, &refreshed).await {
                Ok(()) => return,
                Err(err) if attempt < SHARED_PUBLISH_ATTEMPTS => {
                    warn!(
                        "failed to publish refreshed ChatGPT credentials (attempt {attempt}): {err}"
                    );
                    tokio::time::sleep(SHARED_PUBLISH_RETRY_DELAY * attempt).await;
                    attempt += 1;
                }
                Err(err) => {
                    error!(
                        "failed to publish refreshed ChatGPT credentials; retrying in the background: {err}"
                    );
                    tokio::spawn(retry_shared_publish(
                        Arc::clone(&context.store),
                        context.identity.clone(),
                        refreshed,
                    ));
                    return;
                }
            }
        }
    }

    /// Writes a newer shared copy to local storage without overwriting a different login.
    async fn write_shared_copy_locally(
        &self,
        storage: &Arc<dyn AuthStorageBackend>,
        identity: &SharedChatgptAuthIdentity,
        shared: AuthDotJson,
    ) -> Result<(), RefreshTokenError> {
        let storage = Arc::clone(storage);
        let identity = identity.clone();
        let originator = codex_otel::auth_storage::AuthStorageOriginator::current();
        tokio::task::spawn_blocking(move || {
            originator.sync_scope(|| {
                let _commit = storage.lock_for_write()?;
                if let Some(current) = storage.load()? {
                    if SharedChatgptAuthIdentity::from_auth_dot_json(&current).as_ref()
                        != Some(&identity)
                    {
                        return Err(std::io::Error::other(
                            "Account credentials changed during refresh.",
                        ));
                    }
                    // Another process on this disk may already hold the same or newer tokens.
                    if current == shared || current.last_refresh > shared.last_refresh {
                        return Ok(());
                    }
                }
                storage.save(&shared)
            })
        })
        .await
        .map_err(|_| {
            RefreshTokenError::Transient(std::io::Error::other(
                "shared credential write task failed",
            ))
        })?
        .map_err(RefreshTokenError::Transient)
    }
}

pub(super) fn signed_out_elsewhere_error() -> RefreshTokenError {
    RefreshTokenError::Permanent(RefreshTokenFailedError::new(
        RefreshTokenFailedReason::Revoked,
        SIGNED_OUT_ELSEWHERE_MESSAGE.to_string(),
    ))
}

fn shared_store_error(err: std::io::Error) -> RefreshTokenError {
    RefreshTokenError::Transient(std::io::Error::other(format!(
        "shared ChatGPT login store is unavailable, so the token was not refreshed: {err}"
    )))
}

async fn load_shared_copy(
    store: &dyn SharedChatgptAuthStore,
    identity: &SharedChatgptAuthIdentity,
    local: &AuthDotJson,
) -> std::io::Result<SharedCopy> {
    let Some(raw) = store.load(identity).await? else {
        return Ok(SharedCopy::Missing);
    };
    let shared: AuthDotJson = serde_json::from_str(&raw).map_err(|err| {
        std::io::Error::other(format!(
            "shared ChatGPT login is not valid auth.json: {err}"
        ))
    })?;
    if SharedChatgptAuthIdentity::from_auth_dot_json(&shared).as_ref() != Some(identity) {
        return Err(std::io::Error::other(
            "shared ChatGPT login belongs to a different account",
        ));
    }
    let refresh_token = |auth: &AuthDotJson| {
        auth.tokens
            .as_ref()
            .map(|tokens| tokens.refresh_token.clone())
    };
    if refresh_token(&shared) == refresh_token(local) {
        return Ok(SharedCopy::Same(shared));
    }
    if shared.last_refresh > local.last_refresh {
        Ok(SharedCopy::Newer(shared))
    } else {
        Ok(SharedCopy::Older)
    }
}

async fn save_shared_copy(
    store: &dyn SharedChatgptAuthStore,
    identity: &SharedChatgptAuthIdentity,
    auth: &AuthDotJson,
) -> std::io::Result<()> {
    // Same formatting as auth.json, so the stored value can be written to disk as is.
    let auth_json = serde_json::to_string_pretty(auth)?;
    store.save(identity, &auth_json).await
}

/// Saves `local` unless the shared copy is newer or already identical.
async fn publish_unless_newer(
    store: &dyn SharedChatgptAuthStore,
    identity: &SharedChatgptAuthIdentity,
    local: &AuthDotJson,
) -> std::io::Result<()> {
    match load_shared_copy(store, identity, local).await? {
        SharedCopy::Same(shared) if &shared == local => Ok(()),
        SharedCopy::Newer(_) => {
            warn!("shared ChatGPT login is newer than this process's copy; leaving it in place");
            Ok(())
        }
        SharedCopy::Missing | SharedCopy::Same(_) | SharedCopy::Older => {
            save_shared_copy(store, identity, local).await
        }
    }
}

async fn release_shared_lock(
    store: &dyn SharedChatgptAuthStore,
    identity: &SharedChatgptAuthIdentity,
    owner: &str,
) {
    if let Err(err) = store.unlock(identity, owner).await {
        warn!("failed to release the shared ChatGPT login lock; it expires on its own: {err}");
    }
}

/// Keeps publishing refreshed credentials until the store accepts them or a newer copy appears.
async fn retry_shared_publish(
    store: Arc<dyn SharedChatgptAuthStore>,
    identity: SharedChatgptAuthIdentity,
    refreshed: AuthDotJson,
) {
    let deadline = TokioInstant::now() + SHARED_PUBLISH_BACKGROUND_LIMIT;
    while TokioInstant::now() < deadline {
        tokio::time::sleep(SHARED_PUBLISH_BACKGROUND_INTERVAL).await;
        let owner = generate_state();
        match store
            .try_lock(&identity, &owner, SHARED_REFRESH_LOCK_TTL)
            .await
        {
            Ok(true) => {
                let result = publish_unless_newer(store.as_ref(), &identity, &refreshed).await;
                release_shared_lock(store.as_ref(), &identity, &owner).await;
                match result {
                    Ok(()) => {
                        info!(
                            "published refreshed ChatGPT credentials after the shared store recovered"
                        );
                        return;
                    }
                    Err(err) => {
                        warn!("still unable to publish refreshed ChatGPT credentials: {err}")
                    }
                }
            }
            // Another process holds the lock; check again on the next tick.
            Ok(false) => {}
            Err(err) => warn!("still unable to reach the shared ChatGPT login store: {err}"),
        }
    }
    error!(
        "gave up publishing refreshed ChatGPT credentials; other processes using this login may need to sign in again"
    );
}
