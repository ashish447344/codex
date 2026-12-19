//! Refreshes of a managed ChatGPT login shared through a cross-process store.

use anyhow::Context;
use anyhow::Result;
use base64::Engine;
use chrono::Duration;
use chrono::Utc;
use codex_config::types::AuthCredentialsStoreMode;
use codex_login::AuthDotJson;
use codex_login::AuthKeyringBackendKind;
use codex_login::AuthManager;
use codex_login::REFRESH_TOKEN_URL_OVERRIDE_ENV_VAR;
use codex_login::REVOKE_TOKEN_URL_OVERRIDE_ENV_VAR;
use codex_login::RefreshTokenError;
use codex_login::SharedChatgptAuthFuture;
use codex_login::SharedChatgptAuthIdentity;
use codex_login::SharedChatgptAuthStore;
use codex_login::load_auth_dot_json;
use codex_login::save_auth;
use codex_login::token_data::TokenData;
use codex_login::token_data::parse_chatgpt_jwt_claims;
use codex_protocol::auth::AuthMode;
use core_test_support::skip_if_no_network;
use pretty_assertions::assert_eq;
use serde_json::json;
use std::collections::HashMap;
use std::ffi::OsString;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration as StdDuration;
use tempfile::TempDir;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::method;
use wiremock::matchers::path;

const ACCOUNT_ID: &str = "acc-123";
const USER_ID: &str = "user-abc";

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn refresh_adopts_newer_shared_login_without_calling_openai() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 0).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    ctx.write_local(&auth(
        "access-old",
        "refresh-old",
        Utc::now() - Duration::days(2),
    ))
    .await?;
    let shared = auth("access-new", "refresh-new", Utc::now() - Duration::hours(1));
    ctx.store.put(&shared)?;

    ctx.auth_manager.refresh_token().await?;

    assert_eq!(ctx.local_refresh_token()?, "refresh-new");
    assert_eq!(ctx.cached_refresh_token().await?, "refresh-new");
    assert_eq!(ctx.store.lock_holder(), None);
    server.verify().await;
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn refresh_publishes_new_tokens_while_holding_the_shared_lock() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 1).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    let local = auth("access-old", "refresh-old", Utc::now() - Duration::days(2));
    ctx.write_local(&local).await?;
    ctx.store.put(&local)?;

    ctx.auth_manager.refresh_token().await?;

    assert_eq!(ctx.local_refresh_token()?, "refresh-from-openai");
    let shared = ctx.store.get()?.context("shared login should exist")?;
    assert_eq!(
        shared.tokens.context("shared tokens")?.refresh_token,
        "refresh-from-openai"
    );
    assert_eq!(ctx.store.lock_holder(), None);
    assert_eq!(
        ctx.store.operations(),
        vec!["load", "lock", "load", "save", "unlock"]
    );
    server.verify().await;
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn refresh_seeds_an_empty_store() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 1).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    ctx.write_local(&auth(
        "access-old",
        "refresh-old",
        Utc::now() - Duration::days(2),
    ))
    .await?;

    ctx.auth_manager.refresh_token().await?;

    let shared = ctx.store.get()?.context("shared login should exist")?;
    assert_eq!(
        shared.tokens.context("shared tokens")?.refresh_token,
        "refresh-from-openai"
    );
    server.verify().await;
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn refresh_fails_without_calling_openai_when_the_store_is_unreachable() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 0).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    ctx.write_local(&auth(
        "access-old",
        "refresh-old",
        Utc::now() - Duration::days(2),
    ))
    .await?;
    ctx.store.set_unreachable(true);

    let result = ctx.auth_manager.refresh_token().await;

    assert!(
        matches!(result, Err(RefreshTokenError::Transient(_))),
        "{result:?}"
    );
    assert_eq!(ctx.local_refresh_token()?, "refresh-old");
    server.verify().await;
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn refresh_waits_for_the_lock_holder_and_adopts_its_tokens() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 0).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    let local = auth("access-old", "refresh-old", Utc::now() - Duration::days(2));
    ctx.write_local(&local).await?;
    ctx.store.put(&local)?;
    ctx.store.hold_lock("other-process");

    let store = Arc::clone(&ctx.store);
    let other_process = tokio::spawn(async move {
        tokio::time::sleep(StdDuration::from_millis(400)).await;
        store
            .put(&auth("access-other", "refresh-other", Utc::now()))
            .expect("other process publishes");
        store.release_lock("other-process");
    });

    ctx.auth_manager.refresh_token().await?;
    other_process.await?;

    assert_eq!(ctx.local_refresh_token()?, "refresh-other");
    assert_eq!(ctx.cached_refresh_token().await?, "refresh-other");
    server.verify().await;
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn publish_after_login_writes_the_local_login() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 0).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    let login = auth("access-login", "refresh-login", Utc::now());
    ctx.write_local(&login).await?;

    let published = ctx
        .auth_manager
        .publish_chatgpt_auth_to_shared_store()
        .await?;

    assert!(published);
    assert_eq!(ctx.store.get()?, Some(login));
    assert_eq!(ctx.store.lock_holder(), None);
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn publish_is_skipped_without_a_store() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 0).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    ctx.auth_manager.set_shared_chatgpt_auth_store(None);
    ctx.write_local(&auth("access-login", "refresh-login", Utc::now()))
        .await?;

    let published = ctx
        .auth_manager
        .publish_chatgpt_auth_to_shared_store()
        .await?;

    assert!(!published);
    assert_eq!(ctx.store.get()?, None);
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_processes_refreshing_together_call_openai_once() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 1).await;
    let pod_a = SharedAuthTestContext::new(&server).await?;
    let pod_b = SharedAuthTestContext::with_store(&server, Arc::clone(&pod_a.store)).await?;
    let login = auth("access-old", "refresh-old", Utc::now() - Duration::days(2));
    pod_a.write_local(&login).await?;
    pod_b.write_local(&login).await?;
    pod_a.store.put(&login)?;

    let (result_a, result_b) = tokio::join!(
        pod_a.auth_manager.refresh_token(),
        pod_b.auth_manager.refresh_token()
    );
    result_a?;
    result_b?;

    assert_eq!(pod_a.local_refresh_token()?, "refresh-from-openai");
    assert_eq!(pod_b.local_refresh_token()?, "refresh-from-openai");
    assert_eq!(pod_a.store.lock_holder(), None);
    server.verify().await;
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn logout_removes_the_shared_copy_and_marks_the_login_signed_out() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 0).await;
    mount_revoke(&server, /*calls*/ 1).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    let login = auth("access-login", "refresh-login", Utc::now());
    ctx.write_local(&login).await?;
    ctx.store.put(&login)?;

    ctx.auth_manager.logout_with_revoke().await?;

    assert_eq!(ctx.store.get()?, None);
    assert_eq!(ctx.store.signed_out(), Some("login-owner".to_string()));
    assert!(!ctx.local_exists());
    assert!(ctx.auth_manager.auth_cached().is_none());
    assert_eq!(ctx.store.lock_holder(), None);
    server.verify().await;
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn logout_fails_without_revoking_when_the_store_is_unreachable() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 0).await;
    mount_revoke(&server, /*calls*/ 0).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    ctx.write_local(&auth("access-login", "refresh-login", Utc::now()))
        .await?;
    ctx.store.set_unreachable(true);

    let result = ctx.auth_manager.logout_with_revoke().await;

    assert!(result.is_err());
    assert!(ctx.local_exists());
    assert!(ctx.auth_manager.auth_cached().is_some());
    server.verify().await;
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn another_process_signs_out_when_the_login_is_signed_out_elsewhere() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 0).await;
    mount_revoke(&server, /*calls*/ 1).await;
    let pod_a = SharedAuthTestContext::new(&server).await?;
    let pod_b = SharedAuthTestContext::with_store(&server, Arc::clone(&pod_a.store)).await?;
    let login = auth("access-login", "refresh-login", Utc::now());
    pod_a.write_local(&login).await?;
    pod_b.write_local(&login).await?;
    pod_a.store.put(&login)?;

    pod_a.auth_manager.logout_with_revoke().await?;
    pod_b.auth_manager.sync_shared_chatgpt_login().await?;

    assert!(!pod_b.local_exists());
    assert!(pod_b.auth_manager.auth_cached().is_none());
    server.verify().await;
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn refresh_after_a_sign_out_elsewhere_fails_without_calling_openai() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 0).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    ctx.write_local(&auth(
        "access-old",
        "refresh-old",
        Utc::now() - Duration::days(2),
    ))
    .await?;
    ctx.store.mark_signed_out("login-owner");

    let result = ctx.auth_manager.refresh_token().await;

    assert!(
        matches!(result, Err(RefreshTokenError::Permanent(_))),
        "{result:?}"
    );
    assert!(!ctx.local_exists());
    assert!(ctx.auth_manager.auth_cached().is_none());
    server.verify().await;
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn an_earlier_sign_out_does_not_affect_a_newer_login() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 1).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    ctx.write_local(&auth(
        "access-old",
        "refresh-old",
        Utc::now() - Duration::days(2),
    ))
    .await?;
    ctx.store.mark_signed_out("an-earlier-login");

    ctx.auth_manager.refresh_token().await?;

    assert_eq!(ctx.local_refresh_token()?, "refresh-from-openai");
    assert!(ctx.store.get()?.is_some());
    server.verify().await;
    Ok(())
}

#[serial_test::serial(auth_env)]
#[tokio::test]
async fn periodic_check_adopts_a_newer_shared_copy() -> Result<()> {
    skip_if_no_network!(Ok(()));

    let server = token_server_expecting(/*calls*/ 0).await;
    let ctx = SharedAuthTestContext::new(&server).await?;
    ctx.write_local(&auth(
        "access-old",
        "refresh-old",
        Utc::now() - Duration::days(2),
    ))
    .await?;
    ctx.store.put(&auth(
        "access-new",
        "refresh-new",
        Utc::now() - Duration::hours(1),
    ))?;

    ctx.auth_manager.sync_shared_chatgpt_login().await?;

    assert_eq!(ctx.local_refresh_token()?, "refresh-new");
    server.verify().await;
    Ok(())
}

async fn mount_revoke(server: &MockServer, calls: u64) {
    Mock::given(method("POST"))
        .and(path("/oauth/revoke"))
        .respond_with(ResponseTemplate::new(200))
        .expect(calls)
        .mount(server)
        .await;
}

async fn token_server_expecting(calls: u64) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/oauth/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "access_token": "access-from-openai",
            "refresh_token": "refresh-from-openai"
        })))
        .expect(calls)
        .mount(&server)
        .await;
    server
}

fn identity() -> SharedChatgptAuthIdentity {
    SharedChatgptAuthIdentity {
        account_id: ACCOUNT_ID.to_string(),
        user_id: USER_ID.to_string(),
    }
}

fn auth(
    access_token: &str,
    refresh_token: &str,
    last_refresh: chrono::DateTime<Utc>,
) -> AuthDotJson {
    let id_token = jwt(json!({
        "sub": USER_ID,
        "email": "you@example.com",
        "https://api.openai.com/auth": {
            "chatgpt_user_id": USER_ID,
            "chatgpt_account_id": ACCOUNT_ID,
        },
    }));
    AuthDotJson {
        auth_mode: Some(AuthMode::Chatgpt),
        openai_api_key: None,
        tokens: Some(TokenData {
            id_token: parse_chatgpt_jwt_claims(&id_token).expect("id token parses"),
            access_token: access_token.to_string(),
            refresh_token: refresh_token.to_string(),
            oauth_provenance: None,
            login_owner_id: Some("login-owner".to_string()),
            account_id: Some(ACCOUNT_ID.to_string()),
        }),
        last_refresh: Some(last_refresh),
        agent_identity: None,
        personal_access_token: None,
        bedrock_api_key: None,
        bedrock_access_keys: None,
    }
}

fn jwt(payload: serde_json::Value) -> String {
    let encode = |value: &serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(value).expect("JSON serializes"))
    };
    let header = encode(&json!({ "alg": "none", "typ": "JWT" }));
    let signature = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"sig");
    format!("{header}.{}.{signature}", encode(&payload))
}

/// In-memory stand-in for Redis that records operations and can simulate an outage.
#[derive(Default)]
struct FakeStore {
    state: Mutex<FakeState>,
}

#[derive(Default)]
struct FakeState {
    documents: HashMap<SharedChatgptAuthIdentity, String>,
    lock_holder: Option<String>,
    signed_out: HashMap<SharedChatgptAuthIdentity, String>,
    operations: Vec<&'static str>,
    unreachable: bool,
}

impl FakeStore {
    fn with_state<T>(&self, action: impl FnOnce(&mut FakeState) -> T) -> T {
        let mut state = self.state.lock().expect("fake store lock");
        action(&mut state)
    }

    fn put(&self, auth: &AuthDotJson) -> Result<()> {
        let document = serde_json::to_string_pretty(auth)?;
        self.with_state(|state| state.documents.insert(identity(), document));
        Ok(())
    }

    fn get(&self) -> Result<Option<AuthDotJson>> {
        let document = self.with_state(|state| state.documents.get(&identity()).cloned());
        Ok(document.map(|raw| serde_json::from_str(&raw)).transpose()?)
    }

    fn hold_lock(&self, owner: &str) {
        self.with_state(|state| state.lock_holder = Some(owner.to_string()));
    }

    fn release_lock(&self, owner: &str) {
        self.with_state(|state| {
            if state.lock_holder.as_deref() == Some(owner) {
                state.lock_holder = None;
            }
        });
    }

    fn mark_signed_out(&self, login_owner_id: &str) {
        self.with_state(|state| {
            state
                .signed_out
                .insert(identity(), login_owner_id.to_string())
        });
    }

    fn signed_out(&self) -> Option<String> {
        self.with_state(|state| state.signed_out.get(&identity()).cloned())
    }

    fn lock_holder(&self) -> Option<String> {
        self.with_state(|state| state.lock_holder.clone())
    }

    fn set_unreachable(&self, unreachable: bool) {
        self.with_state(|state| state.unreachable = unreachable);
    }

    fn operations(&self) -> Vec<&'static str> {
        self.with_state(|state| state.operations.clone())
    }

    fn record(&self, operation: &'static str) -> std::io::Result<()> {
        self.with_state(|state| {
            if state.unreachable {
                return Err(std::io::Error::other("store is unreachable"));
            }
            state.operations.push(operation);
            Ok(())
        })
    }
}

impl SharedChatgptAuthStore for FakeStore {
    fn load<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
    ) -> SharedChatgptAuthFuture<'a, Option<String>> {
        Box::pin(async move {
            self.record("load")?;
            Ok(self.with_state(|state| state.documents.get(identity).cloned()))
        })
    }

    fn save<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
        auth_json: &'a str,
    ) -> SharedChatgptAuthFuture<'a, ()> {
        Box::pin(async move {
            self.record("save")?;
            self.with_state(|state| {
                state
                    .documents
                    .insert(identity.clone(), auth_json.to_string())
            });
            Ok(())
        })
    }

    fn try_lock<'a>(
        &'a self,
        _identity: &'a SharedChatgptAuthIdentity,
        owner: &'a str,
        _ttl: StdDuration,
    ) -> SharedChatgptAuthFuture<'a, bool> {
        Box::pin(async move {
            if self.with_state(|state| state.unreachable) {
                return Err(std::io::Error::other("store is unreachable"));
            }
            Ok(self.with_state(|state| {
                if state.lock_holder.is_some() {
                    return false;
                }
                state.lock_holder = Some(owner.to_string());
                state.operations.push("lock");
                true
            }))
        })
    }

    fn unlock<'a>(
        &'a self,
        _identity: &'a SharedChatgptAuthIdentity,
        owner: &'a str,
    ) -> SharedChatgptAuthFuture<'a, ()> {
        Box::pin(async move {
            self.record("unlock")?;
            self.release_lock(owner);
            Ok(())
        })
    }

    fn remove_for_logout<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
        login_owner_id: &'a str,
    ) -> SharedChatgptAuthFuture<'a, ()> {
        Box::pin(async move {
            self.record("remove")?;
            self.with_state(|state| {
                state.documents.remove(identity);
                state
                    .signed_out
                    .insert(identity.clone(), login_owner_id.to_string());
            });
            Ok(())
        })
    }

    fn signed_out_login<'a>(
        &'a self,
        identity: &'a SharedChatgptAuthIdentity,
    ) -> SharedChatgptAuthFuture<'a, Option<String>> {
        Box::pin(async move {
            self.record("signed_out")?;
            Ok(self.with_state(|state| state.signed_out.get(identity).cloned()))
        })
    }
}

struct SharedAuthTestContext {
    codex_home: TempDir,
    auth_manager: Arc<AuthManager>,
    store: Arc<FakeStore>,
    _env_guards: [EnvGuard; 2],
}

impl SharedAuthTestContext {
    async fn new(server: &MockServer) -> Result<Self> {
        Self::with_store(server, Arc::new(FakeStore::default())).await
    }

    /// A second process: its own CODEX_HOME, sharing `store` with the first.
    async fn with_store(server: &MockServer, store: Arc<FakeStore>) -> Result<Self> {
        let codex_home = TempDir::new()?;
        let env_guards = [
            EnvGuard::set(
                REFRESH_TOKEN_URL_OVERRIDE_ENV_VAR,
                format!("{}/oauth/token", server.uri()),
            ),
            EnvGuard::set(
                REVOKE_TOKEN_URL_OVERRIDE_ENV_VAR,
                format!("{}/oauth/revoke", server.uri()),
            ),
        ];
        let auth_manager = AuthManager::shared(
            codex_home.path().to_path_buf(),
            /*enable_codex_api_key_env*/ false,
            AuthCredentialsStoreMode::File,
            /*forced_chatgpt_workspace_id*/ None,
            /*chatgpt_base_url*/ None,
            AuthKeyringBackendKind::default(),
            codex_login::test_support::transport_default_auth_route_config(),
        )
        .await;
        auth_manager.set_shared_chatgpt_auth_store(Some(
            Arc::clone(&store) as Arc<dyn SharedChatgptAuthStore>
        ));
        Ok(Self {
            codex_home,
            auth_manager,
            store,
            _env_guards: env_guards,
        })
    }

    async fn write_local(&self, auth: &AuthDotJson) -> Result<()> {
        save_auth(
            self.codex_home.path(),
            auth,
            AuthCredentialsStoreMode::File,
            AuthKeyringBackendKind::default(),
        )?;
        self.auth_manager.reload().await;
        Ok(())
    }

    fn local_exists(&self) -> bool {
        self.codex_home.path().join("auth.json").exists()
    }

    fn local_refresh_token(&self) -> Result<String> {
        let auth = load_auth_dot_json(
            self.codex_home.path(),
            AuthCredentialsStoreMode::File,
            AuthKeyringBackendKind::default(),
        )?
        .context("auth.json should exist")?;
        Ok(auth.tokens.context("local tokens")?.refresh_token)
    }

    async fn cached_refresh_token(&self) -> Result<String> {
        let auth = self
            .auth_manager
            .auth_cached()
            .context("auth should be cached")?;
        Ok(auth.get_token_data()?.refresh_token)
    }
}

struct EnvGuard {
    key: &'static str,
    original: Option<OsString>,
}

impl EnvGuard {
    fn set(key: &'static str, value: String) -> Self {
        let original = std::env::var_os(key);
        // SAFETY: these tests run serially (auth_env), so changing the environment is safe.
        unsafe {
            std::env::set_var(key, &value);
        }
        Self { key, original }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        // SAFETY: restores the variable before the next serialized test runs.
        unsafe {
            match &self.original {
                Some(value) => std::env::set_var(self.key, value),
                None => std::env::remove_var(self.key),
            }
        }
    }
}
