use super::*;
use pretty_assertions::assert_eq;

fn identity() -> SharedChatgptAuthIdentity {
    SharedChatgptAuthIdentity {
        account_id: "acc-123".to_string(),
        user_id: "user-abc".to_string(),
    }
}

#[test]
fn login_lock_and_sign_out_keys_use_separate_prefixes() {
    let store =
        RedisSharedChatgptAuthStore::new("redis://localhost:6379".to_string(), "codex".to_string());

    assert_eq!(
        store.auth_key(&identity()),
        "codex:chatgpt-auth:acc-123:user-abc"
    );
    assert_eq!(
        store.lock_key(&identity()),
        "codex:chatgpt-auth-lock:acc-123:user-abc"
    );
    assert_eq!(
        store.signed_out_key(&identity()),
        "codex:chatgpt-auth-signed-out:acc-123:user-abc"
    );
}

#[test]
fn debug_output_redacts_the_redis_url() {
    let store = RedisSharedChatgptAuthStore::new(
        "redis://:secret@redis:6379".to_string(),
        "codex".to_string(),
    );

    let debug = format!("{store:?}");

    assert!(!debug.contains("secret"), "{debug}");
}

#[tokio::test]
async fn unreachable_redis_fails_instead_of_hanging() {
    // Port 1 on localhost refuses connections, so every operation must fail fast.
    let store =
        RedisSharedChatgptAuthStore::new("redis://127.0.0.1:1".to_string(), "codex".to_string());

    let result = store.load(&identity()).await;

    assert!(result.is_err());
}
