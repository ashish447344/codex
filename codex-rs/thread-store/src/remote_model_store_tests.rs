use super::*;
use mongodb::bson::oid::ObjectId;
use pretty_assertions::assert_eq;
use serde_json::json;

#[test]
fn whole_number_doubles_become_integers() {
    let document = doc! {
        "model_provider": "openrouter",
        "model": "moonshotai/kimi-k3",
        "context_window": 262_144.0_f64,
        "effective_context_window_percent": 95_i32,
        "auto_compact_token_limit": 200_000_i64,
        "temperature_hint": 0.7_f64,
        "truncation_policy": { "mode": "tokens", "limit": 20_000.0_f64 },
        "supported_reasoning_levels": [
            { "effort": "high", "description": "Deep" }
        ],
        "support_verbosity": false,
        "default_verbosity": Bson::Null,
    };

    assert_eq!(
        document_to_json(document),
        json!({
            "model_provider": "openrouter",
            "model": "moonshotai/kimi-k3",
            "context_window": 262_144,
            "effective_context_window_percent": 95,
            "auto_compact_token_limit": 200_000,
            "temperature_hint": 0.7,
            "truncation_policy": { "mode": "tokens", "limit": 20_000 },
            "supported_reasoning_levels": [
                { "effort": "high", "description": "Deep" }
            ],
            "support_verbosity": false,
            "default_verbosity": null,
        })
    );
}

#[test]
fn non_json_values_use_relaxed_extended_json() {
    let id = ObjectId::parse_str("65a000000000000000000000").unwrap();
    let document = doc! { "_id": id, "huge": 1.0e300_f64, "not_a_number": f64::NAN };

    assert_eq!(
        document_to_json(document),
        json!({
            "_id": { "$oid": "65a000000000000000000000" },
            "huge": 1.0e300,
            "not_a_number": null,
        })
    );
}

#[test]
fn debug_output_redacts_the_connection_url() {
    let store = RemoteModelStore::new(
        "mongodb://user:secret@localhost:27017".to_string(),
        "codex".to_string(),
    );

    let debug = format!("{store:?}");

    assert!(!debug.contains("secret"));
    assert!(debug.contains("codex"));
}

/// Runs only when `CODEX_REMOTE_TEST_MONGO_URL` points at a disposable MongoDB, e.g. the local
/// setup in docs/remote-thread-store.md.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finds_documents_by_provider_and_model_and_caches_them() {
    let Some(url) = std::env::var("CODEX_REMOTE_TEST_MONGO_URL")
        .ok()
        .filter(|value| !value.is_empty())
    else {
        eprintln!("skipping: CODEX_REMOTE_TEST_MONGO_URL is not set");
        return;
    };
    let database = format!("codex_models_test_{}", uuid::Uuid::new_v4().simple());
    let client = Client::with_uri_str(&url).await.unwrap();
    let collection = client
        .database(&database)
        .collection::<Document>(MODELS_COLLECTION);
    collection
        .insert_many([
            doc! {
                "model_provider": "openrouter",
                "model": "vendor/model-a",
                "context_window": 262_144.0_f64,
            },
            doc! {
                "model_provider": "xai",
                "model": "vendor/model-a",
                "context_window": 1_000_000_i64,
            },
        ])
        .await
        .unwrap();
    let store = RemoteModelStore::new(url, database.clone());

    let found = store
        .find_model("openrouter", "vendor/model-a")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found["context_window"], json!(262_144));
    assert_eq!(found["model_provider"], json!("openrouter"));
    assert_eq!(
        store
            .find_model("openrouter", "vendor/model-b")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .find_model("xai", "vendor/model-a")
            .await
            .unwrap()
            .unwrap()["context_window"],
        json!(1_000_000)
    );

    // Within the cache TTL a document edit is not read again.
    collection
        .update_one(
            doc! { "model_provider": "openrouter", "model": "vendor/model-a" },
            doc! { "$set": { "context_window": 1 } },
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .find_model("openrouter", "vendor/model-a")
            .await
            .unwrap()
            .unwrap()["context_window"],
        json!(262_144)
    );

    // The lookup key is unique.
    assert!(
        collection
            .insert_one(doc! { "model_provider": "xai", "model": "vendor/model-a" })
            .await
            .is_err()
    );

    client.database(&database).drop().await.unwrap();
}
