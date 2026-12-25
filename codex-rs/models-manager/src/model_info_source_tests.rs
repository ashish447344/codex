use super::*;
use crate::manager::StaticModelsManager;
use codex_protocol::openai_models::ReasoningEffort;
use codex_protocol::openai_models::ReasoningEffortPreset;
use pretty_assertions::assert_eq;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Mutex;

#[derive(Debug, Default)]
struct FakeSource {
    entries: HashMap<(String, String), Result<Value, String>>,
    lookups: Mutex<Vec<(String, String)>>,
}

impl FakeSource {
    fn with_entry(model_provider: &str, model: &str, entry: Result<Value, String>) -> Self {
        Self {
            entries: HashMap::from([((model_provider.to_string(), model.to_string()), entry)]),
            lookups: Mutex::new(Vec::new()),
        }
    }
}

impl ModelInfoSource for FakeSource {
    fn find_model_info<'a>(
        &'a self,
        model_provider: &'a str,
        model: &'a str,
    ) -> ModelInfoSourceFuture<'a> {
        self.lookups
            .lock()
            .unwrap()
            .push((model_provider.to_string(), model.to_string()));
        let entry = self
            .entries
            .get(&(model_provider.to_string(), model.to_string()))
            .cloned()
            .transpose();
        Box::pin(async move { entry })
    }
}

fn catalog_model(slug: &str) -> ModelInfo {
    let mut model = model_info::model_info_from_slug(slug);
    model.display_name = format!("{slug} (bundled)");
    model.context_window = Some(128_000);
    model.max_context_window = Some(128_000);
    model.priority = 3;
    model
}

fn manager(source: Arc<FakeSource>) -> SharedModelsManager {
    let inner: SharedModelsManager = Arc::new(StaticModelsManager::new(
        /*auth_manager*/ None,
        ModelsResponse {
            models: vec![catalog_model("known-model")],
        },
        ModelOrigin::Provider,
    ));
    with_model_info_source(inner, "openrouter", source)
}

#[tokio::test]
async fn source_entry_overrides_catalog_fields_and_keeps_the_rest() {
    let source = Arc::new(FakeSource::with_entry(
        "openrouter",
        "known-model",
        Ok(json!({
            "_id": {"$oid": "65a000000000000000000000"},
            "model_provider": "openrouter",
            "model": "known-model",
            "context_window": 400_000,
            "max_context_window": 400_000,
            "default_reasoning_level": "high",
            "supported_reasoning_levels": [
                {"effort": "high", "description": "Deep"}
            ],
        })),
    ));
    let manager = manager(Arc::clone(&source));

    let resolved = manager
        .get_model_info("known-model", &ModelsManagerConfig::default())
        .await;

    assert_eq!(resolved.origin, ModelOrigin::ExplicitConfig);
    assert_eq!(resolved.slug, "known-model");
    assert_eq!(resolved.context_window, Some(400_000));
    assert_eq!(
        resolved.default_reasoning_level,
        Some(ReasoningEffort::High)
    );
    assert_eq!(
        resolved.supported_reasoning_levels,
        vec![ReasoningEffortPreset {
            effort: ReasoningEffort::High,
            description: "Deep".to_string(),
        }]
    );
    // Fields the entry leaves out keep the bundled value.
    assert_eq!(resolved.display_name, "known-model (bundled)");
    assert_eq!(resolved.priority, 3);
    assert_eq!(
        source.lookups.lock().unwrap().clone(),
        vec![("openrouter".to_string(), "known-model".to_string())]
    );
}

#[tokio::test]
async fn source_entry_applies_to_models_missing_from_the_catalog() {
    let source = Arc::new(FakeSource::with_entry(
        "openrouter",
        "vendor/new-model",
        Ok(json!({"display_name": "New Model", "context_window": 1_000_000})),
    ));
    let manager = manager(source);

    let resolved = manager
        .get_model_info("vendor/new-model", &ModelsManagerConfig::default())
        .await;

    let fallback = model_info::model_info_from_slug("vendor/new-model");
    assert_eq!(resolved.origin, ModelOrigin::ExplicitConfig);
    assert_eq!(resolved.display_name, "New Model");
    assert_eq!(resolved.context_window, Some(1_000_000));
    assert_eq!(resolved.truncation_policy, fallback.truncation_policy);
    assert_eq!(resolved.shell_type, fallback.shell_type);
}

#[tokio::test]
async fn missing_entry_uses_catalog_metadata() {
    let source = Arc::new(FakeSource::default());
    let manager = manager(Arc::clone(&source));

    let known = manager
        .get_model_info("known-model", &ModelsManagerConfig::default())
        .await;
    let unknown = manager
        .get_model_info("unknown-model", &ModelsManagerConfig::default())
        .await;

    assert_eq!(known.origin, ModelOrigin::Provider);
    assert_eq!(known.context_window, Some(128_000));
    assert_eq!(unknown.origin, ModelOrigin::Synthetic);
    assert_eq!(source.lookups.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn lookup_errors_and_invalid_entries_fall_back_to_catalog_metadata() {
    let failing = manager(Arc::new(FakeSource::with_entry(
        "openrouter",
        "known-model",
        Err("connection refused".to_string()),
    )));
    let invalid = manager(Arc::new(FakeSource::with_entry(
        "openrouter",
        "known-model",
        Ok(json!({"context_window": "very large"})),
    )));
    let not_an_object = manager(Arc::new(FakeSource::with_entry(
        "openrouter",
        "known-model",
        Ok(json!(["context_window", 1])),
    )));

    for manager in [failing, invalid, not_an_object] {
        let resolved = manager
            .get_model_info("known-model", &ModelsManagerConfig::default())
            .await;
        assert_eq!(resolved.origin, ModelOrigin::Provider);
        assert_eq!(resolved.context_window, Some(128_000));
    }
}

#[tokio::test]
async fn session_config_still_overrides_source_entry() {
    let source = Arc::new(FakeSource::with_entry(
        "openrouter",
        "known-model",
        Ok(json!({"context_window": 400_000, "max_context_window": 400_000})),
    ));
    let manager = manager(source);
    let config = ModelsManagerConfig {
        model_context_window: Some(64_000),
        ..ModelsManagerConfig::default()
    };

    let resolved = manager.get_model_info("known-model", &config).await;

    assert_eq!(resolved.context_window, Some(64_000));
    assert_eq!(resolved.max_context_window, Some(400_000));
}

#[tokio::test]
async fn source_is_keyed_by_the_wrapped_provider() {
    let source = Arc::new(FakeSource::with_entry(
        "xai",
        "known-model",
        Ok(json!({"context_window": 400_000})),
    ));
    let manager = manager(Arc::clone(&source));

    let resolved = manager
        .get_model_info("known-model", &ModelsManagerConfig::default())
        .await;

    assert_eq!(resolved.origin, ModelOrigin::Provider);
    assert_eq!(resolved.context_window, Some(128_000));
}

#[test]
fn nested_objects_merge_and_other_values_replace() {
    let mut base = model_info::model_info_from_slug("known-model");
    base.model_messages = Some(codex_protocol::openai_models::ModelMessages {
        instructions_template: Some("bundled instructions".to_string()),
        ..Default::default()
    });

    let merged = merge_model_info(
        &base,
        json!({
            "slug": "ignored",
            "truncation_policy": {"mode": "tokens", "limit": 20_000},
            "model_messages": {"persistent_instructions": "stay on task"},
            "input_modalities": ["text"],
        }),
        "known-model",
    )
    .expect("entry should merge");

    assert_eq!(merged.slug, "known-model");
    assert_eq!(
        merged.truncation_policy,
        codex_protocol::openai_models::TruncationPolicyConfig::tokens(20_000)
    );
    let messages = merged
        .model_messages
        .expect("model messages should be kept");
    assert_eq!(
        messages.instructions_template,
        Some("bundled instructions".to_string())
    );
    assert_eq!(
        messages.persistent_instructions,
        Some("stay on task".to_string())
    );
    assert_eq!(
        merged.input_modalities,
        vec![codex_protocol::openai_models::InputModality::Text]
    );
}
