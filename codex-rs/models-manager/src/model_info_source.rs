//! Operator-managed model metadata consulted before a provider's catalog.
//!
//! A [`ModelInfoSource`] returns metadata for one `(model_provider, model)` pair, for example a
//! document in a shared database. [`with_model_info_source`] wraps a catalog so that
//! [`ModelsManager::get_model_info`] applies that metadata first:
//!
//! 1. The source's fields win over the catalog entry, or over the generic fallback metadata
//!    when the model is not in the catalog. Fields the source leaves out keep those values.
//! 2. Per-session config (`model_context_window`, `base_instructions`, ...) still applies last.
//!
//! The model list and every other catalog operation are unchanged. A failed or slow lookup is
//! logged and the catalog's own metadata is used, so the source can never block a turn.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use codex_http_client::HttpClientFactory;
use codex_login::AuthManager;
use codex_protocol::config_types::CollaborationModeMask;
use codex_protocol::openai_models::ModelInfo;
use codex_protocol::openai_models::ModelPreset;
use codex_protocol::openai_models::ModelsResponse;
use serde_json::Map;
use serde_json::Value;
use tokio::sync::TryLockError;
use tokio::sync::watch;
use tracing::warn;

use crate::CatalogModel;
use crate::ModelOrigin;
use crate::ModelsManagerConfig;
use crate::manager::ModelsManager;
use crate::manager::ModelsManagerFuture;
use crate::manager::RefreshStrategy;
use crate::manager::RefreshedModelCatalog;
use crate::manager::SharedModelsManager;
use crate::model_info;

/// Upper bound for one lookup, so an unreachable source delays a turn by at most this long.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Keys that identify a source entry rather than describe the model.
const IDENTITY_KEYS: [&str; 4] = ["_id", "model_provider", "model", "slug"];

pub type ModelInfoSourceFuture<'a> =
    Pin<Box<dyn Future<Output = Result<Option<Value>, String>> + Send + 'a>>;

/// Looks up metadata for one model of one provider.
pub trait ModelInfoSource: fmt::Debug + Send + Sync {
    /// Returns a JSON object with any subset of [`ModelInfo`] fields, using the same names as
    /// the bundled `models.json` entries, or `None` when the source has no entry. `model` is the
    /// exact requested slug.
    fn find_model_info<'a>(
        &'a self,
        model_provider: &'a str,
        model: &'a str,
    ) -> ModelInfoSourceFuture<'a>;
}

/// Wraps `inner` so model metadata is looked up in `source` before the catalog.
pub fn with_model_info_source(
    inner: SharedModelsManager,
    model_provider: impl Into<String>,
    source: Arc<dyn ModelInfoSource>,
) -> SharedModelsManager {
    Arc::new(ModelInfoSourceModelsManager {
        inner,
        model_provider: model_provider.into(),
        source,
    })
}

/// Catalog decorator that consults a [`ModelInfoSource`] in `get_model_info`.
#[derive(Debug)]
pub struct ModelInfoSourceModelsManager {
    inner: SharedModelsManager,
    model_provider: String,
    source: Arc<dyn ModelInfoSource>,
}

impl ModelInfoSourceModelsManager {
    async fn lookup(&self, model: &str) -> Option<Value> {
        match tokio::time::timeout(
            LOOKUP_TIMEOUT,
            self.source.find_model_info(&self.model_provider, model),
        )
        .await
        {
            Ok(Ok(entry)) => entry,
            Ok(Err(error)) => {
                warn!(
                    model_provider = %self.model_provider,
                    model,
                    "model metadata lookup failed; using catalog metadata: {error}"
                );
                None
            }
            Err(_) => {
                warn!(
                    model_provider = %self.model_provider,
                    model,
                    "model metadata lookup timed out after {LOOKUP_TIMEOUT:?}; using catalog metadata"
                );
                None
            }
        }
    }
}

impl ModelsManager for ModelInfoSourceModelsManager {
    fn model_catalog_updates(&self) -> Option<watch::Receiver<Option<Arc<RefreshedModelCatalog>>>> {
        self.inner.model_catalog_updates()
    }

    fn refreshed_model_catalog(&self) -> Option<Arc<[ModelInfo]>> {
        self.inner.refreshed_model_catalog()
    }

    fn refresh_originator_catalogs(
        &self,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        self.inner.refresh_originator_catalogs(http_client_factory)
    }

    fn for_originator(&self, originator: &str) -> Option<SharedModelsManager> {
        self.inner.for_originator(originator).map(|inner| {
            with_model_info_source(inner, self.model_provider.clone(), Arc::clone(&self.source))
        })
    }

    fn set_api_key_model_discovery_enabled(&self, enabled: bool) {
        self.inner.set_api_key_model_discovery_enabled(enabled);
    }

    fn list_models(
        &self,
        refresh_strategy: RefreshStrategy,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, Vec<ModelPreset>> {
        self.inner
            .list_models(refresh_strategy, http_client_factory)
    }

    fn raw_model_catalog(
        &self,
        refresh_strategy: RefreshStrategy,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ModelsResponse> {
        self.inner
            .raw_model_catalog(refresh_strategy, http_client_factory)
    }

    fn model_catalog_with_origins(
        &self,
        refresh_strategy: RefreshStrategy,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, Vec<CatalogModel>> {
        self.inner
            .model_catalog_with_origins(refresh_strategy, http_client_factory)
    }

    fn refresh_after_auth_change(
        &self,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        self.inner.refresh_after_auth_change(http_client_factory)
    }

    fn get_remote_models(&self) -> ModelsManagerFuture<'_, Vec<ModelInfo>> {
        self.inner.get_remote_models()
    }

    fn try_get_remote_models(&self) -> Result<Vec<ModelInfo>, TryLockError> {
        self.inner.try_get_remote_models()
    }

    fn auth_manager(&self) -> Option<&AuthManager> {
        self.inner.auth_manager()
    }

    fn build_available_models(&self, remote_models: Vec<ModelInfo>) -> Vec<ModelPreset> {
        self.inner.build_available_models(remote_models)
    }

    fn list_collaboration_modes(&self) -> Vec<CollaborationModeMask> {
        self.inner.list_collaboration_modes()
    }

    fn try_list_models(&self) -> Result<Vec<ModelPreset>, TryLockError> {
        self.inner.try_list_models()
    }

    fn get_default_model<'a>(
        &'a self,
        model: &'a Option<String>,
        allow_provider_model_fallback: bool,
        refresh_strategy: RefreshStrategy,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'a, String> {
        self.inner.get_default_model(
            model,
            allow_provider_model_fallback,
            refresh_strategy,
            http_client_factory,
        )
    }

    fn get_model_info<'a>(
        &'a self,
        model: &'a str,
        config: &'a ModelsManagerConfig,
    ) -> ModelsManagerFuture<'a, CatalogModel> {
        Box::pin(async move {
            let Some(entry) = self.lookup(model).await else {
                return self.inner.get_model_info(model, config).await;
            };
            // Resolve the catalog entry (or fallback metadata) without session overrides, so the
            // source's values sit between the catalog and per-session config.
            let catalog_config = ModelsManagerConfig {
                model_catalog: config.model_catalog.clone(),
                ..ModelsManagerConfig::default()
            };
            let base = self.inner.get_model_info(model, &catalog_config).await;
            match merge_model_info(&base.model, entry, model) {
                Ok(merged) => CatalogModel {
                    model: model_info::with_config_overrides(merged, config).into(),
                    // Operator-supplied metadata is treated like an explicit config catalog.
                    origin: ModelOrigin::ExplicitConfig,
                },
                Err(error) => {
                    warn!(
                        model_provider = %self.model_provider,
                        model,
                        "ignoring invalid model metadata entry; using catalog metadata: {error}"
                    );
                    self.inner.get_model_info(model, config).await
                }
            }
        })
    }

    fn refresh_if_new_etag(
        &self,
        etag: String,
        http_client_factory: HttpClientFactory,
    ) -> ModelsManagerFuture<'_, ()> {
        self.inner.refresh_if_new_etag(etag, http_client_factory)
    }
}

/// Overlays a source entry on `base`. Objects merge key by key; any other value, including an
/// array or `null`, replaces the base value.
pub fn merge_model_info(base: &ModelInfo, entry: Value, model: &str) -> Result<ModelInfo, String> {
    let Value::Object(mut entry) = entry else {
        return Err("entry must be a JSON object".to_string());
    };
    for key in IDENTITY_KEYS {
        entry.remove(key);
    }
    let mut merged = serde_json::to_value(base).map_err(|error| error.to_string())?;
    merge_objects(&mut merged, entry);
    let mut merged: ModelInfo =
        serde_json::from_value(merged).map_err(|error| error.to_string())?;
    merged.slug = model.to_string();
    Ok(merged)
}

fn merge_objects(base: &mut Value, overlay: Map<String, Value>) {
    let Value::Object(base) = base else {
        *base = Value::Object(overlay);
        return;
    };
    for (key, value) in overlay {
        match (base.get_mut(&key), value) {
            (Some(existing @ Value::Object(_)), Value::Object(value)) => {
                merge_objects(existing, value);
            }
            (_, value) => {
                base.insert(key, value);
            }
        }
    }
}

#[cfg(test)]
#[path = "model_info_source_tests.rs"]
mod tests;
