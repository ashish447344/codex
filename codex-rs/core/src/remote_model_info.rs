//! Model metadata from the remote thread store's MongoDB `models` collection.
//!
//! Active only when `experimental_thread_store` is remote: the catalog then looks up
//! `(model_provider, model)` in MongoDB before using the bundled entry or the generic defaults.
//! See `codex_thread_store::RemoteModelStore` for the document format.

use crate::config::Config;
use crate::config::ThreadStoreConfig;
use crate::thread_store_builder::resolve_remote_thread_store_config;
use codex_models_manager::model_info_source::ModelInfoSource;
use codex_models_manager::model_info_source::ModelInfoSourceFuture;
use codex_thread_store::RemoteModelStore;
use std::sync::Arc;
use tracing::warn;

#[derive(Debug)]
struct RemoteModelInfoSource {
    store: RemoteModelStore,
}

impl ModelInfoSource for RemoteModelInfoSource {
    fn find_model_info<'a>(
        &'a self,
        model_provider: &'a str,
        model: &'a str,
    ) -> ModelInfoSourceFuture<'a> {
        Box::pin(async move {
            self.store
                .find_model(model_provider, model)
                .await
                .map_err(|error| error.to_string())
        })
    }
}

/// Returns the MongoDB-backed model metadata source when the remote thread store is enabled.
pub(crate) fn remote_model_info_source(config: &Config) -> Option<Arc<dyn ModelInfoSource>> {
    let ThreadStoreConfig::Remote(remote) = &config.experimental_thread_store else {
        return None;
    };
    match resolve_remote_thread_store_config(remote) {
        Ok(remote) => Some(Arc::new(RemoteModelInfoSource {
            store: RemoteModelStore::from_config(&remote),
        })),
        Err(error) => {
            // Hosts validate this configuration at startup; keep the bundled catalog if not.
            warn!("remote model metadata lookup disabled: {error}");
            None
        }
    }
}
