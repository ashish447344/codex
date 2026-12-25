//! Keep each catalog bound to its provider and auth owner while preserving host cache policy.

use crate::config::Config;
use crate::remote_model_info::remote_model_info_source;
use crate::runtime_auth::RuntimeAuthSlot;
use crate::runtime_auth::runtime_for_config;
use codex_features::Feature;
use codex_features::RuntimeAuthMode;
use codex_login::AuthManager;
use codex_model_provider::ModelCatalogFactory;
use codex_model_provider::ProviderAuthContext;
use codex_model_provider_info::ModelProviderInfo;
use codex_models_manager::manager::ModelCatalogSettings;
use codex_models_manager::manager::SharedModelsManager;
use codex_models_manager::model_info_source::ModelInfoSource;
use codex_models_manager::model_info_source::with_model_info_source;
use codex_protocol::openai_models::ModelsResponse;
use codex_runtime_agent_instance::RuntimeAuthManager;
use std::sync::Arc;

/// The startup catalog and the credential/runtime owner used to construct it.
pub struct StartupModels {
    pub(super) credentials: Arc<AuthManager>,
    pub(super) runtime_auth: RuntimeAuthSlot,
    pub(super) installation_id: String,
    pub(super) catalog: ThreadModelCatalog,
}

impl StartupModels {
    /// Share the startup catalog with host discovery and prefetch callers.
    pub fn models_manager(&self) -> SharedModelsManager {
        Arc::clone(&self.catalog.manager)
    }
}

/// Construct the catalog and runtime owner together using the host's catalog factory.
/// Use `ModelCatalogSettings` for standard provider catalogs with a disk, custom, or no cache.
/// Runtime registration remains lazy; this does not register an instance or generate a key.
pub fn build_startup_models(
    config: &Config,
    credentials: Arc<AuthManager>,
    installation_id: String,
    factory: Arc<dyn ModelCatalogFactory>,
) -> StartupModels {
    let runtime_auth = RuntimeAuthSlot::default();
    let runtime = runtime_for_config(
        &runtime_auth,
        config,
        Arc::clone(&credentials),
        &installation_id,
    );
    let catalog = ThreadModelCatalog::new(
        config.model_provider.clone(),
        config.model_catalog.clone(),
        factory,
        config.features.enabled(Feature::ApiKeyModelDiscovery),
        ProviderAuthContext {
            credentials: Arc::clone(&credentials),
            runtime_auth: runtime.map(|runtime| (runtime, config.runtime_auth_mode)),
        },
    )
    .with_remote_model_info(&config.model_provider_id, remote_model_info_source(config));
    StartupModels {
        credentials,
        runtime_auth,
        installation_id,
        catalog,
    }
}

pub(super) struct ThreadModelCatalog {
    pub(super) manager: SharedModelsManager,
    provider: ModelProviderInfo,
    catalog: Option<ModelsResponse>,
    factory: Arc<dyn ModelCatalogFactory>,
    api_key_model_discovery_default: bool,
    runtime_mode: Option<RuntimeAuthMode>,
    /// Remote-store model metadata, and the provider ID `manager` looks models up under.
    remote_model_info: Option<(Arc<dyn ModelInfoSource>, String)>,
}

pub fn build_models_manager(
    config: &Config,
    credentials: Arc<AuthManager>,
    runtime: Option<Arc<RuntimeAuthManager>>,
) -> SharedModelsManager {
    let auth = ProviderAuthContext {
        credentials,
        runtime_auth: runtime
            .filter(|_| config.features.enabled(Feature::RuntimeAgentInstances))
            .map(|runtime| (runtime, config.runtime_auth_mode)),
    };
    let manager = ModelCatalogSettings::disk(config.codex_home.to_path_buf()).build(
        auth.model_provider(config.model_provider.clone()),
        config.model_catalog.clone(),
        config.features.enabled(Feature::ApiKeyModelDiscovery),
    );
    match remote_model_info_source(config) {
        Some(source) => with_model_info_source(manager, config.model_provider_id.clone(), source),
        None => manager,
    }
}

impl ThreadModelCatalog {
    pub(super) fn new(
        provider: ModelProviderInfo,
        catalog: Option<ModelsResponse>,
        factory: Arc<dyn ModelCatalogFactory>,
        api_key_model_discovery_default: bool,
        auth: ProviderAuthContext,
    ) -> Self {
        let runtime_mode = auth.runtime_auth.as_ref().map(|(_, mode)| *mode);
        let manager = factory.build(
            auth.model_provider(provider.clone()),
            catalog.clone(),
            api_key_model_discovery_default,
        );
        Self {
            manager,
            provider,
            catalog,
            factory,
            api_key_model_discovery_default,
            runtime_mode,
            remote_model_info: None,
        }
    }

    /// Look model metadata up in `source` before the provider catalog, for this catalog and
    /// every catalog derived from it. The source is process-scoped, like the thread store.
    pub(super) fn with_remote_model_info(
        mut self,
        model_provider_id: &str,
        source: Option<Arc<dyn ModelInfoSource>>,
    ) -> Self {
        if let Some(source) = source {
            self.manager = with_model_info_source(
                Arc::clone(&self.manager),
                model_provider_id,
                Arc::clone(&source),
            );
            self.remote_model_info = Some((source, model_provider_id.to_string()));
        }
        self
    }

    pub(super) fn for_thread(
        &self,
        config: &Config,
        credentials: Arc<AuthManager>,
        runtime: Option<Arc<RuntimeAuthManager>>,
        same_owner: bool,
    ) -> SharedModelsManager {
        let models = config.model_catalog.as_ref().or_else(|| {
            self.catalog
                .as_ref()
                .filter(|_| self.provider == config.model_provider)
        });
        self.for_config(config, models, credentials, runtime, same_owner)
    }

    pub(super) fn for_config(
        &self,
        config: &Config,
        models: Option<&ModelsResponse>,
        credentials: Arc<AuthManager>,
        runtime: Option<Arc<RuntimeAuthManager>>,
        same_owner: bool,
    ) -> SharedModelsManager {
        let runtime = runtime.map(|runtime| (runtime, config.runtime_auth_mode));
        let api_key_model_discovery_default =
            config.features.enabled(Feature::ApiKeyModelDiscovery);
        if same_owner
            && self.runtime_mode == runtime.as_ref().map(|(_, mode)| *mode)
            && self.provider == config.model_provider
            && self.catalog.as_ref() == models
            && self.api_key_model_discovery_default == api_key_model_discovery_default
            && self
                .remote_model_info
                .as_ref()
                .is_none_or(|(_, model_provider_id)| *model_provider_id == config.model_provider_id)
        {
            return Arc::clone(&self.manager);
        }
        let auth = ProviderAuthContext {
            credentials,
            runtime_auth: runtime,
        };
        let manager = self.factory.build(
            auth.model_provider(config.model_provider.clone()),
            models.cloned(),
            api_key_model_discovery_default,
        );
        match &self.remote_model_info {
            Some((source, _)) => with_model_info_source(
                manager,
                config.model_provider_id.clone(),
                Arc::clone(source),
            ),
            None => manager,
        }
    }

    pub(super) fn set_api_key_model_discovery_enabled(&self, enabled: bool) {
        self.factory.set_api_key_model_discovery_enabled(enabled);
    }
}
