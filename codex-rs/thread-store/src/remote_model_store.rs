//! Per-model metadata shared through the remote thread store's MongoDB database.
//!
//! The `models` collection holds one document per `(model_provider, model)`:
//!
//! ```json
//! {
//!   "model_provider": "openrouter",
//!   "model": "moonshotai/kimi-k3",
//!   "context_window": 262144,
//!   "max_context_window": 262144,
//!   "default_reasoning_level": "high"
//! }
//! ```
//!
//! `model_provider` is the provider ID (`xai`, `openrouter`, `huggingface`, or a
//! `[model_providers]` key) and `model` is the exact model slug. Every other field uses the
//! names of the bundled `models.json` entries; fields a document leaves out keep the bundled
//! value, or the generic defaults for a model that is not bundled.
//!
//! Documents are cached for [`MODEL_CACHE_TTL`], so an edit reaches running processes within
//! that time.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::Instant;

use mongodb::Client;
use mongodb::Collection;
use mongodb::IndexModel;
use mongodb::bson::Bson;
use mongodb::bson::Document;
use mongodb::bson::doc;
use mongodb::options::IndexOptions;
use serde_json::Value;
use tokio::sync::OnceCell;
use tracing::warn;

use crate::RemoteThreadStoreConfig;
use crate::ThreadStoreError;
use crate::ThreadStoreResult;

/// MongoDB collection holding per-model metadata documents.
pub const MODELS_COLLECTION: &str = "models";
/// How long a looked-up document (or its absence) is reused before MongoDB is read again.
pub const MODEL_CACHE_TTL: Duration = Duration::from_secs(60);

/// Largest integer a JSON number written as a double represents exactly (2^53).
const MAX_EXACT_DOUBLE_INTEGER: f64 = 9_007_199_254_740_992.0;

type ModelKey = (String, String);

struct CachedModel {
    fetched_at: Instant,
    document: Option<Value>,
}

/// Reads per-model metadata documents from the remote store's MongoDB database.
pub struct RemoteModelStore {
    mongo_url: String,
    mongo_database: String,
    collection: OnceCell<Collection<Document>>,
    cache: Mutex<HashMap<ModelKey, CachedModel>>,
}

// The URL usually embeds credentials, so it is never printed.
impl std::fmt::Debug for RemoteModelStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteModelStore")
            .field("mongo_url", &"<redacted>")
            .field("mongo_database", &self.mongo_database)
            .finish_non_exhaustive()
    }
}

impl RemoteModelStore {
    /// Uses the MongoDB database of a resolved remote thread-store configuration.
    pub fn from_config(config: &RemoteThreadStoreConfig) -> Self {
        Self::new(config.mongo_url.clone(), config.mongo_database.clone())
    }

    pub fn new(mongo_url: String, mongo_database: String) -> Self {
        Self {
            mongo_url,
            mongo_database,
            collection: OnceCell::new(),
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// Returns the metadata document for `model` of `model_provider` as JSON, or `None` when
    /// the collection has no such document.
    pub async fn find_model(
        &self,
        model_provider: &str,
        model: &str,
    ) -> ThreadStoreResult<Option<Value>> {
        let key = (model_provider.to_string(), model.to_string());
        if let Some(document) = self.cached(&key) {
            return Ok(document);
        }
        let document = self
            .collection()
            .await?
            .find_one(doc! { "model_provider": model_provider, "model": model })
            .await
            .map_err(|error| internal("read MongoDB model metadata", error))?
            .map(document_to_json);
        self.cache
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                key,
                CachedModel {
                    fetched_at: Instant::now(),
                    document: document.clone(),
                },
            );
        Ok(document)
    }

    fn cached(&self, key: &ModelKey) -> Option<Option<Value>> {
        let cache = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
        cache
            .get(key)
            .filter(|cached| cached.fetched_at.elapsed() < MODEL_CACHE_TTL)
            .map(|cached| cached.document.clone())
    }

    /// Connects once. A failed attempt is retried by the next lookup.
    async fn collection(&self) -> ThreadStoreResult<&Collection<Document>> {
        self.collection
            .get_or_try_init(|| async {
                let client = Client::with_uri_str(&self.mongo_url)
                    .await
                    .map_err(|error| internal("connect to MongoDB", error))?;
                let collection = client
                    .database(&self.mongo_database)
                    .collection::<Document>(MODELS_COLLECTION);
                // The pair is the lookup key. A missing index only costs lookup speed, so a
                // read-only user or duplicate documents must not disable lookups.
                if let Err(error) = collection
                    .create_index(
                        IndexModel::builder()
                            .keys(doc! { "model_provider": 1, "model": 1 })
                            .options(IndexOptions::builder().unique(true).build())
                            .build(),
                    )
                    .await
                {
                    warn!("could not create the MongoDB {MODELS_COLLECTION} index: {error}");
                }
                Ok(collection)
            })
            .await
    }
}

/// Converts a MongoDB document to JSON for model metadata.
///
/// mongosh stores every number as a double, so whole-number doubles become JSON integers;
/// otherwise `262144` would arrive as `262144.0` and fail to load into an integer field.
pub fn document_to_json(document: Document) -> Value {
    bson_to_json(Bson::Document(document))
}

fn bson_to_json(value: Bson) -> Value {
    match value {
        Bson::Double(number) => double_to_json(number),
        Bson::Int32(number) => Value::from(number),
        Bson::Int64(number) => Value::from(number),
        Bson::String(text) => Value::String(text),
        Bson::Boolean(flag) => Value::Bool(flag),
        Bson::Null | Bson::Undefined => Value::Null,
        Bson::Array(values) => Value::Array(values.into_iter().map(bson_to_json).collect()),
        Bson::Document(document) => Value::Object(
            document
                .into_iter()
                .map(|(key, value)| (key, bson_to_json(value)))
                .collect(),
        ),
        other => other.into_relaxed_extjson(),
    }
}

fn double_to_json(number: f64) -> Value {
    if number.fract() == 0.0 && number.abs() <= MAX_EXACT_DOUBLE_INTEGER {
        // Exact: the value is a whole number within the range doubles represent exactly.
        return Value::from(number as i64);
    }
    serde_json::Number::from_f64(number).map_or(Value::Null, Value::Number)
}

fn internal(action: &str, error: impl std::fmt::Display) -> ThreadStoreError {
    ThreadStoreError::Internal {
        message: format!("failed to {action}: {error}"),
    }
}

#[cfg(test)]
#[path = "remote_model_store_tests.rs"]
mod tests;
