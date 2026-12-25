//! Tool wire-shape translation for providers that accept only the portable Responses subset.
//!
//! Codex advertises tools in OpenAI-specific shapes: `namespace` groups (MCP servers, apps,
//! sub-agents, skills, clock) and `custom` freeform tools (`apply_patch`). xAI, OpenRouter,
//! and Hugging Face are sent only top-level `function` tools. (OpenRouter also accepts `custom`
//! tools but ignores their grammar, so the format has to be in the description.) This module:
//!
//! - flattens each namespaced function to a top-level function (`mcp__github__create_issue`),
//! - wraps each freeform tool in a function that takes one `input` string,
//! - rewrites replayed history to match those names, and
//! - restores the provider's function calls to the namespaced or freeform calls the tool
//!   router dispatches, undoing the name decoration open-weight models sometimes add
//!   (`functions.exec_command:0`).
//!
//! Saved history keeps Codex's canonical shapes; only the wire copy changes.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;

use codex_extension_api::ModelResponseInterceptor;
use codex_extension_api::ModelResponseStream;
use codex_protocol::DEFAULT_FUNCTION_NAMESPACE;
use codex_protocol::models::ResponseItem;
use codex_tools::AdditionalProperties;
use codex_tools::FreeformTool;
use codex_tools::JsonSchema;
use codex_tools::ResponsesApiNamespaceTool;
use codex_tools::ResponsesApiTool;
use codex_tools::ToolSpec;
use futures::StreamExt;
use uuid::Uuid;

use crate::client_common::ResponseEvent;

/// Function names longer than this are rejected by several upstream providers.
const MAX_PORTABLE_TOOL_NAME_LEN: usize = 64;
const NAME_HASH_LEN: usize = 12;
const NAMESPACE_SEPARATOR: &str = "__";
const FREEFORM_INPUT_FIELD: &str = "input";
const FREEFORM_JSON_WARNING: &str = "This is a FREEFORM tool, so do not wrap the patch in JSON.";

/// What a flattened function name stands for.
#[derive(Clone, Debug, PartialEq, Eq)]
struct OriginalTool {
    namespace: Option<String>,
    name: String,
    freeform: bool,
}

/// Name mapping between Codex's tool shapes and the portable function-only shapes.
#[derive(Clone, Debug, Default)]
pub(crate) struct PortableToolNames {
    /// Flattened (or alias) name sent by the provider -> original tool.
    restore: HashMap<String, OriginalTool>,
    /// (namespace, name) of a current tool -> flattened name used on the wire.
    flatten: HashMap<(Option<String>, String), String>,
    /// Top-level functions, whose names are the same on the wire and in the tool router.
    functions: HashSet<String>,
}

impl PortableToolNames {
    pub(crate) fn new(tools: &[ToolSpec]) -> Self {
        let mut names = Self::default();
        let mut used = HashSet::new();
        // Top-level functions keep their names, so reserve them before flattening others.
        for tool in tools {
            if let ToolSpec::Function(function) = tool {
                used.insert(function.name.clone());
            }
        }
        names.functions = used.clone();
        for tool in tools {
            match tool {
                ToolSpec::Function(_)
                | ToolSpec::ToolSearch { .. }
                | ToolSpec::WebSearch { .. } => {}
                ToolSpec::Freeform(freeform) => {
                    names.register(None, &freeform.name, /*freeform*/ true, &mut used);
                }
                ToolSpec::Namespace(namespace) => {
                    for tool in &namespace.tools {
                        let (name, freeform) = match tool {
                            ResponsesApiNamespaceTool::Function(function) => {
                                (function.name.as_str(), false)
                            }
                            ResponsesApiNamespaceTool::Custom(custom) => {
                                (custom.name.as_str(), true)
                            }
                        };
                        names.register(Some(&namespace.name), name, freeform, &mut used);
                    }
                }
            }
        }
        names
    }

    fn register(
        &mut self,
        namespace: Option<&str>,
        name: &str,
        freeform: bool,
        used: &mut HashSet<String>,
    ) {
        let namespace = canonical_namespace(namespace);
        let key = (namespace.clone(), name.to_string());
        if self.flatten.contains_key(&key) {
            return;
        }
        let mut flat = portable_tool_name(namespace.as_deref(), name);
        if used.contains(&flat) {
            flat = with_hash_suffix(&flat, &format!("{key:?}"));
        }
        used.insert(flat.clone());
        let original = OriginalTool {
            namespace: namespace.clone(),
            name: name.to_string(),
            freeform,
        };
        // Models sometimes echo the dotted or concatenated names used in instructions.
        if let Some(namespace) = &namespace {
            for alias in [format!("{namespace}.{name}"), format!("{namespace}{name}")] {
                if !used.contains(&alias) {
                    self.restore
                        .entry(alias)
                        .or_insert_with(|| original.clone());
                }
            }
        }
        self.restore.insert(flat.clone(), original);
        self.flatten.insert(key, flat);
    }

    fn wire_name(&self, namespace: Option<&str>, name: &str) -> String {
        let namespace = canonical_namespace(namespace);
        self.flatten
            .get(&(namespace.clone(), name.to_string()))
            .cloned()
            .unwrap_or_else(|| portable_tool_name(namespace.as_deref(), name))
    }

    /// Returns the tools to advertise: top-level functions only.
    pub(crate) fn encode_tools(&self, tools: &[ToolSpec]) -> Vec<ToolSpec> {
        let mut encoded = Vec::with_capacity(tools.len());
        for tool in tools {
            match tool {
                ToolSpec::Function(function) => {
                    encoded.push(ToolSpec::Function(portable_function(function, None)));
                }
                ToolSpec::Freeform(freeform) => {
                    let name = self.wire_name(None, &freeform.name);
                    encoded.push(ToolSpec::Function(wrap_freeform(freeform, name, None)));
                }
                ToolSpec::Namespace(namespace) => {
                    let description = namespace.description.trim();
                    let description = (!description.is_empty()).then_some(description);
                    for tool in &namespace.tools {
                        match tool {
                            ResponsesApiNamespaceTool::Function(function) => {
                                let mut function = portable_function(function, description);
                                function.name =
                                    self.wire_name(Some(&namespace.name), &function.name);
                                encoded.push(ToolSpec::Function(function));
                            }
                            ResponsesApiNamespaceTool::Custom(custom) => {
                                let name = self.wire_name(Some(&namespace.name), &custom.name);
                                encoded.push(ToolSpec::Function(wrap_freeform(
                                    custom,
                                    name,
                                    description,
                                )));
                            }
                        }
                    }
                }
                // Hosted search tools have no portable equivalent; these providers do not
                // advertise them in their capabilities either.
                ToolSpec::ToolSearch { .. } | ToolSpec::WebSearch { .. } => {}
            }
        }
        encoded
    }

    /// Rewrites replayed tool calls and outputs into function calls with wire names.
    pub(crate) fn encode_history(&self, input: &mut [ResponseItem]) {
        for item in input {
            let replacement = match item {
                ResponseItem::FunctionCall {
                    name, namespace, ..
                } if namespace.is_some() => {
                    *name = self.wire_name(namespace.as_deref(), name);
                    *namespace = None;
                    None
                }
                ResponseItem::CustomToolCall {
                    call_id,
                    name,
                    namespace,
                    input,
                    ..
                } => Some(ResponseItem::FunctionCall {
                    encrypted_content: None,
                    status: None,
                    id: None,
                    name: self.wire_name(namespace.as_deref(), name),
                    namespace: None,
                    arguments: serde_json::json!({ FREEFORM_INPUT_FIELD: input }).to_string(),
                    encrypted_function_args: None,
                    call_id: call_id.clone(),
                    internal_chat_message_metadata_passthrough: None,
                }),
                ResponseItem::CustomToolCallOutput {
                    call_id, output, ..
                } => Some(ResponseItem::FunctionCallOutput {
                    id: None,
                    call_id: Some(call_id.clone()),
                    name: None,
                    namespace: None,
                    output: output.clone(),
                    internal_chat_message_metadata_passthrough: None,
                }),
                _ => None,
            };
            if let Some(replacement) = replacement {
                *item = replacement;
            }
        }
    }

    /// Finds the advertised name that a provider's tool call refers to.
    ///
    /// Some open-weight models name calls `functions.<name>:<index>` in their own chat format,
    /// and not every host strips that. An exact match always wins, and a cleaned name counts
    /// only if it was advertised, so an unknown tool stays unknown.
    fn advertised_name<'a>(&self, name: &'a str) -> Option<&'a str> {
        let trimmed = name.trim();
        let unprefixed = trimmed
            .strip_prefix(DEFAULT_FUNCTION_NAMESPACE)
            .and_then(|rest| rest.strip_prefix('.'))
            .unwrap_or(trimmed);
        [
            name,
            trimmed,
            unprefixed,
            strip_call_index(trimmed),
            strip_call_index(unprefixed),
        ]
        .into_iter()
        .find(|name| self.functions.contains(*name) || self.restore.contains_key(*name))
    }

    /// Maps a provider tool call back to the function, namespaced, or freeform call it stands for.
    pub(crate) fn restore(&self, mut item: ResponseItem) -> ResponseItem {
        let (ResponseItem::FunctionCall {
            name, namespace, ..
        }
        | ResponseItem::CustomToolCall {
            name, namespace, ..
        }) = &mut item
        else {
            return item;
        };
        // A blank or default namespace means the same as none. Any other namespace is already
        // in Codex's own shape.
        if canonical_namespace(namespace.as_deref()).is_some() {
            return item;
        }
        let Some(advertised) = self.advertised_name(name).map(str::to_string) else {
            return item;
        };
        let original = self.restore.get(&advertised);
        *name = original.map_or(advertised, |original| original.name.clone());
        *namespace = original.and_then(|original| original.namespace.clone());
        if !original.is_some_and(|original| original.freeform) {
            return item;
        }
        match item {
            ResponseItem::FunctionCall {
                encrypted_content,
                status,
                id,
                name,
                namespace,
                arguments,
                encrypted_function_args: _,
                call_id,
                internal_chat_message_metadata_passthrough,
            } => ResponseItem::CustomToolCall {
                encrypted_content,
                id,
                status,
                call_id,
                name,
                namespace,
                input: freeform_input(&arguments),
                internal_chat_message_metadata_passthrough,
            },
            item => item,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.functions.is_empty() && self.restore.is_empty()
    }

    /// Stream adapter that restores tool calls before the rest of Codex sees them.
    pub(crate) fn into_interceptor(self) -> Box<dyn ModelResponseInterceptor> {
        Box::new(RestorePortableToolCalls { names: self })
    }
}

struct RestorePortableToolCalls {
    names: PortableToolNames,
}

impl ModelResponseInterceptor for RestorePortableToolCalls {
    fn intercept(self: Box<Self>, stream: ModelResponseStream) -> ModelResponseStream {
        let names = self.names;
        stream
            .map(move |event| match event {
                Ok(ResponseEvent::OutputItemDone(item)) => Ok(ResponseEvent::OutputItemDone(
                    with_json_arguments(names.restore(item)),
                )),
                Ok(ResponseEvent::OutputItemAdded(item)) => {
                    Ok(ResponseEvent::OutputItemAdded(names.restore(item)))
                }
                other => other,
            })
            .boxed()
    }
}

/// Removes the call index in `exec_command:0`.
fn strip_call_index(name: &str) -> &str {
    match name.rsplit_once(':') {
        Some((name, index))
            if !index.is_empty() && index.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            name
        }
        _ => name,
    }
}

/// Replaces blank arguments of a finished function call with an empty object. The call is
/// replayed in later requests, where providers expect its arguments to be valid JSON.
fn with_json_arguments(mut item: ResponseItem) -> ResponseItem {
    if let ResponseItem::FunctionCall { arguments, .. } = &mut item
        && arguments.trim().is_empty()
    {
        *arguments = "{}".to_string();
    }
    item
}

fn canonical_namespace(namespace: Option<&str>) -> Option<String> {
    namespace
        .filter(|namespace| !namespace.is_empty() && *namespace != DEFAULT_FUNCTION_NAMESPACE)
        .map(str::to_string)
}

/// Flattened wire name: `mcp__github` + `create_issue` -> `mcp__github__create_issue`.
fn portable_tool_name(namespace: Option<&str>, name: &str) -> String {
    let raw = match namespace {
        Some(namespace) if namespace.ends_with(NAMESPACE_SEPARATOR) => format!("{namespace}{name}"),
        Some(namespace) => format!("{namespace}{NAMESPACE_SEPARATOR}{name}"),
        None => name.to_string(),
    };
    let sanitized = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect::<String>();
    if sanitized.len() <= MAX_PORTABLE_TOOL_NAME_LEN {
        sanitized
    } else {
        with_hash_suffix(&sanitized, &raw)
    }
}

/// Appends a stable hash and keeps the result within the provider name limit.
fn with_hash_suffix(name: &str, identity: &str) -> String {
    let hash = Uuid::new_v5(&Uuid::NAMESPACE_OID, identity.as_bytes())
        .simple()
        .to_string();
    let keep = MAX_PORTABLE_TOOL_NAME_LEN - NAME_HASH_LEN - 1;
    let prefix = name.get(..keep.min(name.len())).unwrap_or(name);
    format!("{prefix}_{}", &hash[..NAME_HASH_LEN])
}

fn portable_function(
    function: &ResponsesApiTool,
    namespace_description: Option<&str>,
) -> ResponsesApiTool {
    let mut function = function.clone();
    // Deferred loading is an OpenAI tool-search feature; these providers see every tool.
    function.defer_loading = None;
    if let Some(namespace_description) = namespace_description
        && !function.description.contains(namespace_description)
    {
        function.description = if function.description.trim().is_empty() {
            namespace_description.to_string()
        } else {
            format!("{namespace_description}\n\n{}", function.description)
        };
    }
    function
}

fn wrap_freeform(
    tool: &FreeformTool,
    name: String,
    namespace_description: Option<&str>,
) -> ResponsesApiTool {
    let base = tool.description.replace(FREEFORM_JSON_WARNING, "");
    let base = base.trim();
    let mut description = String::new();
    if let Some(namespace_description) = namespace_description {
        description.push_str(namespace_description);
        description.push_str("\n\n");
    }
    if !base.is_empty() {
        description.push_str(base);
        description.push_str("\n\n");
    }
    description.push_str(&format!(
        "Pass the complete tool input as the `{FREEFORM_INPUT_FIELD}` string argument. It must follow this {} grammar:\n```\n{}\n```",
        tool.format.syntax,
        tool.format.definition.trim()
    ));
    if tool.name == "apply_patch" {
        description.push_str(APPLY_PATCH_EXAMPLE);
    }
    ResponsesApiTool {
        name,
        description,
        strict: false,
        defer_loading: None,
        parameters: JsonSchema::object(
            BTreeMap::from([(
                FREEFORM_INPUT_FIELD.to_string(),
                JsonSchema::string(Some(format!("Raw {} input.", tool.name))),
            )]),
            Some(vec![FREEFORM_INPUT_FIELD.to_string()]),
            Some(AdditionalProperties::Boolean(false)),
        ),
        output_schema: None,
    }
}

const APPLY_PATCH_EXAMPLE: &str = "\n\nExample `input`:\n```\n*** Begin Patch\n*** Update File: src/app.py\n@@ def greet():\n-    print(\"Hi\")\n+    print(\"Hello\")\n*** Add File: notes.md\n+First line\n*** Delete File: old.txt\n*** End Patch\n```\nPaths are relative to the working directory. Context lines start with a space, removed lines with `-`, and added lines with `+`.";

/// Extracts a freeform tool's raw input from the function arguments a provider returned.
fn freeform_input(arguments: &str) -> String {
    match serde_json::from_str::<serde_json::Value>(arguments) {
        Ok(serde_json::Value::Object(mut fields)) => match fields.remove(FREEFORM_INPUT_FIELD) {
            Some(serde_json::Value::String(input)) => input,
            // Tolerate models that rename the single argument.
            _ if fields.len() == 1 => match fields.into_iter().next() {
                Some((_, serde_json::Value::String(input))) => input,
                _ => arguments.to_string(),
            },
            _ => arguments.to_string(),
        },
        Ok(serde_json::Value::String(input)) => input,
        // Some models send the raw patch instead of JSON.
        _ => arguments.to_string(),
    }
}

#[cfg(test)]
#[path = "portable_tools_tests.rs"]
mod tests;
