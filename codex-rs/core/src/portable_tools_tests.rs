use super::*;
use codex_protocol::models::FunctionCallOutputPayload;
use codex_tools::FreeformToolFormat;
use codex_tools::ResponsesApiNamespace;
use pretty_assertions::assert_eq;
use serde_json::json;

fn function(name: &str, description: &str) -> ResponsesApiTool {
    ResponsesApiTool {
        name: name.to_string(),
        description: description.to_string(),
        strict: false,
        defer_loading: Some(true),
        parameters: JsonSchema::default(),
        output_schema: None,
    }
}

fn freeform(name: &str) -> FreeformTool {
    FreeformTool {
        name: name.to_string(),
        description: format!("The `{name}` tool edits files. {FREEFORM_JSON_WARNING}"),
        defer_loading: None,
        format: FreeformToolFormat {
            r#type: "grammar".to_string(),
            syntax: "lark".to_string(),
            definition: "start: \"*** Begin Patch\"".to_string(),
        },
    }
}

fn namespace(name: &str, tools: Vec<ResponsesApiNamespaceTool>) -> ToolSpec {
    ToolSpec::Namespace(ResponsesApiNamespace {
        name: name.to_string(),
        description: format!("Tools from {name}."),
        tools,
    })
}

fn function_call(name: &str, namespace: Option<&str>, arguments: &str) -> ResponseItem {
    ResponseItem::FunctionCall {
        encrypted_content: None,
        status: None,
        id: None,
        name: name.to_string(),
        namespace: namespace.map(str::to_string),
        arguments: arguments.to_string(),
        encrypted_function_args: None,
        call_id: "call-1".to_string(),
        internal_chat_message_metadata_passthrough: None,
    }
}

fn sample_tools() -> Vec<ToolSpec> {
    vec![
        ToolSpec::Function(function("exec_command", "Run a command.")),
        ToolSpec::Freeform(freeform("apply_patch")),
        namespace(
            "mcp__github",
            vec![ResponsesApiNamespaceTool::Function(function(
                "create_issue",
                "Create an issue.",
            ))],
        ),
        namespace(
            "multi_agent_v1",
            vec![
                ResponsesApiNamespaceTool::Function(function("spawn_agent", "Spawn an agent.")),
                ResponsesApiNamespaceTool::Function(function("wait", "")),
            ],
        ),
        ToolSpec::WebSearch {
            external_web_access: None,
            indexed_web_access: None,
            filters: None,
            user_location: None,
            search_context_size: None,
            search_content_types: None,
        },
    ]
}

#[test]
fn encode_tools_advertises_only_flat_functions() {
    let tools = sample_tools();
    let encoded = PortableToolNames::new(&tools).encode_tools(&tools);

    let names = encoded
        .iter()
        .map(|tool| match tool {
            ToolSpec::Function(function) => function.name.as_str(),
            other => panic!("expected only function tools, got {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        vec![
            "exec_command",
            "apply_patch",
            "mcp__github__create_issue",
            "multi_agent_v1__spawn_agent",
            "multi_agent_v1__wait",
        ]
    );
    let ToolSpec::Function(issue) = &encoded[2] else {
        unreachable!();
    };
    // The namespace description carries context such as which server owns the tool.
    assert_eq!(
        issue.description,
        "Tools from mcp__github.\n\nCreate an issue."
    );
    assert_eq!(issue.defer_loading, None);
    let ToolSpec::Function(wait) = &encoded[4] else {
        unreachable!();
    };
    assert_eq!(wait.description, "Tools from multi_agent_v1.");
}

#[test]
fn freeform_tools_become_functions_with_one_input_string() {
    let tools = vec![ToolSpec::Freeform(freeform("apply_patch"))];
    let encoded = PortableToolNames::new(&tools).encode_tools(&tools);
    let ToolSpec::Function(apply_patch) = &encoded[0] else {
        panic!("apply_patch should be wrapped in a function");
    };

    assert!(!apply_patch.description.contains("FREEFORM"));
    assert!(apply_patch.description.contains("`input` string argument"));
    assert!(
        apply_patch
            .description
            .contains("start: \"*** Begin Patch\"")
    );
    assert!(apply_patch.description.contains("*** Update File:"));
    assert_eq!(
        serde_json::to_value(&apply_patch.parameters).expect("schema should serialize"),
        json!({
            "type": "object",
            "properties": {"input": {"type": "string", "description": "Raw apply_patch input."}},
            "required": ["input"],
            "additionalProperties": false,
        })
    );
}

#[test]
fn restore_maps_flat_calls_back_to_namespaced_and_freeform_calls() {
    let names = PortableToolNames::new(&sample_tools());

    assert_eq!(
        names.restore(function_call("mcp__github__create_issue", None, "{}")),
        function_call("create_issue", Some("mcp__github"), "{}")
    );
    // Instructions often spell namespaced tools with a dot; accept that too.
    assert_eq!(
        names.restore(function_call("multi_agent_v1.spawn_agent", None, "{}")),
        function_call("spawn_agent", Some("multi_agent_v1"), "{}")
    );
    assert_eq!(
        names.restore(function_call(
            "apply_patch",
            None,
            r#"{"input":"*** Begin Patch\n*** End Patch"}"#
        )),
        ResponseItem::CustomToolCall {
            encrypted_content: None,
            id: None,
            status: None,
            call_id: "call-1".to_string(),
            name: "apply_patch".to_string(),
            namespace: None,
            input: "*** Begin Patch\n*** End Patch".to_string(),
            internal_chat_message_metadata_passthrough: None,
        }
    );
    // Top-level and unknown functions pass through untouched.
    for name in ["exec_command", "not_a_tool"] {
        assert_eq!(
            names.restore(function_call(name, None, "{}")),
            function_call(name, None, "{}")
        );
    }
}

#[test]
fn restore_undoes_name_decoration_from_open_weight_models() {
    let names = PortableToolNames::new(&sample_tools());

    for (wire, name, namespace) in [
        ("functions.exec_command", "exec_command", None),
        ("exec_command:0", "exec_command", None),
        ("functions.exec_command:12", "exec_command", None),
        (" exec_command", "exec_command", None),
        (
            "functions.mcp__github__create_issue:0",
            "create_issue",
            Some("mcp__github"),
        ),
        (
            "mcp__github.create_issue:3",
            "create_issue",
            Some("mcp__github"),
        ),
    ] {
        assert_eq!(
            names.restore(function_call(wire, None, "{}")),
            function_call(name, namespace, "{}"),
            "{wire}"
        );
    }
    let restored = names.restore(function_call(
        "functions.apply_patch:1",
        None,
        r#"{"input":"*** Begin Patch"}"#,
    ));
    assert!(matches!(
        &restored,
        ResponseItem::CustomToolCall { name, input, .. }
            if name == "apply_patch" && input == "*** Begin Patch"
    ));
    // Names that do not lead to an advertised tool are left for the router to reject.
    for name in [
        "functions.rm",
        "exec_command:x",
        "exec_command:",
        "other.exec_command",
        "create_issue",
    ] {
        assert_eq!(
            names.restore(function_call(name, None, "{}")),
            function_call(name, None, "{}"),
            "{name}"
        );
    }
}

#[test]
fn restore_prefers_an_exact_name_over_a_cleaned_one() {
    let tools = vec![
        ToolSpec::Function(function("deploy", "")),
        ToolSpec::Function(function("deploy:1", "")),
    ];
    let names = PortableToolNames::new(&tools);

    assert_eq!(
        names.restore(function_call("deploy:1", None, "{}")),
        function_call("deploy:1", None, "{}")
    );
    assert_eq!(
        names.restore(function_call("deploy:2", None, "{}")),
        function_call("deploy", None, "{}")
    );
}

#[test]
fn restore_accepts_openai_shaped_calls() {
    let names = PortableToolNames::new(&sample_tools());
    let custom = |name: &str, namespace: Option<&str>| ResponseItem::CustomToolCall {
        encrypted_content: None,
        id: None,
        status: None,
        call_id: "call-1".to_string(),
        name: name.to_string(),
        namespace: namespace.map(str::to_string),
        input: "*** Begin Patch".to_string(),
        internal_chat_message_metadata_passthrough: None,
    };

    // A blank or default namespace is the same as none.
    for namespace in [None, Some(""), Some("functions")] {
        assert_eq!(
            names.restore(function_call(
                "apply_patch",
                namespace,
                r#"{"input":"*** Begin Patch"}"#
            )),
            custom("apply_patch", None)
        );
        assert_eq!(
            names.restore(custom("functions.apply_patch", namespace)),
            custom("apply_patch", None)
        );
    }
    // Native namespaced calls already have the router's shape.
    let native = function_call("create_issue", Some("mcp__github"), "{}");
    assert_eq!(names.restore(native.clone()), native);
}

#[test]
fn freeform_input_tolerates_common_argument_shapes() {
    for (arguments, expected) in [
        (r#"{"input":"patch"}"#, "patch"),
        (r#"{"patch":"patch"}"#, "patch"),
        (r#""patch""#, "patch"),
        ("*** Begin Patch", "*** Begin Patch"),
        (r#"{"input":1}"#, r#"{"input":1}"#),
    ] {
        assert_eq!(freeform_input(arguments), expected, "{arguments}");
    }
}

#[test]
fn encode_history_matches_the_advertised_names() {
    let names = PortableToolNames::new(&sample_tools());
    let mut input = vec![
        function_call("create_issue", Some("mcp__github"), "{}"),
        ResponseItem::CustomToolCall {
            encrypted_content: None,
            id: None,
            status: Some("completed".to_string()),
            call_id: "patch-1".to_string(),
            name: "apply_patch".to_string(),
            namespace: None,
            input: "*** Begin Patch".to_string(),
            internal_chat_message_metadata_passthrough: None,
        },
        ResponseItem::CustomToolCallOutput {
            id: None,
            call_id: "patch-1".to_string(),
            name: Some("apply_patch".to_string()),
            output: FunctionCallOutputPayload::from_text("Done!".to_string()),
            internal_chat_message_metadata_passthrough: None,
        },
        // A tool that is no longer registered still gets the deterministic flat name.
        function_call("old_tool", Some("retired"), "{}"),
    ];

    names.encode_history(&mut input);

    assert_eq!(
        serde_json::to_value(&input).expect("items should serialize"),
        json!([
            {"type": "function_call", "name": "mcp__github__create_issue", "arguments": "{}", "call_id": "call-1"},
            {"type": "function_call", "name": "apply_patch", "arguments": "{\"input\":\"*** Begin Patch\"}", "call_id": "patch-1"},
            {"type": "function_call_output", "call_id": "patch-1", "output": "Done!"},
            {"type": "function_call", "name": "retired__old_tool", "arguments": "{}", "call_id": "call-1"},
        ])
    );
}

#[test]
fn long_or_colliding_names_stay_unique_and_within_limits() {
    let long_namespace = format!("mcp__{}", "very_long_server_name_".repeat(4));
    let tools = vec![
        ToolSpec::Function(function("mcp__docs__search", "Top-level tool.")),
        namespace(
            "mcp__docs",
            vec![ResponsesApiNamespaceTool::Function(function("search", ""))],
        ),
        namespace(
            &long_namespace,
            vec![
                ResponsesApiNamespaceTool::Function(function("search_everything_a", "")),
                ResponsesApiNamespaceTool::Function(function("search_everything_b", "")),
            ],
        ),
    ];
    let names = PortableToolNames::new(&tools);
    let encoded = names.encode_tools(&tools);
    let wire_names = encoded.iter().map(ToolSpec::name).collect::<Vec<_>>();

    assert_eq!(wire_names[0], "mcp__docs__search");
    assert_ne!(wire_names[1], "mcp__docs__search");
    assert!(wire_names[1].starts_with("mcp__docs__search_"));
    assert!(
        wire_names
            .iter()
            .all(|name| name.len() <= MAX_PORTABLE_TOOL_NAME_LEN)
    );
    assert_eq!(
        wire_names.iter().collect::<HashSet<_>>().len(),
        wire_names.len(),
        "wire names must be unique: {wire_names:?}"
    );
    // Every wire name restores to its own tool.
    assert_eq!(
        names.restore(function_call(wire_names[1], None, "{}")),
        function_call("search", Some("mcp__docs"), "{}")
    );
    assert_eq!(
        names.restore(function_call(wire_names[3], None, "{}")),
        function_call("search_everything_b", Some(&long_namespace), "{}")
    );
}

#[tokio::test]
async fn interceptor_restores_streamed_tool_calls() {
    let names = PortableToolNames::new(&sample_tools());
    let stream: ModelResponseStream = futures::stream::iter(vec![
        Ok(ResponseEvent::OutputItemAdded(function_call(
            "mcp__github__create_issue",
            None,
            "",
        ))),
        Ok(ResponseEvent::OutputItemDone(function_call(
            "mcp__github__create_issue",
            None,
            "{}",
        ))),
    ])
    .boxed();

    let events = names
        .into_interceptor()
        .intercept(stream)
        .collect::<Vec<_>>()
        .await;

    assert!(matches!(
        &events[0],
        Ok(ResponseEvent::OutputItemAdded(ResponseItem::FunctionCall { namespace: Some(namespace), .. }))
            if namespace == "mcp__github"
    ));
    assert!(matches!(
        &events[1],
        Ok(ResponseEvent::OutputItemDone(ResponseItem::FunctionCall { name, namespace: Some(_), .. }))
            if name == "create_issue"
    ));
}

#[tokio::test]
async fn interceptor_fills_in_blank_arguments_only_when_the_call_is_done() {
    // Only plain functions: there is nothing to flatten, but calls still need cleaning.
    let names = PortableToolNames::new(&[ToolSpec::Function(function("list_agents", ""))]);
    assert!(!names.is_empty());
    let call = || function_call("functions.list_agents:0", None, "");
    let stream: ModelResponseStream = futures::stream::iter(vec![
        Ok(ResponseEvent::OutputItemAdded(call())),
        Ok(ResponseEvent::OutputItemDone(call())),
    ])
    .boxed();

    let arguments = names
        .into_interceptor()
        .intercept(stream)
        .map(|event| match event {
            Ok(ResponseEvent::OutputItemAdded(item) | ResponseEvent::OutputItemDone(item)) => {
                match item {
                    ResponseItem::FunctionCall {
                        name, arguments, ..
                    } => (name, arguments),
                    other => panic!("unexpected item {other:?}"),
                }
            }
            other => panic!("unexpected event {other:?}"),
        })
        .collect::<Vec<_>>()
        .await;

    assert_eq!(
        arguments,
        vec![
            ("list_agents".to_string(), String::new()),
            ("list_agents".to_string(), "{}".to_string()),
        ]
    );
}
