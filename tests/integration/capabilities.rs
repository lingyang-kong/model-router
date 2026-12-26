use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{Request, State},
    http::StatusCode,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::common::*;

#[tokio::test]
async fn configured_capabilities_override_provider_defaults_without_probes() {
    async fn source(
        State(requests): State<Arc<Mutex<Vec<String>>>>,
        request: Request,
    ) -> Json<Value> {
        requests
            .lock()
            .unwrap()
            .push(request.uri().path().to_owned());
        Json(json!({"data":[
            {"id":"worker", "capabilities":{"tool_search":true}},
            {"id":"other", "capabilities":{"images":false}}
        ], "paths":{"/v1/tools":{"get":{}}}}))
    }
    let root = tempfile::tempdir().unwrap();
    std::fs::write(
        root.path().join("donor.json"),
        json!({"models":[{
            "slug":"donor", "use_responses_lite":true, "supports_search_tool":true,
            "supports_reasoning_effort_updates":true, "input_modalities":["text","image"]
        }]})
        .to_string(),
    )
    .unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let source = serve(Router::new().fallback(source).with_state(requests.clone())).await;
    let gateway = serve_router_in(json!({
        "clients":{"openai":{"provider":"custom","format":"codex"}},
        "providers":{
            "donor":{"base_url":source.url,"auth":"none","catalog":{"file":"donor.json","format":"codex"}},
            "custom":{"base_url":source.url,"auth":"none","catalog":{"path":"/catalog","format":"openai"},
                "capabilities":{"tool_search":true,"responses_lite":true,"verbosity_default":"low"},
                "defaults":{"extends":{"provider":"donor","model":"donor"},
                    "capabilities":{"tool_search":false,"responses_lite":false,"history_notes":false}},
                "models":{"worker":{"capabilities":{"tool_search":true,"responses_lite":true}}}}
        },
        "routes":[{"method":"GET","path":"/models","action":"catalog"},{"action":"model"}]
    }), root.path()).await;
    let response = http_client()
        .get(format!("{}/models", gateway.url))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let catalog: Value = response.json().await.unwrap();
    let models = catalog["models"].as_array().unwrap();
    let worker = models.iter().find(|row| row["slug"] == "worker").unwrap();
    let other = models.iter().find(|row| row["slug"] == "other").unwrap();
    assert_eq!(worker["supports_search_tool"], true);
    assert_eq!(worker["use_responses_lite"], true);
    assert_eq!(other["supports_search_tool"], false);
    assert_eq!(other["use_responses_lite"], false);
    for model in [worker, other] {
        assert_eq!(model["default_verbosity"], "low");
        assert_eq!(model["supports_experimental_context"], false);
    }
    assert_eq!(other["supports_reasoning_effort_updates"], true);
    assert_eq!(other["input_modalities"], json!(["text", "image"]));
    assert_eq!(*requests.lock().unwrap(), vec!["/catalog"]);
}

async fn forwarded_http(
    client: &reqwest::Client,
    gateway: &Server,
    body: &Value,
    codex: bool,
) -> Value {
    let mut request = client.post(format!("{}/responses", gateway.url)).json(body);
    if codex {
        request = request.header("originator", "codex_cli_rs");
    }
    let response = request.send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let echoed: Value = response.json().await.unwrap();
    serde_json::from_str(echoed["body"].as_str().unwrap()).unwrap()
}

async fn assert_ws_request(
    gateway: &Server,
    hint: &str,
    provider: &str,
    mut body: Value,
    mut expected: Value,
) {
    let request = codex_ws_request(gateway, Some(hint));
    let (mut socket, _) = connect_async(request).await.unwrap();
    body["type"] = json!("response.create");
    socket
        .send(Message::Text(body.to_string().into()))
        .await
        .unwrap();
    let message = timeout(Duration::from_secs(2), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let echoed: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
    assert_eq!(echoed["provider"], provider);
    let received: Value = serde_json::from_str(echoed["body"].as_str().unwrap()).unwrap();
    expected["type"] = json!("response.create");
    assert_eq!(received, expected);
}

#[tokio::test]
async fn codex_filters_unsupported_search_in_fork_history() {
    let parent = Mock::new("parent", "search").serve().await;
    let worker = Mock::new("worker", "no-search").serve().await;
    let gateway = serve_router(json!({
        "clients":{"codex":{"provider":"parent"},"openai":{"provider":"parent"}},
        "providers":{
            "parent":{"base_url":parent.url,"auth":"none","capabilities":{"websocket":true},
                "models":{
                    "search":{"capabilities":{"web_search":true,"tool_search":true}},
                    "unknown":{}
                }},
            "worker":{"base_url":worker.url,"auth":"none","capabilities":{"websocket":true},
                "models":{
                    "no-search":{"capabilities":{"web_search":false,"tool_search":false}},
                    "web-only":{"capabilities":{"tool_search":false}},
                    "tool-only":{"capabilities":{"web_search":false}}
                }}
        },
        "routes":[{"path":"/responses","action":"model"}]
    }))
    .await;
    let hosted_search = json!({"type":"web_search"});
    let discovery = json!({"type":"tool_search","execution":"client"});
    let local_tools = json!([
        {"type":"function","name":"local_search","parameters":{"type":"object"}},
        {"type":"custom","name":"command"},
        {"type":"namespace","name":"local","tools":[]}
    ]);
    let mixed_declaration = json!({"type":"additional_tools","id":"at_mixed","role":"developer",
        "tools":[hosted_search,discovery,local_tools[0]]});
    let user_message = json!({"type":"message","role":"user","content":"web_search remains text"});
    let web_call = json!({"type":"web_search_call","id":"ws_parent","status":"completed"});
    let search_call = json!({"type":"tool_search_call","call_id":"discover",
        "arguments":{"query":"local search"}});
    let search_output =
        json!({"type":"tool_search_output","call_id":"discover","tools":[local_tools[0]]});
    let local_call = json!({"type":"function_call","name":"local_search","call_id":"local",
        "arguments":"{}"});
    let local_output = json!({"type":"function_call_output","call_id":"local","output":"found"});
    let reasoning = json!({"type":"reasoning","encrypted_content":"opaque"});
    let body = json!({
        "model":"no-search",
        "tool_choice":{"type":"tool_search"},
        "tools":[hosted_search,{"type":"web_search_preview"},discovery,
            local_tools[0],local_tools[1],local_tools[2]],
        "input":[mixed_declaration,{"type":"additional_tools","tools":[discovery]},
            user_message,web_call,search_call,search_output,local_call,local_output,reasoning]
    });
    let mut filtered = body.clone();
    filtered["tools"] = local_tools;
    filtered["tool_choice"] = json!("auto");
    let mut filtered_declaration = mixed_declaration.clone();
    filtered_declaration["tools"] = json!([filtered["tools"][0]]);
    filtered["input"] = json!([
        filtered_declaration,
        user_message,
        local_call,
        local_output,
        reasoning
    ]);

    let client = http_client();
    let post = async |body: &Value, codex| forwarded_http(&client, &gateway, body, codex).await;
    assert_eq!(post(&body, true).await, filtered);
    for model in ["search", "unknown"] {
        let mut request = body.clone();
        request["model"] = json!(model);
        assert_eq!(post(&request, true).await, request);
    }
    assert_eq!(post(&body, false).await, body);

    let mut web_only = body.clone();
    web_only["model"] = json!("web-only");
    let web_only = post(&web_only, true).await;
    assert_eq!(web_only["tool_choice"], "auto");
    assert_eq!(web_only["tools"][0], hosted_search);
    assert_eq!(
        web_only["input"][0]["tools"],
        json!([hosted_search, filtered["tools"][0]])
    );
    assert_eq!(web_only["input"][2], web_call);

    let mut tool_only = body.clone();
    tool_only["model"] = json!("tool-only");
    let tool_only = post(&tool_only, true).await;
    assert_eq!(tool_only["tool_choice"], body["tool_choice"]);
    assert_eq!(tool_only["tools"][0], discovery);
    assert_eq!(
        tool_only["input"][0]["tools"],
        json!([discovery, filtered["tools"][0]])
    );
    assert_eq!(tool_only["input"][3], search_call);
    assert_eq!(tool_only["input"][4], search_output);

    assert_ws_request(&gateway, "search", "worker", body, filtered).await;
}

#[tokio::test]
async fn codex_adapts_unsupported_replayed_items() {
    let local = Mock::new("local", "limited").serve().await;
    let gateway = serve_router(json!({
        "clients":{"codex":{"provider":"local"},"openai":{"provider":"local"}},
        "providers":{"local":{"base_url":local.url,"auth":"none","capabilities":{"websocket":true},
            "models":{"limited":{"capabilities":{"standalone_tool_output":false,"tool_call_namespace":false,"image_generation":false}},"native":{}}}},
        "routes":[{"path":"/responses","action":"model"}]
    })).await;
    let body = json!({
        "model":"limited",
        "tools":[{"type":"image_generation"},{"type":"function","name":"inspect","parameters":{"type":"object"}}],
        "input":[
            {"type":"additional_tools","tools":[{"type":"image_generation"},{"type":"function","name":"inspect","parameters":{"type":"object"}}]},
            {"type":"image_generation_call","id":"ig_1","status":"completed","result":"data"},
            {"type":"function_call_output","name":"automation","output":"scheduled result"},
            {"type":"function_call","name":"inspect","namespace":"scope","call_id":"fc1","arguments":"{}"},
            {"type":"function_call_output","name":"inspect","namespace":"scope","call_id":"fc1","output":"found"},
            {"type":"custom_tool_call","name":"apply","namespace":"scope","call_id":"ct1","input":"x"},
            {"type":"custom_tool_call_output","name":"apply","namespace":"scope","call_id":"ct1","output":"done"}
        ]
    });
    let client = http_client();
    let mut native = body.clone();
    native["model"] = json!("native");
    assert_eq!(
        forwarded_http(&client, &gateway, &native, true).await,
        native
    );
    let adapted = forwarded_http(&client, &gateway, &body, true).await;
    assert_eq!(adapted["tools"], json!([body["tools"][1]]));
    let input = adapted["input"].as_array().unwrap();
    assert_eq!(input.len(), 6);
    assert_eq!(input[0]["tools"], json!([body["input"][0]["tools"][1]]));
    assert_eq!(input[1]["type"], "message");
    assert_eq!(input[1]["role"], "tool");
    let content = input[1]["content"].to_string();
    assert!(content.contains("scheduled result"));
    assert!(content.contains("automation"));
    for (actual, original) in input[2..]
        .iter()
        .zip(&body["input"].as_array().unwrap()[3..])
    {
        let mut expected = original.clone();
        expected.as_object_mut().unwrap().remove("namespace");
        assert_eq!(actual, &expected);
    }
    assert_ws_request(&gateway, "limited", "local", body, adapted).await;
}
