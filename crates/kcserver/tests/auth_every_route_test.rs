//
// auth_every_route_test.rs
//
// Copyright (C) 2026 Posit Software, PBC. All rights reserved.
// Licensed under the Elastic License 2.0. See LICENSE.txt for license information.
//

//! Every operation of the API requires the server's bearer token when the
//! server has one, except `GET /status`, which answers a request without it
//! with the server's version only.

#[path = "common/mod.rs"]
mod common;

use common::mcp::{send, HttpResponse};
use common::test_utils::{cleanup_spawned_server, create_server_command, HandshakeListener};
use hyper::StatusCode;
use serde_json::Value;
use std::collections::BTreeSet;
use std::time::Duration;
use uuid::Uuid;

/// One operation of the API, as a test request.
struct Route {
    /// The operation ID in `kallichore.json`.
    operation: &'static str,
    method: &'static str,
    /// The path, with `{session_id}` or `{workspace_id}` to be filled in.
    path: &'static str,
    /// A body the operation accepts, so a refusal can't be a parse error.
    body: &'static str,
    /// The name the server logs a refusal of this operation under, or `None`
    /// for the one operation that is open by design.
    logged: Option<&'static str>,
}

const NEW_SESSION: &str = r#"{
    "session_id": "{session_id}",
    "argv": [],
    "display_name": "Auth Test",
    "language": "python",
    "working_directory": ".",
    "session_mode": "console",
    "input_prompt": ">>> ",
    "continuation_prompt": "... ",
    "username": "test",
    "env": [],
    "startup_environment": "none",
    "interrupt_mode": "signal"
}"#;

const CONNECTION_INFO: &str = r#"{
    "control_port": 1,
    "hb_port": 2,
    "iopub_port": 3,
    "ip": "127.0.0.1",
    "key": "not-a-key",
    "shell_port": 4,
    "signature_scheme": "hmac-sha256",
    "stdin_port": 5,
    "transport": "tcp"
}"#;

/// Every operation in `kallichore.json`. `shutdown-server` is last: with the
/// right token it ends the server.
const ROUTES: &[Route] = &[
    Route {
        operation: "list-sessions",
        method: "GET",
        path: "/sessions",
        body: "",
        logged: Some("list_sessions"),
    },
    Route {
        operation: "new-session",
        method: "PUT",
        path: "/sessions",
        body: NEW_SESSION,
        logged: Some("new_session"),
    },
    Route {
        operation: "get-session",
        method: "GET",
        path: "/sessions/{session_id}",
        body: "",
        logged: Some("get_session"),
    },
    Route {
        operation: "delete-session",
        method: "DELETE",
        path: "/sessions/{session_id}",
        body: "",
        logged: Some("delete_session"),
    },
    Route {
        operation: "start-session",
        method: "POST",
        path: "/sessions/{session_id}/start",
        body: "",
        logged: Some("start_session"),
    },
    Route {
        operation: "restart-session",
        method: "POST",
        path: "/sessions/{session_id}/restart",
        body: "",
        logged: Some("restart_session"),
    },
    Route {
        operation: "kill-session",
        method: "POST",
        path: "/sessions/{session_id}/kill",
        body: "",
        logged: Some("kill_session"),
    },
    Route {
        operation: "adopt-session",
        method: "PUT",
        path: "/sessions/{session_id}/adopt",
        body: CONNECTION_INFO,
        logged: Some("adopt_session"),
    },
    Route {
        operation: "connection-info",
        method: "GET",
        path: "/sessions/{session_id}/connection_info",
        body: "",
        logged: Some("connection_info"),
    },
    Route {
        operation: "interrupt-session",
        method: "POST",
        path: "/sessions/{session_id}/interrupt",
        body: "",
        logged: Some("interrupt_session"),
    },
    Route {
        operation: "channels-upgrade",
        method: "GET",
        path: "/sessions/{session_id}/channels",
        body: "",
        logged: Some("channels_upgrade"),
    },
    Route {
        operation: "execute-code",
        method: "POST",
        path: "/sessions/{session_id}/execute",
        body: r#"{"code": "1"}"#,
        logged: Some("execute_code"),
    },
    Route {
        operation: "get-session-history",
        method: "GET",
        path: "/sessions/{session_id}/history",
        body: "",
        logged: Some("get_session_history"),
    },
    Route {
        // Open by design: it is what a client polls to see that the server is
        // up. Without the token it answers the version only.
        operation: "server-status",
        method: "GET",
        path: "/status",
        body: "",
        logged: None,
    },
    Route {
        operation: "client-heartbeat",
        method: "POST",
        path: "/client_heartbeat",
        body: "{}",
        logged: Some("client_heartbeat"),
    },
    Route {
        operation: "get-server-configuration",
        method: "GET",
        path: "/server_configuration",
        body: "",
        logged: Some("get_server_configuration"),
    },
    Route {
        operation: "set-server-configuration",
        method: "POST",
        path: "/server_configuration",
        body: "{}",
        logged: Some("set_server_configuration"),
    },
    Route {
        operation: "register-mcp-workspace",
        method: "POST",
        path: "/mcp/workspaces",
        body: r#"{"display_name": "auth-test"}"#,
        logged: Some("register_mcp_workspace"),
    },
    Route {
        operation: "deregister-mcp-workspace",
        method: "DELETE",
        path: "/mcp/workspaces/{workspace_id}",
        body: "",
        logged: Some("deregister_mcp_workspace"),
    },
    Route {
        operation: "mcp-workspace-channel",
        method: "GET",
        path: "/mcp/workspaces/{workspace_id}/channel",
        body: "",
        // Upgraded in place ahead of the generated service on every transport.
        logged: Some("handle_mcp_workspace_channel_request"),
    },
    Route {
        operation: "shutdown-server",
        method: "POST",
        path: "/shutdown",
        body: "",
        logged: Some("shutdown_server"),
    },
];

/// Headers that ask for a websocket upgrade, so a channel route that skips
/// the token check would go as far as switching protocols.
fn upgrade_headers() -> Vec<(&'static str, String)> {
    vec![
        ("connection", "Upgrade".to_string()),
        ("upgrade", "websocket".to_string()),
        ("sec-websocket-version", "13".to_string()),
        ("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==".to_string()),
    ]
}

/// Send one route's request with the credential given.
async fn request(
    port: u16,
    route: &Route,
    session_id: &str,
    workspace_id: &str,
    authorization: Option<String>,
) -> StatusCode {
    send_route(port, route, session_id, workspace_id, authorization)
        .await
        .status
}

/// Send one route's request with the credential given, returning the whole
/// response.
async fn send_route(
    port: u16,
    route: &Route,
    session_id: &str,
    workspace_id: &str,
    authorization: Option<String>,
) -> HttpResponse {
    let path = route
        .path
        .replace("{session_id}", session_id)
        .replace("{workspace_id}", workspace_id);
    let body = route.body.replace("{session_id}", session_id);

    let mut headers = Vec::new();
    if let Some(value) = authorization {
        headers.push(("authorization", value));
    }
    if !body.is_empty() {
        headers.push(("content-type", "application/json".to_string()));
    }
    if route.path.ends_with("/channels") || route.path.ends_with("/channel") {
        headers.extend(upgrade_headers());
    }

    send(route.method, port, &path, &headers, &body).await
}

/// The names of the fields of a JSON object.
fn keys(body: &str) -> BTreeSet<String> {
    let value: Value =
        serde_json::from_str(body).unwrap_or_else(|e| panic!("Not JSON ({}): {}", e, body));
    value
        .as_object()
        .unwrap_or_else(|| panic!("Not an object: {}", body))
        .keys()
        .cloned()
        .collect()
}

#[test]
fn test_routes_cover_every_operation() {
    let spec: Value = serde_json::from_str(include_str!("../../../kallichore.json"))
        .expect("kallichore.json is not JSON");
    let mut in_spec = BTreeSet::new();
    for (path, operations) in spec["paths"].as_object().expect("No paths") {
        for (method, operation) in operations.as_object().expect("No operations") {
            let id = operation["operationId"]
                .as_str()
                .unwrap_or_else(|| panic!("No operationId for {} {}", method, path));
            in_spec.insert(format!("{} {} {}", method.to_uppercase(), path, id));
        }
    }
    let in_test: BTreeSet<String> = ROUTES
        .iter()
        .map(|r| format!("{} {} {}", r.method, r.path, r.operation))
        .collect();
    assert_eq!(
        in_spec, in_test,
        "The routes tested here are not the operations in kallichore.json"
    );
}

#[tokio::test]
async fn test_every_route_requires_the_bearer_token() {
    let dir = tempfile::tempdir().expect("Failed to create a temporary directory");
    let token_path = dir.path().join("token");
    let log_path = dir.path().join("kcserver.log");

    let server_token = Uuid::new_v4().simple().to_string();
    let wrong_token = Uuid::new_v4().simple().to_string();
    std::fs::write(&token_path, &server_token).expect("Failed to write the token file");

    let handshake = HandshakeListener::create().await;
    let handshake_path = handshake.path().to_string();
    let token_arg = token_path.to_string_lossy().to_string();
    let log_arg = log_path.to_string_lossy().to_string();
    let args = [
        "--port",
        "0",
        "--transport",
        "tcp",
        "--handshake-socket",
        &handshake_path,
        "--token",
        &token_arg,
        "--log-file",
        &log_arg,
    ];
    let child = create_server_command(&args)
        .spawn()
        .expect("Failed to start kcserver");
    let info = handshake
        .recv()
        .await
        .expect("Failed to receive the handshake payload");
    let port = info.port.expect("The handshake carries a port");

    let right = Some(format!("Bearer {}", server_token));
    let wrong = Some(format!("Bearer {}", wrong_token));
    let new_session = &ROUTES[1];
    assert_eq!(new_session.operation, "new-session");

    // A session that exists, so a route that skips the check would answer
    // with what it holds rather than "not found".
    let session_id = format!("auth-test-{}", Uuid::new_v4().simple());
    let status = request(port, new_session, &session_id, "", right.clone()).await;
    assert_eq!(status, StatusCode::OK, "Creating the session failed");

    // With the right token, the session can be read and its channels opened.
    for (operation, expected) in [
        ("list-sessions", StatusCode::OK),
        ("get-session", StatusCode::OK),
        ("channels-upgrade", StatusCode::SWITCHING_PROTOCOLS),
    ] {
        let route = ROUTES
            .iter()
            .find(|r| r.operation == operation)
            .expect("No such route");
        let status = request(port, route, &session_id, "", right.clone()).await;
        assert_eq!(status, expected, "{} with the right token", operation);
    }

    // A wrong token and no token are refused on every route but the open
    // one, which answers them. Collect every answer before asserting, so a
    // failure names all the routes at once.
    let mut not_refused = Vec::new();
    for route in ROUTES {
        for (label, credential) in [("wrong token", wrong.clone()), ("no token", None)] {
            // Each try of new-session names a session of its own.
            let id = if route.operation == "new-session" {
                format!("auth-test-{}", Uuid::new_v4().simple())
            } else {
                session_id.clone()
            };
            let status = request(port, route, &id, "no-such-workspace", credential).await;
            println!("{:28} {:12} {}", route.operation, label, status);
            let expected = match route.logged {
                Some(_) => StatusCode::UNAUTHORIZED,
                None => StatusCode::OK,
            };
            if status != expected {
                not_refused.push(format!(
                    "{} {} ({}): {}",
                    route.method, route.path, label, status
                ));
            }
        }
    }

    // The open route tells a request without the token that the server is up
    // and its version, and nothing else; the token gets the whole status.
    let server_status = ROUTES
        .iter()
        .find(|r| r.operation == "server-status")
        .expect("No such route");
    let version_only = BTreeSet::from(["version".to_string()]);
    let whole: BTreeSet<String> = [
        "sessions",
        "active",
        "busy",
        "idle_seconds",
        "busy_seconds",
        "uptime_seconds",
        "version",
        "process_id",
        "started",
        "server_id",
        "mcp",
    ]
    .iter()
    .map(|k| k.to_string())
    .collect();
    let mut status_answers = Vec::new();
    for (label, credential, expected) in [
        ("wrong token", wrong.clone(), &version_only),
        ("no token", None, &version_only),
        ("right token", right.clone(), &whole),
    ] {
        let response = send_route(port, server_status, "", "", credential).await;
        println!(
            "GET /status {:12} {} {}",
            label, response.status, response.body
        );
        if response.status != StatusCode::OK || &keys(&response.body) != expected {
            status_answers.push(format!("{}: {} {}", label, response.status, response.body));
        }
    }

    // The right token gets past authentication on every route. The session
    // and workspace named don't exist, except for the listing and creation,
    // so nothing is started, ended or changed.
    let mut refused = Vec::new();
    for route in ROUTES {
        let id = format!("no-such-session-{}", Uuid::new_v4().simple());
        let status = request(port, route, &id, "no-such-workspace", right.clone()).await;
        println!("{:28} {:12} {}", route.operation, "right token", status);
        if status == StatusCode::UNAUTHORIZED {
            refused.push(format!("{} {}", route.method, route.path));
        }
        if route.operation == "shutdown-server" {
            assert_eq!(status, StatusCode::OK, "The server did not shut down");
        }
    }

    let expected_refusals = ROUTES.iter().filter(|r| r.logged.is_some()).count() * 2;
    let mut log = String::new();
    for _ in 0..50 {
        log = std::fs::read_to_string(&log_path).unwrap_or_default();
        if log.matches("Rejecting").count() >= expected_refusals {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    cleanup_spawned_server(child);

    assert!(
        not_refused.is_empty(),
        "Routes that did not refuse a request without the right token:\n{}",
        not_refused.join("\n")
    );
    assert!(
        status_answers.is_empty(),
        "GET /status answered other fields than expected:\n{}",
        status_answers.join("\n")
    );
    assert!(
        refused.is_empty(),
        "Routes that refused the right token:\n{}",
        refused.join("\n")
    );

    // Each refusal is logged under its operation, without the token given.
    for logged in ROUTES.iter().filter_map(|r| r.logged) {
        let line = format!(
            "Rejecting {} request: the bearer token given is not valid",
            logged
        );
        assert!(log.contains(&line), "Not in the log: {}", line);
        let line = format!("Rejecting {} request: no bearer token given", logged);
        assert!(log.contains(&line), "Not in the log: {}", line);
    }
    assert_eq!(
        log.matches("Rejecting").count(),
        expected_refusals,
        "The log holds other refusals than the ones expected"
    );
    assert!(
        !log.contains(&wrong_token[..8]) && !log.contains(&server_token[..8]),
        "The log holds part of a token"
    );
}
