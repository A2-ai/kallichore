//
// auth_log_test.rs
//
// Copyright (C) 2026 Posit Software, PBC. All rights reserved.
// Licensed under the Elastic License 2.0. See LICENSE.txt for license information.
//

//! A request that fails authentication is logged without the credential it
//! carried.

#[path = "common/mod.rs"]
mod common;

use common::mcp::post;
use common::test_utils::{cleanup_spawned_server, create_server_command, HandshakeListener};
use hyper::StatusCode;
use std::time::Duration;
use uuid::Uuid;

/// Every run of `len` characters of `value` that appears in `text`.
fn fragments_in(text: &str, value: &str, len: usize) -> Vec<String> {
    let chars: Vec<char> = value.chars().collect();
    chars
        .windows(len)
        .map(|w| w.iter().collect::<String>())
        .filter(|fragment| text.contains(fragment.as_str()))
        .collect()
}

#[tokio::test]
async fn test_rejected_bearer_token_is_not_logged() {
    let dir = tempfile::tempdir().expect("Failed to create a temporary directory");
    let token_path = dir.path().join("token");
    let log_path = dir.path().join("kcserver.log");

    // The server's own token, and a different one a client sends by mistake.
    let server_token = Uuid::new_v4().simple().to_string();
    let wrong_token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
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
    let path = "/sessions/no-such-session/interrupt";

    // The right token gets past authentication (there is no such session).
    let response = post(
        port,
        path,
        &[("authorization", format!("Bearer {}", server_token))],
        "",
    )
    .await;
    assert_eq!(response.status, StatusCode::NOT_FOUND, "{}", response.body);

    // A wrong bearer token, a credential of another scheme and no credential
    // at all are refused.
    let refused: [&[(&str, String)]; 3] = [
        &[("authorization", format!("Bearer {}", wrong_token))],
        &[("authorization", format!("Basic {}", wrong_token))],
        &[],
    ];
    for headers in refused {
        let response = post(port, path, headers, "").await;
        assert_eq!(
            response.status,
            StatusCode::UNAUTHORIZED,
            "{}",
            response.body
        );
    }

    // Wait until the refusals are in the log, so the checks below read a log
    // that holds them.
    let mut log = String::new();
    for _ in 0..50 {
        log = std::fs::read_to_string(&log_path).unwrap_or_default();
        if log.matches("Rejecting").count() >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    cleanup_spawned_server(child);

    println!("Server log:\n{}", log);

    // No eight characters in a row of either token reach the log.
    let leaked = fragments_in(&log, &wrong_token, 8);
    assert!(
        leaked.is_empty(),
        "The log holds parts of the rejected token: {:?}",
        leaked
    );
    let leaked = fragments_in(&log, &server_token, 8);
    assert!(
        leaked.is_empty(),
        "The log holds parts of the server's token: {:?}",
        leaked
    );

    assert!(
        log.contains("Rejecting interrupt_session request: the bearer token given is not valid"),
        "The refusal of the wrong token was not logged"
    );
    assert_eq!(
        log.matches("Rejecting interrupt_session request: no bearer token given")
            .count(),
        2,
        "The refusals of the requests without a bearer token were not logged"
    );
}
