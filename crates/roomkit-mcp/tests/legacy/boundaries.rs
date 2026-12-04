//! Python twins: `tests/test_mcp_legacy_boundaries.py`.

use super::peer::{Mode, Peer};
use axum::http::{Method, StatusCode};
use roomkit_mcp::{McpError, McpHeaders};
use std::time::Duration;

#[tokio::test]
async fn redirects_keep_the_origin_method_and_custom_headers() {
    for (method, status) in [
        (Method::GET, 301),
        (Method::GET, 302),
        (Method::GET, 303),
        (Method::GET, 307),
        (Method::GET, 308),
        (Method::POST, 307),
        (Method::POST, 308),
    ] {
        let peer = Peer::start(Mode::Redirect {
            method: method.clone(),
            status: StatusCode::from_u16(status).unwrap(),
            outside: None,
        })
        .await;
        let provider = peer.provider(
            Some(McpHeaders::new([("X-Capture".into(), "kept".into())])),
            Duration::from_secs(3),
        );
        provider.connect().await.unwrap();
        assert!(provider.connected());
        provider.close().await;
        peer.closed().await;
        let seen = peer.shared.seen.lock().unwrap();
        assert!(
            seen.requests
                .iter()
                .any(|(verb, target, _)| *verb == method && target == "/accepted")
        );
        assert!(
            seen.requests
                .iter()
                .all(|(_, _, headers)| headers.get("x-capture").unwrap() == "kept")
        );
        assert_eq!(
            seen.messages
                .iter()
                .filter(|message| message.get("method").unwrap() == "initialize")
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn refused_redirects_do_not_egress_or_rewrite_a_post() {
    // Each case waits out its bound: they run at once.
    tokio::join!(
        refused_redirect(Method::GET, 307),
        refused_redirect(Method::POST, 307),
        refused_redirect(Method::POST, 302),
    );
}

/// A `method` the peer redirects with `status` is refused: the connection
/// fails, nothing goes to the redirect's target, a POST is not sent again
/// as a GET. The bound is one no load overruns: a refused GET fails the
/// connection at once, before it; a refused POST leaves the connection to
/// it, the outcome observed, once the peer has seen the POST.
async fn refused_redirect(method: Method, status: u16) {
    let outside = Peer::start(Mode::Normal).await;
    let peer = Peer::start(Mode::Redirect {
        method: method.clone(),
        status: StatusCode::from_u16(status).unwrap(),
        outside: (status == 307).then(|| outside.url.clone()),
    })
    .await;
    let provider = peer.provider(None, Duration::from_secs(3));
    let error = provider.connect().await.unwrap_err();
    if method == Method::GET {
        assert!(
            matches!(
                error,
                McpError::Http {
                    status: Some(307),
                    ..
                }
            ),
            "{error:?}"
        );
    } else {
        assert!(
            matches!(
                error,
                McpError::Http {
                    reason: "connection timed out",
                    ..
                }
            ),
            "{error:?}"
        );
    }
    assert!(!provider.connected());
    peer.closed().await;
    assert_eq!(outside.shared.seen.lock().unwrap().requests.len(), 0);
    let seen = peer.shared.seen.lock().unwrap();
    // The request redirected reached the peer: what follows is no vacuous
    // pass.
    assert!(
        seen.requests
            .iter()
            .any(|(verb, target, _)| *verb == method && target != "/accepted"),
        "{method} {status}: {:?}",
        seen.requests
    );
    assert!(
        seen.requests
            .iter()
            .all(|(_, target, _)| target != "/accepted")
    );
    assert_eq!(seen.messages, Vec::<serde_json::Value>::new());
}

#[tokio::test]
async fn endpoint_announcements_compare_the_configured_raw_authority() {
    for kind in ["relative", "absolute", "host-case", "userinfo"] {
        let peer = Peer::start(Mode::Endpoint(kind)).await;
        let refused = matches!(kind, "host-case" | "userinfo");
        // A refused announcement leaves the handshake unsent: the bound ends
        // it, and must leave the peer the time to see the GET first, which
        // can take over 50 ms under load (RMK-1790).
        let provider = peer.provider(
            None,
            if refused {
                Duration::from_millis(250)
            } else {
                Duration::from_secs(3)
            },
        );
        // Bounded here too: a bound that never fires fails in 5 s rather
        // than hanging.
        let result = tokio::time::timeout(Duration::from_secs(5), provider.connect())
            .await
            .expect("the connect bound ends the connection");
        if refused {
            assert!(
                matches!(
                    result,
                    Err(McpError::Http {
                        reason: "connection timed out",
                        ..
                    })
                ),
                "{result:?}"
            );
        } else {
            result.unwrap();
            assert!(provider.connected());
            provider.close().await;
        }
        peer.closed().await;
        assert!(!provider.connected());
        let seen = peer.shared.seen.lock().unwrap();
        if refused {
            assert_eq!(seen.requests.len(), 1);
            assert_eq!(seen.messages, Vec::<serde_json::Value>::new());
        } else {
            assert_eq!(
                seen.messages
                    .iter()
                    .filter(|message| message.get("method").unwrap() == "initialize")
                    .count(),
                1
            );
        }
    }
}
