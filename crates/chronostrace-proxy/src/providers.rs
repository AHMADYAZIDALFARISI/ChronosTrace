//! Routes with request identity outside the JSON body. Keep the wire body
//! unchanged and use an envelope for exact-only recording and replay.
use super::*;
use axum::http::Uri;

const GEMINI: &str = "/v1beta/models/";

fn gemini_path(uri: &Uri) -> Option<&str> {
    let (model, action) = uri.path().strip_prefix(GEMINI)?.split_once(':')?;
    if model.is_empty()
        || model.len() > 128
        || !model.starts_with(|c: char| c.is_ascii_alphanumeric())
        || !model
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
    {
        return None;
    }
    match (action, uri.query()) {
        ("generateContent", None) | ("streamGenerateContent", Some("alt=sse")) => {
            Some(uri.path_and_query()?.as_str())
        }
        _ => None,
    }
}

pub(super) fn envelope(path: &str, body: Value) -> Value {
    // Long endpoint names may themselves be redacted. Retain a separate
    // fingerprint in short segments so different routes cannot alias.
    let digest = chronostrace_core::sha256_canonical_json(&json!(path));
    let segments: Vec<_> = (0..64).step_by(16).map(|i| &digest[i..i + 16]).collect();
    json!({"model":path,"_chronostrace_route":segments,"_chronostrace_body":body})
}

pub(super) fn native(path: &str) -> bool {
    path.starts_with(GEMINI) || matches!(path, "/api/chat" | "/api/generate")
}

pub(super) fn routes(
    mut router: Router<Arc<Mutex<ProxyState>>>,
    guard: bool,
) -> Router<Arc<Mutex<ProxyState>>> {
    for route in ["/v1beta/models/:operation", "/api/chat", "/api/generate"] {
        router = router.route(
            route,
            post(
                move |State(state), uri: Uri, headers: HeaderMap, Json(body): Json<Value>| {
                    handle(state, uri, headers, body, guard)
                },
            ),
        );
    }
    router
}

async fn handle(
    state: Arc<Mutex<ProxyState>>,
    uri: Uri,
    headers: HeaderMap,
    body: Value,
    guard: bool,
) -> Response {
    if guard && !is_allowed_loopback_host(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    if !body.is_object() {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let path = if uri.path().starts_with(GEMINI) {
        let Some(path) = gemini_path(&uri) else {
            return (
                StatusCode::BAD_REQUEST,
                "Use generateContent or streamGenerateContent?alt=sse with header authentication",
            )
                .into_response();
        };
        path
    } else {
        if uri.query().is_some() || body.get("stream") != Some(&Value::Bool(false)) {
            return (
                StatusCode::BAD_REQUEST,
                "Ollama requires explicit stream: false and no query",
            )
                .into_response();
        }
        uri.path()
    };
    dispatch(state, InteractionKind::LlmCompletion, path, headers, body).await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_supported_provider_paths() {
        for suffix in [
            "demo:generateContent?key=denied",
            "demo:streamGenerateContent",
            "a%2Fb:generateContent",
            "..:generateContent",
            "model:other",
            "demo:streamGenerateContent?alt=sse&extra=1",
        ] {
            assert!(gemini_path(&format!("{GEMINI}{suffix}").parse().unwrap()).is_none());
        }
        for suffix in [
            "gemini-2.5-flash:generateContent",
            "model_1:streamGenerateContent?alt=sse",
        ] {
            let path = format!("{GEMINI}{suffix}");
            assert_eq!(gemini_path(&path.parse().unwrap()), Some(path.as_str()));
        }
    }
}

#[cfg(test)]
mod integration {
    use super::*;

    async fn serve(app: Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{address}")
    }

    #[tokio::test]
    async fn routes_isolate_models_and_keep_auth_out_of_cassettes() {
        let upstream = serve(
            Router::new()
                .route(
                    "/v1beta/models/:operation",
                    post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                        assert_eq!(headers["x-goog-api-key"], "test-key-only");
                        assert!(body.get("_chronostrace_body").is_none());
                        Json(json!({"ok":true}))
                    }),
                )
                .route(
                    "/api/chat",
                    post(|headers: HeaderMap, Json(body): Json<Value>| async move {
                        assert!(!headers.contains_key("x-goog-api-key"));
                        assert_eq!(body["stream"], false);
                        Json(json!({"ok":true}))
                    }),
                ),
        )
        .await;
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let state = Arc::new(Mutex::new(ProxyState {
            cassette: Cassette::new("adapter", 0.85),
            current_parent_id: None,
            sessions: HashMap::new(),
            scrubber: SecretScrubber::new(),
            chaos: None,
            upstream: Some(UpstreamTarget {
                base_url: upstream,
                client: client.clone(),
            }),
            session_locks: SessionLocks::default(),
        }));
        let url = serve(build_router(state.clone())).await;
        let send = |path: &str| {
            client
                .post(format!("{url}{path}"))
                .header("x-goog-api-key", "test-key-only")
        };
        let gemini = "/v1beta/models/demo:generateContent";
        let req = json!({"contents":[{"parts":[{"text":"hello"}]}]});
        let local = json!({"stream":false,"model":"local","messages":[]});
        assert_eq!(
            send("/api/chat").json(&req).send().await.unwrap().status(),
            400
        );
        assert_eq!(
            send("/v1beta/models/demo:generateContent?key=x")
                .json(&req)
                .send()
                .await
                .unwrap()
                .status(),
            400
        );
        assert_eq!(
            send(gemini)
                .header("host", "outside.invalid")
                .json(&req)
                .send()
                .await
                .unwrap()
                .status(),
            403
        );
        for record in [true, false] {
            if !record {
                {
                    let mut g = state.lock().unwrap();
                    assert_eq!(g.cassette.nodes.len(), 2);
                    assert!(!serde_json::to_string(&g.cassette)
                        .unwrap()
                        .contains("test-key-only"));
                    g.upstream = None;
                    g.current_parent_id = None;
                }
                assert_eq!(
                    send("/v1beta/models/other:generateContent")
                        .json(&req)
                        .send()
                        .await
                        .unwrap()
                        .status(),
                    412
                );
            }
            for (route, body) in [(gemini, &req), ("/api/chat", &local)] {
                let response = send(route).json(body).send().await.unwrap();
                assert_eq!(response.status(), 200);
                assert_eq!(response.json::<Value>().await.unwrap()["ok"], true);
            }
        }
    }
}
