//! Fuzzy matching is reserved for text edits. Compare actual JSON keys rather
//! than rendered delta paths, which can contain arbitrary dots and brackets.
use serde_json::Value;

type Compare = fn(&Value, &Value) -> bool;

fn array(a: &Value, b: &Value, compare: Compare) -> bool {
    matches!((a,b), (Value::Array(x),Value::Array(y)) if x.len()==y.len() &&
        x.iter().zip(y).all(|(l,r)| l==r || compare(l,r)))
}

fn object(a: &Value, b: &Value, compare: impl Fn(&str, &Value, &Value) -> bool) -> bool {
    matches!((a,b), (Value::Object(x),Value::Object(y)) if x.len()==y.len() &&
        x.iter().all(|(key,l)| y.get(key).is_some_and(|r| l==r || compare(key,l,r))))
}

fn strings(a: &Value, b: &Value) -> bool {
    a.is_string() && b.is_string()
}

fn block(a: &Value, b: &Value) -> bool {
    matches!(
        a.get("type").and_then(Value::as_str),
        Some("text" | "input_text" | "output_text")
    ) && object(a, b, |key, l, r| key == "text" && strings(l, r))
}

fn content(a: &Value, b: &Value) -> bool {
    strings(a, b) || array(a, b, block)
}

fn message(a: &Value, b: &Value) -> bool {
    !matches!(
        a.get("role").and_then(Value::as_str),
        Some("tool" | "function")
    ) && a.get("type").is_none_or(|t| t == "message")
        && object(a, b, |key, l, r| key == "content" && content(l, r))
}

pub(super) fn text_edit(a: &Value, b: &Value) -> bool {
    a != b
        && object(a, b, |key, l, r| match key {
            "messages" => array(l, r, message),
            "system" => content(l, r),
            "instructions" => strings(l, r),
            "input" => strings(l, r) || array(l, r, |x, y| strings(x, y) || message(x, y)),
            _ => false,
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{diff::diff_cassettes, Cassette, InteractionKind};
    use serde_json::json;

    #[test]
    fn replay_and_diff_agree_on_structural_changes() {
        let prompt = "give a detailed description of this item";
        let req = json!({"messages":[{"role":"user","content":prompt}],"input_format":"plain","model":"a","messages.content":"x"});
        let record = |body: Value| {
            let mut c = Cassette::new("test", 0.8);
            c.record_node(
                None,
                InteractionKind::LlmCompletion,
                prompt,
                &Value::Null,
                body,
                json!({}),
                1,
            );
            c
        };
        let baseline = record(req.clone());
        for key in [
            "/messages/0/role",
            "/model",
            "/input_format",
            "/messages.content",
        ] {
            let mut changed = req.clone();
            *changed.pointer_mut(key).unwrap() = json!("other");
            assert!(
                baseline
                    .match_request(
                        &None,
                        &InteractionKind::LlmCompletion,
                        prompt,
                        &Value::Null,
                        &changed
                    )
                    .is_err(),
                "{key}"
            );
            assert!(
                !diff_cassettes(&baseline, &record(changed)).is_compatible(),
                "{key}"
            );
        }
    }

    #[test]
    fn nested_text_only() {
        let req = |kind: &str, t: &str| json!({"input":[{"content":[{"type":kind,"text":t}]}]});
        assert!(text_edit(&req("input_text", "a"), &req("input_text", "b")));
        assert!(!text_edit(
            &req("tool_result", "a"),
            &req("tool_result", "b")
        ));
        assert!(!text_edit(&json!({"input":"a"}), &json!({"input":null})));
    }
}
