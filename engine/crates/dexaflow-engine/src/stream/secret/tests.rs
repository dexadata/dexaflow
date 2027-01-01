use serde_json::json;

use super::*;

fn map(v: Value) -> Map<String, Value> {
    match v {
        Value::Object(m) => m,
        other => unreachable!("{other}"),
    }
}

#[test]
fn the_credentials_leave_the_extras_and_their_names_stay() {
    let mut extras = map(json!({
        "token": "t0k",
        "extra__aws__aws_session_token": "sess",
        "extra__google_cloud_platform__keyfile_dict": "{\"private_key\":\"pk\"}",
        "region_name": "us-east-1",
    }));
    let secrets = lift(&mut extras);
    assert_eq!(secrets["token"].expose(), "t0k");
    assert_eq!(secrets["extra__aws__aws_session_token"].expose(), "sess");
    assert_eq!(
        secrets["extra__google_cloud_platform__keyfile_dict"].expose(),
        "{\"private_key\":\"pk\"}"
    );
    assert_eq!(extras["region_name"], "us-east-1");
    assert_eq!(extras["token"], Value::Null);
    assert_eq!(extras.len(), 4);
    assert_eq!(secrets.len(), 3);
}

#[test]
fn a_key_file_may_be_an_object_and_a_token_that_is_not_text_is_not_one() {
    let mut extras = map(json!({"keyfile_dict": {"private_key": "pk"}, "token": 7}));
    let secrets = lift(&mut extras);
    assert_eq!(secrets["keyfile_dict"].expose(), r#"{"private_key":"pk"}"#);
    assert!(!secrets.contains_key("token"));
}

#[test]
fn wipe_empties_every_string_at_any_depth() {
    let mut v = json!({"a": "x", "b": ["y", {"c": "z"}], "n": 1});
    wipe(&mut v);
    assert_eq!(v, json!({"a": "", "b": ["", {"c": ""}], "n": 1}));
}
