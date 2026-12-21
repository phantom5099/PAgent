use crate::todo::encode_validated_todo_args;

#[test]
fn todo_write_rejects_duplicate_ids_after_trimming_whitespace() {
    assert!(
        encode_validated_todo_args(
            r#"{"todos":[{"id":"1","content":"a","status":"pending"},{"id":" 1 ","content":"b","status":"pending"}]}"#,
        )
        .is_err()
    );
}
