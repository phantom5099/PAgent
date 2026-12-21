use tokio_util::sync::CancellationToken;

use crate::{
    AskAnswer, AskCommitOutcome, AskUserOutcome, AskUserReply, PendingQuestion,
    ask::parse_and_validate_questions,
};

#[test]
fn ask_user_rejects_invalid_question_schemas_before_registering() {
    for input in [
        r#"{"questions":[{"id":"private-id","prompt":"why","questionType":"text","options":["x"]}]}"#,
        r#"{"questions":[{"id":"private-id","prompt":"pick","questionType":"single"}]}"#,
        r#"{"questions":[{"id":"private-id","prompt":"a","questionType":"text"},{"id":" private-id ","prompt":"b","questionType":"text"}]}"#,
        r#"{"questions":[{"id":"q1","prompt":"why","questionType":"private-type"}]}"#,
        r#"{"questions":"private-input"}"#,
    ] {
        let reason = parse_and_validate_questions(input).unwrap_err();
        assert!(!reason.contains("private-"));
    }
}

fn answer(id: &str, values: &[&str]) -> AskAnswer {
    AskAnswer {
        id: id.to_owned(),
        values: values.iter().map(|s| (*s).to_owned()).collect(),
    }
}

#[tokio::test]
async fn invalid_answers_do_not_consume_the_question() {
    let questions = parse_and_validate_questions(
        r#"{"questions":[{"id":"q_single","prompt":"pick one","questionType":"single","options":["A","B"]},{"id":"q_multi","prompt":"pick many","questionType":"multiple","options":["X","Y"]},{"id":"q_text","prompt":"explain","questionType":"text"}]}"#,
    )
    .unwrap();

    let cancel = CancellationToken::new();
    let (mut pending, wait) = PendingQuestion::new("call-ask-1", questions, &cancel);
    for bad in [
        vec![answer("private-id", &["A"])],
        vec![answer("q_single", &["A"])],
        vec![answer("q_single", &["A"]), answer("q_single", &["B"])],
        vec![
            answer("q_single", &["private-answer"]),
            answer("q_multi", &["X"]),
            answer("q_text", &["ok"]),
        ],
        vec![
            answer("q_single", &["A"]),
            answer("q_multi", &["X", "Y"]),
            answer("q_text", &["   "]),
        ],
    ] {
        assert!(matches!(
            pending.try_commit(AskUserReply::Answered(bad)),
            AskCommitOutcome::InvalidAnswer(reason) if !reason.contains("private-") && !reason.contains("q_")
        ));
    }

    assert_eq!(
        pending.try_commit(AskUserReply::Answered(vec![
            answer("q_single", &["B"]),
            answer("q_multi", &["X", "Y"]),
            answer("q_text", &["because"]),
        ])),
        AskCommitOutcome::Committed
    );

    cancel.cancel();
    assert!(matches!(wait.await, Some(AskUserOutcome::Answered(list)) if list.len() == 3));
}

#[tokio::test]
async fn a_withdrawn_question_cannot_accept_a_late_answer() {
    let cancel = CancellationToken::new();
    let (mut pending, wait) = PendingQuestion::new("withdraw", vec![], &cancel);
    cancel.cancel();
    assert_eq!(wait.await, None);
    assert_eq!(
        pending.try_commit(AskUserReply::Cancelled),
        AskCommitOutcome::NotFound
    );
}
