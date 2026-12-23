use std::fmt;
use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;

use crate::error::ExecutionError;

/// The outcome a caller waits for: the row its write produced once durable, or the reason it never did.
type Answer<T> = Result<T, ExecutionError>;

/// The sending half of one reply, wrapped in an `Option` so the first answer takes it and every later one
/// finds nothing left to send.
type AnswerSender<T> = oneshot::Sender<Answer<T>>;

/// The answer one request gets back, typed by what that request produces: the row its write left, accepted
/// once that write is durable, or a refusal with the reason it never became durable.
///
/// A task does not answer directly: it stages the answer as a side effect on its session, and the job runs
/// it only once that batch is settled — [`accept`](Self::accept) after the entry is appended, a refusal when
/// the reconcile wrote nothing. So a caller that hears "yes" cannot have been told about a write that never
/// landed; a reply dropped without an answer closes the channel, which is how every abandoned path reports
/// failure.
pub struct Reply<T> {
    sender: Arc<Mutex<Option<AnswerSender<T>>>>,
}

impl<T> Clone for Reply<T> {
    fn clone(&self) -> Self {
        Self {
            sender: Arc::clone(&self.sender),
        }
    }
}

impl<T> fmt::Debug for Reply<T> {
    /// What a reply carries is the channel, not data, so printing one says nothing about it.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Reply")
    }
}

impl<T> Reply<T> {
    /// A reply and the receiver the caller awaits.
    pub(crate) fn channel() -> (Self, oneshot::Receiver<Answer<T>>) {
        let (sender, receiver) = oneshot::channel();
        (
            Self {
                sender: Arc::new(Mutex::new(Some(sender))),
            },
            receiver,
        )
    }

    // TODO: accepted replies carry the writer-built row, so `resource_version` is still empty even
    // though projection and watchers receive the LSN stamped by the applier. Thread the appended
    // entry's LSN into replies so callers read the same revision the write produced.
    /// Tell the caller the write it asked for is durable, handing back the row it left. Only the commit
    /// boundary calls this, because only it knows the append got through.
    pub(crate) fn accept(&self, value: T) {
        self.send(Ok(value))
    }

    /// Tell the caller its request was refused, and why. Nothing was appended for it.
    pub fn reject(&self, error: ExecutionError) {
        self.send(Err(error))
    }

    /// Answer once: a second answer has no caller left to reach, and the first one is the true one.
    fn send(&self, answer: Answer<T>) {
        let taken = self
            .sender
            .lock()
            .expect("the reply lock is never poisoned")
            .take();
        if let Some(sender) = taken {
            // The caller may have gone; an answer nobody waits for is not an error.
            let _ = sender.send(answer);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::testing::{flow, flow_key};
    use spica_protocol::{
        Flow, FlowVersion, FlowVersionKind, ObjectMeta, ObjectName, ObjectRef, ObjectUid,
    };

    /// A version row of the same fixture, so the other request's type is exercised too.
    fn published() -> FlowVersion {
        let name = ObjectName::new("orders").expect("the fixture name is valid");
        let flow_ref = flow_key("orders");
        FlowVersion::new(
            ObjectMeta::<FlowVersionKind>::new(
                ObjectName::generated_version(name.base(), 1),
                ObjectUid::from(1u128),
                100,
                ObjectRef::new(flow_ref.name, ObjectUid::from(3u128)),
            ),
            1,
            r#"{"StartAt":"Init","States":{"Init":{"Type":"Pass","End":true}}}"#,
        )
        .expect("the fixture definition compiles")
    }

    /// The success answer arrives carrying the row the write left, which is what the caller reads.
    #[tokio::test]
    async fn accepting_answers_the_caller_with_the_row_it_wrote() {
        let (reply, answer) = Reply::channel();
        let row = flow("orders", 100);

        reply.accept(row.clone());

        assert_eq!(
            answer
                .await
                .expect("the answer arrived")
                .expect("the write is durable"),
            row,
            "the caller hears what its write left on the log"
        );
    }

    /// The channel is typed by the request: a publish's caller reads a version, not a flow.
    #[tokio::test]
    async fn a_publish_answers_with_the_version_it_wrote() {
        let (reply, answer) = Reply::channel();
        let row = published();

        reply.accept(row.clone());

        assert_eq!(
            answer
                .await
                .expect("the answer arrived")
                .expect("the write is durable"),
            row,
            "the caller hears the version its publish left"
        );
    }

    /// A refusal carries its reason, which is what lets the caller tell a taken name from a broken engine.
    #[tokio::test]
    async fn rejecting_carries_the_reason() {
        let (reply, answer) = Reply::<Flow>::channel();

        reply.reject(ExecutionError::AlreadyExists("Flow/orders".to_string()));

        let error = answer
            .await
            .expect("the answer arrived")
            .expect_err("a refusal is an error");
        assert!(matches!(error, ExecutionError::AlreadyExists(_)));
    }

    /// The first answer is the true one: a second one would say the opposite about the same request.
    #[tokio::test]
    async fn only_the_first_answer_reaches_the_caller() {
        let (reply, answer) = Reply::channel();

        reply.reject(ExecutionError::NotFound("Flow/orders".to_string()));
        reply.accept(flow("orders", 100));

        assert!(
            answer.await.expect("the answer arrived").is_err(),
            "the refusal stood"
        );
    }

    /// An unanswered reply is a failure, not a hang: this is the rule every path that gives up relies on.
    #[tokio::test]
    async fn an_unanswered_reply_closes_the_channel() {
        let (reply, answer) = Reply::<Flow>::channel();

        drop(reply);

        assert!(
            answer.await.is_err(),
            "a caller waiting on a reply nobody sent hears that it is gone"
        );
    }
}
