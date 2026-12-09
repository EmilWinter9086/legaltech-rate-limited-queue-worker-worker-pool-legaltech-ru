mod queue_worker;

use queue_worker::{InfraiError, QueueClient};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
struct MatterIntake {
    matter_id: String,
    document_id: String,
    deadline_days: i32,
    signed: bool,
}

#[derive(Debug, Serialize, PartialEq)]
enum Decision {
    SignedDocumentDelivered,
    FollowUpRequired,
    AwaitingSignature,
}

fn decide(matter: &MatterIntake) -> Decision {
    if matter.signed { Decision::SignedDocumentDelivered }
    else if matter.deadline_days <= 2 { Decision::FollowUpRequired }
    else { Decision::AwaitingSignature }
}

async fn process_one(client: &QueueClient, queue: &str) -> Result<(), InfraiError> {
    let Some(message) = client.consume(queue).await?.into_iter().next() else { return Ok(()) };
    let matter: MatterIntake = serde_json::from_value(message.payload)
        .map_err(|e| InfraiError::Decode(format!("matter payload: {e}")))?;
    let decision = decide(&matter);
    println!("matter={} document={} decision={decision:?}", matter.matter_id, matter.document_id);
    client.ack(queue, &message.message_id).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), InfraiError> {
    let queue = "legal-matter-intake";
    let client = QueueClient::from_env()?;
    client.create_queue(queue).await?;
    if let Err(error) = process_one(&client, queue).await {
        eprintln!("worker stopped: {error}");
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consumed_object_payload_is_followed_up() {
        let message: queue_worker::Message = serde_json::from_value(serde_json::json!({
            "message_id": "test-message",
            "payload": {
                "matter_id": "MAT-42",
                "document_id": "DOC-9",
                "deadline_days": 2,
                "signed": false
            }
        })).unwrap();
        let matter: MatterIntake = serde_json::from_value(message.payload).unwrap();
        assert_eq!(matter.matter_id, "MAT-42");
        assert_eq!(matter.document_id, "DOC-9");
        assert_eq!(decide(&matter), Decision::FollowUpRequired);
    }

    #[test]
    fn near_deadline_unsigned_matter_is_followed_up() {
        let matter = MatterIntake {
            matter_id: "MAT-42".into(),
            document_id: "DOC-9".into(),
            deadline_days: 2,
            signed: false,
        };
        assert_eq!(decide(&matter), Decision::FollowUpRequired);
    }
}
