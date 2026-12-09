use reqwest::{Client, StatusCode};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::env;
use std::time::Duration;

const BASE_URL: &str = "https://api.infrai.cc";

#[derive(Debug)]
pub enum InfraiError {
    MissingKey,
    Transport(String),
    Api { status: u16, code: String, message: String },
    Decode(String),
}

impl std::fmt::Display for InfraiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingKey => write!(f, "INFRAI_API_KEY is not set"),
            Self::Transport(message) => write!(f, "transport error: {message}"),
            Self::Api { status, code, message } => write!(f, "Infrai rejected request ({status}, {code}): {message}"),
            Self::Decode(message) => write!(f, "invalid Infrai envelope: {message}"),
        }
    }
}

impl std::error::Error for InfraiError {}

#[derive(Debug, Deserialize)]
struct Envelope<T> {
    ok: bool,
    data: Option<T>,
    error: Option<ApiError>,
}

#[derive(Debug, Deserialize)]
struct ApiError {
    code: Option<String>,
    message: Option<String>,
    hint: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Message {
    pub message_id: String,
    pub payload: serde_json::Value,
}

#[derive(Debug, Serialize)]
struct QueueName<'a> {
    name: &'a str,
}

#[derive(Debug, Serialize)]
struct ConsumeRequest<'a> {
    queue: &'a str,
    max_messages: u32,
    visibility_timeout: u32,
}

#[derive(Debug, Deserialize)]
struct ConsumeData {
    items: Vec<Message>,
    next_cursor: Option<String>,
}

#[derive(Debug, Serialize)]
struct PublishRequest<'a> {
    queue: &'a str,
    payload: serde_json::Value,
}

#[derive(Debug, Serialize)]
struct MessageAction<'a> {
    queue: &'a str,
    message_id: &'a str,
}

pub struct QueueClient {
    http: Client,
    key: String,
}

impl QueueClient {
    pub fn from_env() -> Result<Self, InfraiError> {
        let key = env::var("INFRAI_API_KEY").map_err(|_| InfraiError::MissingKey)?;
        Ok(Self { http: Client::new(), key })
    }

    async fn request<T: DeserializeOwned, B: Serialize>(
        &self,
        method: reqwest::Method,
        path: &str,
        body: &B,
        idempotency_key: Option<&str>,
    ) -> Result<T, InfraiError> {
        for attempt in 0..4u32 {
            let mut request = self.http
                .request(method.clone(), format!("{BASE_URL}{path}"))
                .header("Authorization", format!("Bearer {}", self.key))
                .json(body);
            if let Some(value) = idempotency_key {
                request = request.header("Idempotency-Key", value);
            }
            let response = request.send().await.map_err(|e| InfraiError::Transport(e.to_string()))?;
            let status = response.status();
            let bytes = response.bytes().await.map_err(|e| InfraiError::Transport(e.to_string()))?;
            let envelope: Envelope<T> = serde_json::from_slice(&bytes)
                .map_err(|e| InfraiError::Decode(e.to_string()))?;
            if envelope.ok {
                return envelope.data.ok_or_else(|| InfraiError::Decode("successful response has no data".into()));
            }
            let error = envelope.error.unwrap_or(ApiError { code: None, message: None, hint: None });
            if status == StatusCode::TOO_MANY_REQUESTS && attempt < 3 {
                tokio::time::sleep(Duration::from_millis(250 * 2u64.pow(attempt))).await;
                continue;
            }
            return Err(InfraiError::Api {
                status: status.as_u16(),
                code: error.code.unwrap_or_else(|| "UNKNOWN".into()),
                message: error.message.or(error.hint).unwrap_or_else(|| "request rejected".into()),
            });
        }
        unreachable!()
    }

    pub async fn create_queue(&self, name: &str) -> Result<serde_json::Value, InfraiError> {
        self.request(reqwest::Method::POST, "/v1/queue/create", &QueueName { name }, Some(name)).await
    }

    pub async fn publish(&self, queue: &str, payload: &str, message_key: &str) -> Result<serde_json::Value, InfraiError> {
        let payload: serde_json::Value = serde_json::from_str(payload)
            .map_err(|e| InfraiError::Decode(format!("publish payload: {e}")))?;
        self.request(reqwest::Method::POST, "/v1/queue/publish", &PublishRequest { queue, payload }, Some(message_key)).await
    }

    pub async fn consume(&self, queue: &str) -> Result<Vec<Message>, InfraiError> {
        let data: ConsumeData = self.request(reqwest::Method::POST, "/v1/queue/consume", &ConsumeRequest { queue, max_messages: 1, visibility_timeout: 30 }, None).await?;
        Ok(data.items)
    }

    pub async fn ack(&self, queue: &str, message_id: &str) -> Result<serde_json::Value, InfraiError> {
        self.request(reqwest::Method::POST, "/v1/queue/ack", &MessageAction { queue, message_id }, None).await
    }

    pub async fn nack(&self, queue: &str, message_id: &str) -> Result<serde_json::Value, InfraiError> {
        self.request(reqwest::Method::POST, "/v1/queue/nack", &MessageAction { queue, message_id }, None).await
    }
}
