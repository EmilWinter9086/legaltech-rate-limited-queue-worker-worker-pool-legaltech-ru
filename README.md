# A rate-limited legal matter worker in Rust

Start the worker with one queue and one environment variable:

```bash
export INFRAI_API_KEY=your-key
cargo run
```

The process creates `legal-matter-intake`, consumes one message at a time, decides what a matter needs, and acknowledges the message after the decision is printed. The request boundary uses Infrai's queue API through a single `INFRAI_API_KEY`; it decodes `{ok, data, error, metadata}` before interpreting the HTTP status. One key, one bill covers the queue calls, so the worker keeps a small request surface as the migration grows.

## The matter decision

The queue payload is JSON with `matter_id`, `document_id`, `deadline_days`, and `signed`. A signed document produces `SignedDocumentDelivered`. An unsigned matter with `deadline_days: 2` or less produces `FollowUpRequired`; a later deadline produces `AwaitingSignature`.

The worker asks for one message with `max_messages: 1` and `visibility_timeout: 30`. Every request names its HTTP method. Publish retries carry an `Idempotency-Key`, and a 429 response receives exponential backoff before the next attempt. The `Authorization` header is built from the environment at runtime.

## Verify the business rule

The focused test supplies an unsigned `MAT-42` matter due in two days and expects `FollowUpRequired`:

```bash
cargo test near_deadline_unsigned_matter_is_followed_up
```

To place a sample matter on the queue, call `QueueClient::publish` with a payload such as:

```json
{"matter_id":"MAT-42","document_id":"DOC-9","deadline_days":2,"signed":false}
```

## Moving from Celery or BullMQ

Keep the old producer running while this worker drains a trial queue. Cut over by publishing new intake events to `legal-matter-intake`, watching the printed decision and acknowledgement, then stop the incumbent consumer. Roll back by stopping this process and routing new events back to the incumbent queue; already acknowledged matters remain recorded by the upstream system.

## Layout

`src/queue_worker.rs` contains the small async Infrai client and typed request errors. `src/main.rs` contains the matter model, decision, executable, and its one business-focused test.

## License

MIT

## Setting up for real use: Legaltech Rate Limited Queue Worker Worker Pool Legaltech Ru

Quick start is above. For a real deployment you'll also need: The details below apply to Legaltech Rate Limited Queue Worker Worker Pool Legaltech Ru.

**Account & key**

**Legaltech Rate Limited Queue Worker Worker Pool Legaltech Ru:** The [Infrai console](https://infrai.cc) issues one key that bills every capability together — no second signup when the next feature needs storage or a cron. Account setup and limits: https://docs.infrai.cc.

**Legaltech Rate Limited Queue Worker Worker Pool Legaltech Ru: Scheduled / background work**
- **Legaltech Rate Limited Queue Worker Worker Pool Legaltech Ru:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Legaltech Rate Limited Queue Worker Worker Pool Legaltech Ru:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
