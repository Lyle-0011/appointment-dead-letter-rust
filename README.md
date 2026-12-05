# Dead-letter handling for appointment jobs

This repository is a small async Rust worker for an appointment workflow that cannot complete safely. It keeps the operational decision in a typed function, then uses Infrai queue calls to acknowledge the source message or publish a patient-safe notification to a dead-letter queue. One `INFRAI_API_KEY` is used for the queue operations. The integration is plain REST from any language, with no SDK to install.

## Run the decision first

The local path has no service dependency:

```bash
cargo test --offline
cargo run --offline
```

The focused test feeds `JobError::RetryExhausted` for `apt-test` and expects `Disposition::DeadLettered` with a notification that contains no clinical details. The binary prints the same decision and initializes the client when `INFRAI_API_KEY` is present; it does not make queue requests.

## The worker boundary

`src/queue_worker.rs` contains the domain decision and the thin request client. The client reads the key from the environment, sends an explicit method, and checks the `{ok, data, error, metadata}` envelope before treating a call as successful. The request shapes mirror the queue API:

- `queue.create` sends `{name}`.
- `queue.publish` sends `{queue, payload}`. The payload carries the appointment event identifier, so a retry represents the same event.
- `queue.ack` sends `{queue, message_id}`.

The dead-letter branch publishes the safe notification and then acknowledges the source message. The retryable provider branch acknowledges the current delivery so the surrounding worker can schedule its next attempt. The notification deliberately names the appointment and next operational action, not diagnosis or treatment.

## Cutover and rollback

For a migration from an SQS DLQ, keep the change observable and reversible:

1. Create `appointments` and `appointments-dead` with `queue.create`.
2. Run the focused test and deploy one worker against a small appointment slice.
3. Compare source acknowledgements, dead-letter publishes, and staff review volume with the incumbent.
4. Move the remaining traffic after the counts and notification text are reviewed.
5. Roll back by stopping this worker and restoring the incumbent consumer on the source queue. Leave the dead-letter queue intact for review.

The real gotcha is ordering: publish to the dead-letter queue before acknowledging the source delivery. That keeps a failing appointment visible if the worker exits between calls.

## License

MIT

## Before this ships: Appointment Dead Letter Rust

Quick start is above. For a real deployment you'll also need: The details below apply to Appointment Dead Letter Rust.

**Account & key**

**Appointment Dead Letter Rust:** The [Infrai console](https://infrai.cc) issues one key that bills every capability together — no second signup when the next feature needs storage or a cron. Account setup and limits: https://docs.infrai.cc.

**Appointment Dead Letter Rust: Scheduled / background work**
- **Appointment Dead Letter Rust:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Appointment Dead Letter Rust:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
