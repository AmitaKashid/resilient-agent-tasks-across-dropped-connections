# Security Notes

This repository is a portfolio/reference implementation, but it includes realistic security controls around push notifications.

## Implemented controls

- Push notifications are signed with HS256 JWTs.
- Tokens include issuer, audience, subject, expiry, not-before, issued-at, sequence id, and `jti`.
- The event payload is hash-bound through `event_hash`.
- The webhook receiver recomputes the canonical payload hash before accepting the notification.
- Replay protection persists processed `jti` values in SQLite until expiry.
- Notification delivery is outbox-backed, allowing retries without losing delivery intent.

## Not production-complete yet

For production use, add:

- HTTPS-only transport;
- asymmetric JWT signing or tenant-scoped secrets;
- authentication and authorization on task reads/subscriptions;
- admin endpoint protection;
- rate limiting for webhook registration;
- tenant isolation on storage tables;
- secret management through a vault or cloud secret manager;
- structured audit logs for all task and notification actions.

## Demo secret warning

The default secret in `.env.example` is intentionally insecure. Replace it before any real deployment.
