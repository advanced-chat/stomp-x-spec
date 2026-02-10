# STOMP-X Protocol Specification

Status: Draft
Intended Status: Informational
Date: 2026-02-10

## Abstract

STOMP-X is a convention layer on top of STOMP 1.2 for event APIs over WebSocket
transports. It standardizes session headers, destinations, event envelopes, relay request-reply
flows, action invocation, acknowledgement behavior, and structured error delivery.

This document defines wire-level interoperability requirements for STOMP-X clients and servers. It
does not change STOMP command framing, escaping rules, or core semantics from STOMP 1.2.

## 1. Introduction

STOMP 1.2 is intentionally minimal. STOMP-X adds application conventions so clients can interact
with asynchronous APIs in a predictable way across products and languages.

STOMP-X introduces:
- A canonical set of CONNECT headers for user/session context.
- Destination namespaces for actions, relays, broadcast topics, and user queues.
- A mandatory event envelope format for MESSAGE payloads.
- A one-shot relay interaction model on top of SUBSCRIBE.
- Correlatable structured error delivery on a user queue.

## 2. Conventions and Terminology

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT", "SHOULD", "SHOULD NOT",
"RECOMMENDED", "MAY", and "OPTIONAL" are to be interpreted as described in RFC 2119.

Terminology:
- Client: A STOMP endpoint initiating CONNECT/STOMP.
- Server: A STOMP endpoint returning CONNECTED and MESSAGE.
- Resource: A JSON domain object carried in an event envelope.
- Event: A JSON object with `type` and `resource`.
- Action: A state-changing command sent via SEND to `/application/...`.
- Relay: A request-reply pattern using SUBSCRIBE to a `.relay` destination.

## 3. Transport and Endpoint Discovery

### 3.1 Supported Transport Forms

Servers MAY expose STOMP-X over:
- Native WebSocket endpoints.
- SockJS-compatible HTTP endpoints that upgrade to STOMP sessions.

### 3.2 Endpoint Paths

Servers MUST expose:
- `/stomp-x/websocket` (native WebSocket).
- `/stomp-x` (SockJS base path).

Servers MAY expose compatibility aliases (for example `/rtm` and `/rtm/websocket`).

### 3.3 API Key Carriage

If API keys are required, servers SHOULD accept one or more of:
- Query parameter `api-key`.
- HTTP header `Api-Key`.

## 4. STOMP Version and Heartbeats

### 4.1 Version Negotiation

Clients MUST advertise `accept-version:1.2` in CONNECT or STOMP. Servers MUST negotiate STOMP 1.2
for STOMP-X sessions.

### 4.2 Heartbeats

Clients SHOULD send `heart-beat`. Servers MAY adjust negotiated values in CONNECTED.

## 5. Session Establishment

### 5.1 Required CONNECT Headers

Clients MUST send:
- `StompX-User`
- `StompX-User-Agent`

If either required header is missing, the server MUST reject the session with STOMP ERROR and close
the connection.

### 5.2 Optional CONNECT Headers

Clients MAY send:
- `StompX-Auth-Params`
- `StompX-Auth-Session-ID`
- `StompX-Auth-Challenge-Token`

### 5.3 Auth Params Encoding

`StompX-Auth-Params` SHOULD contain Base64-encoded JSON.

### 5.4 CONNECTED Response

Servers MUST respond with CONNECTED and include:
- `version:1.2`
- `session:{session_id}`

Servers SHOULD include `heart-beat`.

## 6. Destinations and Namespaces

### 6.1 Namespace Rules

STOMP-X destinations are absolute paths:
- `/application/...` for actions and relays.
- `/topic/...` for broadcast events.
- `/user/queue/...` for user-scoped queues.

### 6.2 Error Queue

The canonical error destination is:
- `/user/queue/errors`

## 7. Event Envelope

### 7.1 Envelope Shape

All STOMP-X MESSAGE frames carrying domain data MUST have a JSON body shaped as:

```json
{
  "type": "event.type.string",
  "resource": {}
}
```

### 7.2 Additional Fields

Servers MAY include additional fields in event envelopes.
Clients MUST ignore unknown fields.

## 8. Actions

### 8.1 Invocation

Actions are invoked with SEND to `/application/...` destinations ending in an action verb
(for example `.create` or `.action`).

Action requests with bodies:
- MUST use valid JSON.
- SHOULD include `content-type: application/json;charset=UTF-8`.

### 8.2 Receipts and Correlation

Clients SHOULD include `receipt` on SEND.
When `receipt` is present, servers MUST:
- Return a STOMP RECEIPT frame with `receipt-id` equal to the request value.
- Include `receipt-id` on resulting MESSAGE frames that represent the action outcome.

### 8.3 Result Delivery

Action outcomes MUST be delivered as MESSAGE frames on application-defined topic or queue
destinations and MUST use the STOMP-X event envelope.

## 9. Relays

### 9.1 Definition

A relay is a one-shot request-reply interaction initiated via SUBSCRIBE to a destination ending in
`.relay`.

### 9.2 Relay Lifecycle

After producing the reply, servers SHOULD terminate relay delivery for that subscription
(implementation may do this by immediate unsubscribe or by ensuring no further messages are sent).

### 9.3 Relay Parameters

Relay parameters MAY be encoded in the destination path and/or supplied as SUBSCRIBE headers.
If both are present for the same key, SUBSCRIBE header values MUST take precedence.

### 9.4 Common Relay Forms

Page-based:
- `... .relay.page.{page}.size.{size}.sort.{sort}`

Cursor-based:
- `... .relay.start.{start}.next.{next}.size.{size}.relation.{relation}`

### 9.5 Relay Response Resource Models

Relay replies are MESSAGE frames with event envelopes whose `resource` MAY be a paging model.

Page model:

```json
{
  "content": [],
  "page": {
    "size": 20,
    "totalElements": 200,
    "totalPages": 10,
    "number": 0
  },
  "_relays": {
    "first": "...",
    "prev": "...",
    "self": "...",
    "next": "...",
    "last": "..."
  }
}
```

Cursor model:

```json
{
  "content": [],
  "page": {
    "size": 20,
    "total": 200,
    "start": "123",
    "next": "456"
  },
  "_relays": {
    "self": "...",
    "next": "...",
    "prev": "..."
  }
}
```

## 10. Subscriptions and Acknowledgements

### 10.1 Subscription Destinations

Clients subscribe using SUBSCRIBE to `/topic/...`, `/user/queue/...`, and `.relay` destinations.

### 10.2 Ack Mode Support

Servers MUST support:
- `ack:auto` (default when absent or invalid).
- `ack:client`.
- `ack:client-individual`.

### 10.3 Ack Header Semantics

For `ack:client` and `ack:client-individual`, servers MUST include `message-id` and `ack` on each
MESSAGE.

Clients MUST send ACK with `id` equal to the MESSAGE `ack` header.

Semantics:
- `client-individual`: ACK applies only to the referenced message.
- `client`: ACK applies to the referenced message and prior unacknowledged messages in the same
  subscription.

Servers MAY support NACK with the same `id` matching rule.

## 11. Errors

### 11.1 Error Destination and Shape

Application-level errors MUST be sent as MESSAGE frames to `/user/queue/errors` using:

```json
{
  "error": "ErrorCode",
  "message": "Human readable message",
  "timestamp": "2026-02-09T12:34:56.789Z",
  "coolOffDuration": "PT5S"
}
```

`coolOffDuration` is OPTIONAL and is used for retry hints (for example rate limiting).

### 11.2 Error Correlation Headers

Errors SHOULD include correlation headers when available:
- `subscription-id` for SUBSCRIBE/relay errors.
- `receipt-id` for SEND/action errors.

### 11.3 STOMP ERROR Frames

If an error cannot be associated with an authenticated user session, the server MAY emit a STOMP
ERROR frame instead of publishing to `/user/queue/errors`.

### 11.4 Rate Limiting

For `error == "RateLimitedError"`, clients SHOULD back off for `coolOffDuration` before retrying.

## 12. Streams (Optional Binary Uploads)

Some deployments pair STOMP-X with HTTP upload endpoints for binary resources.

### 12.1 Endpoint Pattern

Example:
- `POST /applications/{application_id}/streams/files/{id}`

### 12.2 Required Header

- `Grant: {write_grant}`

### 12.3 Request Body

Requests MUST use `multipart/form-data` with:
- `file` (required)
- `groupTag` (optional)
- `properties` (optional JSON string)

### 12.4 Response

Responses MUST be JSON resource representations compatible with STOMP-X event resources.

## 13. Security Considerations

- Servers SHOULD require TLS for transport endpoints.
- If API keys are configured, all connections MUST present a valid key.
- User identity is established from CONNECT headers and optional auth headers.
- Authorization for destination access MUST be enforced server-side.
- Clients SHOULD handle `AccessDeniedError` and related errors on `/user/queue/errors`.

## 14. Compliance Checklist

A compliant STOMP-X client MUST:
- Use STOMP 1.2 (`accept-version:1.2`).
- Send `StompX-User` and `StompX-User-Agent` in CONNECT.
- Parse STOMP-X event envelopes in MESSAGE bodies.
- Handle errors from `/user/queue/errors`.

A compliant STOMP-X server MUST:
- Accept STOMP 1.2 sessions and STOMP-X headers.
- Expose `/stomp-x/websocket`.
- Emit event envelopes for domain MESSAGE frames.
- Support `ack:auto`, `ack:client`, and `ack:client-individual`.
- Publish application errors to `/user/queue/errors` when user context is available.

## 15. Conformance Matrix

| Requirement | Section | Expected behavior |
| --- | --- | --- |
| STOMP wire compatibility | 1 | Frames remain valid STOMP 1.2 |
| Required CONNECT headers | 5.1 | Reject sessions without `StompX-User` and `StompX-User-Agent` |
| Event envelope | 7.1 | MESSAGE body includes `type` and `resource` |
| Action correlation | 8.2 | Preserve `receipt` via `receipt-id` |
| Relay override rules | 9.3 | SUBSCRIBE header params override path params |
| ACK modes | 10.2 | Support `auto`, `client`, `client-individual` |
| Error channel | 11.1 | Publish application errors to `/user/queue/errors` |

## 16. References

- STOMP 1.2 Specification: https://stomp.github.io/stomp-specification-1.2.html
- RFC 2119: https://www.rfc-editor.org/rfc/rfc2119
