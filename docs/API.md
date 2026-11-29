# Consumer API v1

Read-only. Every route is `GET`. Callers authenticate with AWS SigV4 (`execute-api`) using an
IAM role that the deployment maps to a consumer; each consumer only sees the accounts it is
granted. Errors use `{"error": {"code", "message"}}`. Money is integer cents; dates are
`YYYY-MM-DD` in Africa/Johannesburg.

| Route | Purpose |
| --- | --- |
| `GET /v1/health` | Liveness, stage and deployed `version` (release tag). |
| `GET /v1/accounts` | Accounts visible to the caller (masked numbers only). |
| `GET /v1/accounts/{accountId}/transactions` | List by date range: `fromDate`, `toDate`, `dateField=booking\|value`, `creditDebit`, `limit`, `cursor`. |
| `GET /v1/transactions` | Search by reference: `reference`, `match=exact\|contains` (default `exact`), `amountCents`, `accountId`, `fromDate`, `toDate`, `limit`, `cursor`. |
| `GET /v1/transactions/{id}` | One transaction, including reversal flags and observed changes. |
| `GET /v1/sync-status` | Per-account sync health and `coveredThrough`. |
| `GET /v1/events?after=` | Ordered event log for catch-up after missed webhooks. |
| `GET /v1/reconciliation/daily?date=` | Result of the daily balance-chain check. |

List and search responses carry sync state and `coveredThrough`, so a consumer can tell "not
received" apart from "not synced yet".

## Webhooks

One event per POST, at most 256 KB, the same envelope as `/v1/events`. Event types:
`transaction.created` (credits and debits, with `backfill` / `lateArrival` flags),
`transaction.observed_changed`, `transaction.reversed_suspected` (with `matchBasis`,
`confidence`, `candidates[]`) and `sync.status`.

Headers: `X-Gateway-Timestamp` (unix seconds), `X-Gateway-Key-Id`, `X-Gateway-Event-Id`,
`X-Gateway-Signature: v1=<hex HMAC-SHA256 of "{timestamp}.{raw body}">`. Verify over the exact
bytes received and reject stale timestamps (300 s recommended). Deliveries are retried with
backoff for 24 hours, then dead-lettered; `/v1/events` can always replay them.

Reversal detection is a heuristic: the bank API has no reversal marker, so suspected reversals
are flags for review, never automatic changes to history.
