# fnb-gateway

Docs: [thought.bz/fnb](https://thought.bz/fnb)

A read-only gateway between First National Bank (FNB / RMB Corporate Banking) and the internal
services of Thought (Pty) Ltd. It pulls the company's bank transaction history, stores every
transaction once, and lets internal services (starting with ChingChing.Club) read it.

The code is public on purpose. Banking is sensitive, and the simplest way to show that this
service does not and cannot move money is to let anyone read it.

## What this does and does not do

**It does:**

- Call **one** bank endpoint, the FNB Transaction History API
  (`GET …/transaction-history/retrieve/v2/{account}`), plus the bank's OAuth token endpoint
  to log in. See [`crates/fnb-client`](crates/fnb-client). That is the whole bank surface.
- Store each transaction it reads exactly once (DynamoDB, AWS `af-south-1`, Cape Town).
- Serve those transactions to internal company services over a private, read-only HTTP API
  (every route is a `GET`; see [`docs/API.md`](docs/API.md)).
- Send a signed webhook to a configured internal service when a transaction appears, changes,
  or looks like a reversal.
- Run a daily balance-chain check and raise an alarm when the bank's running balance and the
  stored transactions don't agree.

**It does not:**

- Make payments, transfers, debit orders, beneficiary changes or any other instruction to the
  bank. There is no code for it and the bank credentials it uses are for the Transaction History
  API only.
- Edit or delete bank history. A transaction the bank later reports differently is kept as-is
  and the difference is recorded alongside it (`observed_changed`). Suspected reversals are
  *flagged*, never applied.
- Expose anything publicly. The API only accepts AWS SigV4-signed calls from IAM roles listed in
  the deployment's configuration; everything else is refused.
- Hold real bank data in this repository. Tests and the sandbox use a synthetic feed
  ([`fixtures/mock`](fixtures/mock)) that is labelled as such and can never run in production
  (enforced in both the template and the code).

If a money-moving capability (for example a transfer API) is ever added, it will live in its
own separately named crate with its own IAM role, explicit per-payment approval, and an
append-only audit log, so the exact code that can move money is easy to find and review. It is
**not** part of any current release.

## What is stored, and what is sent to whom

| Data | Where | Who can read it |
| --- | --- | --- |
| Transactions: dates, amount, debit/credit, running balance, the bank's reference and description text, the raw bank entry, and our flags (reversal suspicion, backfill, late arrival) | DynamoDB `fnb-gateway-<stage>-transactions` (encrypted at rest, point-in-time recovery on) | The gateway's own Lambdas; internal consumers via the API |
| Sync state, consumer list, event log, webhook delivery log | DynamoDB `fnb-gateway-<stage>-*` tables | The gateway's own Lambdas |
| Bank client ID/secret, bank account numbers, OAuth tokens | AWS Secrets Manager (`fnb-gateway/…`) | The poller Lambda only |
| Webhook signing keys | AWS Secrets Manager | The dispatcher Lambda; the matching consumer holds its copy |

Sent out:

- **To internal consumers (API):** the transactions of the accounts that consumer is granted,
  plus sync health and coverage so it never acts on stale data. Accounts appear with a masked
  number only.
- **To internal consumers (webhooks):** one event per HTTPS POST, at most 256 KB, signed with
  HMAC-SHA256 (timestamp, key id and signature headers). Event types:
  `transaction.created`, `transaction.observed_changed`, `transaction.reversed_suspected`,
  `sync.status`.
- **To the bank:** only the login request and the transaction history read.
- **Logs (CloudWatch):** designed to carry ids, counts and error classes, not transaction
  descriptions or account numbers.

Nothing is sent to any third party.

## How it works

```
EventBridge (every 5 min) ──> poller Lambda ──GET──> FNB Transaction History API
                                   │
                                   ▼
                              DynamoDB  <── api Lambda <── API Gateway (SigV4, IAM-only) <── internal services
                                   │
                                   ▼
                            dispatcher Lambda ──signed POST──> internal webhook
```

- Every poll re-reads the last 3 days, and once a day the last 14, so late or amended entries are
  caught. Duplicates are prevented by a content hash plus an occurrence index, not by position.
- Failures back off and alarm; an expired bank login raises an alert instead of failing silently.

## Repository layout

| Path | Contents |
| --- | --- |
| `crates/gateway-core` | Pure domain logic: parsing, money, dedupe, reversal heuristic, reconciliation, events. No IO. |
| `crates/fnb-client` | The bank client: OAuth token handling and the single history read. |
| `crates/gateway-store` | Storage trait with DynamoDB and in-memory implementations. |
| `crates/gateway-lambdas` | The three Lambdas (`api`, `poller`, `dispatcher`) and contract tests. |
| `infra/template.yaml` | AWS SAM template: every resource the service uses. |
| `fixtures/mock` | Synthetic sandbox scenario (made-up data). |
| `scripts/` | Deploy, invoke and sandbox smoke-test helpers. |

## Releases and verifying what is deployed

Releases are git tags `vMAJOR.MINOR.PATCH`. The deploy script stamps every deployment with the
release and commit it was built from:

- `GET /v1/health` returns `version` (the release tag, or `git describe` output for sandbox).
- The CloudFormation stack carries `release` and `commit` tags.
- Production only deploys from a clean tree sitting exactly on a release tag.

## Development

```sh
cargo test --workspace                     # unit, property and contract tests (no AWS needed)
cargo clippy --workspace --all-targets -- -D warnings
gitleaks detect --config .gitleaks.toml    # the same secret scan CI runs on every push and PR
STAGE=sandbox scripts/deploy.sh            # needs AWS credentials; settings in infra/sandbox.env (untracked)
```

Deployment-specific values (AWS account, IAM principal ARNs, certificate ARN, bank and webhook
endpoints) are supplied at deploy time and are never committed.

## Security

See [SECURITY.md](SECURITY.md) to report a vulnerability.

## Licence

Released under the [MIT Licence](LICENSE). Copyright (c) 2026 Thought (Pty) Ltd.

You may use, copy, change and share this code, including to build and run your own service, as long as you keep
the copyright and licence notice. It comes with no warranty. FNB Gateway is our own internal service: we do not
offer it, or access to our deployment, to others. If you run your own copy, you need your own agreement and
credentials with FNB, and you are responsible for running it securely and lawfully.
