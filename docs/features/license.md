# License

ItdaStream decides on its own whether the cluster is licensed. Nothing outside it has to be
reachable: the key is checked against a public key built into the broker.

## Evaluation

A cluster without a license key runs a **30-day evaluation** from its first start, with every
feature. The first start is recorded once for the whole cluster, in ZooKeeper, sealed with the
cluster KMS key: restarting brokers, adding brokers or replacing them does not start a new
evaluation. The cluster's notion of "now" never goes back past the latest time any broker has
seen, so setting a clock back does not bring an ended evaluation back.

## License keys

A key is issued by Cloud Chef Labs for one product. It carries the customer, the issue date and
either an expiry date or none (permanent). A key is refused, with the reason, when it was issued
for another product, when its signature does not match (altered or not issued by Cloud Chef
Labs), or when it has already expired. A refused key changes nothing.

There are two ways to give the cluster a key:

- **The console** — *Governance → License*, paste the key, **Apply key**. Administrators only.
  It is in force on every broker at once; no restart.
- **The installation setting** `itdastream.license.key`. At start a broker uses it when it is
  genuine, unexpired and issued later than the key already in force — so a newer key entered in
  the console survives a restart with an older key still in the configuration file. An invalid
  key in the setting does not stop the broker: it is logged at ERROR and ignored.

The key itself is never written to a log or returned by the API.

## When the evaluation or the key runs out

The cluster keeps everything it holds and keeps serving reads, so the data can always be taken
out. It refuses only writes and new work:

| Refused | How it shows |
|---|---|
| Produce | `POLICY_VIOLATION`, not retriable; a Kafka 2.4+ client shows the reason, e.g. `PolicyViolationException: ItdaStream license expired: …` |
| Creating a topic, changing its partitions or its configs | Kafka API: `POLICY_VIOLATION` with the reason. Admin API: `403` with the reason |
| Submitting a streaming job | Admin API `403` with the reason. Jobs already running keep running |

Consuming, committing offsets, the console, listing and describing, backups (run, stop, settings),
IAM and SSO all keep working. Entering a valid key lifts the refusal on every broker at once.

From 30 days before the end the console shows an amber banner on every page, the status API
reports `warning: true`, and the broker logs a warning once a day. After the end the banner is
red and the log line is an error.

## Status API

| Method | Path | Who | |
|---|---|---|---|
| GET | `/admin/license` | anyone signed in | The state. Never contains the key |
| POST | `/admin/license` | administrators | Body `{"key": "..."}`. `200` with the new state, `400` with the reason the key is refused |

```js
{
  "state": "LICENSED",          // EVALUATION, LICENSED or EXPIRED
  "type": "full",               // "full" or "eval" for a key; "" during the built-in evaluation
  "customer": "Example Co",
  "expiresAt": 1798761600000,   // epoch ms; 0 = never
  "daysLeft": 364,              // -1 = never expires
  "writesBlocked": false,
  "warning": false,             // true from 30 days before the end
  "message": "Licensed to Example Co. The license expires in 364 days, on 2027-01-01T00:00:00Z.",
  "evaluationDays": 30
}
```

## Settings

| Property | Default | Description |
|---|---|---|
| `itdastream.license.key` | empty | License key given at installation (see above). |
| `itdastream.license.test.evaluation.ms` | empty | For tests only: shortens the evaluation to this many milliseconds. It cannot be made longer than 30 days. |
| `itdastream.license.check.interval.ms` | `60000` | How often each broker re-checks the license state: expiry without a restart, the latest time seen, a change its ZooKeeper watch missed. |
