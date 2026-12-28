# Admin REST API

Every broker serves the admin API on its admin port (`itdastream.admin.ui.port`, default `8080`) under `/admin/`. The Admin UI uses exactly this API, so anything the console does can be scripted. Send requests to **any** broker: writes that must run on the leader are forwarded to it, and the broker you called catches up with the leader before it answers (read-your-writes).

## Authentication

| Header | Credential | Obtained from |
|---|---|---|
| `Authorization: Bearer <jwt>` | Console session (24 h by default) | `POST /admin/login` |
| `Authorization: Token <ITOK...>` | Long-lived user token | *Generate Key* on the Identity Control page, or `POST /admin/iam/keys` |

- `POST /admin/login` `{"username","password"}` → `{"status":"success","userId","token","isAdmin","requirePasswordChange"}`. While an account still has its initial password the response has `requirePasswordChange: true` and **no token**; change it with `POST /admin/change-password` `{"username","oldPassword","newPassword"}` (authenticated by the old password) and log in again.
- `POST /admin/logout` revokes the bearer token on every broker (the revocation rides the replicated IAM snapshot until the token would have expired).
- `GET /admin/me` → `{"userId","isAdmin"}`.
- A token stops working when its user is deleted; an ITOK token stops working when its key is revoked or expires.
- Until a user has changed their initial password, every API call (including with their ITOK token) answers `403` with `requirePasswordChange: true`.

Public endpoints (no token): `POST /admin/login`, `POST /admin/change-password`, `/admin/auth/sso/*`, `GET /admin/health` (`{"status":"OK",…}`, or `503` with `STARTING` until the broker is ready), `GET /metrics` (Prometheus).

## Authorization

Calls that change something, and those that expose logs, storage, KMS keys or backups, are checked against the caller's IAM policies (`authorize(user, action, resource)`; see the [IAM Policy Reference](iam-policy.md)). Endpoints marked *signed in* only need a valid session. The console hides buttons from non-administrators, but the check is on the server: a missing permission answers `403 {"status":"error","message":"Forbidden: <action> is not allowed for <user>"}`. `CLUSTER` below stands for `arn:stream:kafka:cluster:<cluster-id>`.

Malformed requests (invalid JSON, a missing or mistyped field, an invalid name, a duplicate) answer `400` with the reason. Other answers a client should expect:

- `403` also when the [license](license.md) refuses the call (topic creation and changes, new streaming jobs).
- `503` when a write reaches a follower while no leader is elected: the change was not applied.
- A path that contains a dot is treated as a static file, not as an API call. Topics, users, groups, policies, keys and schema subjects whose name contains `.` cannot be addressed through a `/{name}` path; the answer is the console page, not JSON. For topics use a Kafka client instead.

## Endpoints

### Cluster and monitoring

| Method | Path | Permission | Notes |
|---|---|---|---|
| GET | `/admin/nodes` | signed in | Brokers with host, ports, draining flag |
| GET | `/admin/zookeeper` | signed in | Ensemble status and this broker's session |
| GET | `/admin/monitoring/metrics?startTs&endTs` | signed in | Per-broker metric samples (served by the leader) |
| GET | `/admin/cluster/metrics`, `/admin/metrics` | signed in | Current metrics. Brokers of the cluster read `/admin/metrics` of each other without a token |
| GET | `/admin/logs/tail?lines&offset&targetHost&targetPort` | `kafka:ReadBrokerLogs` on CLUSTER | `targetHost`/`targetPort` must be a registered broker's admin endpoint |
| GET / POST | `/admin/maintenance/drain` | POST: `kafka:Drain` | `{"brokerId","draining"}` |
| POST | `/admin/maintenance/logstore/rebalance` | `kafka:Rebalance` | |
| POST | `/admin/maintenance/cleanup/trigger` | `kafka:Cleanup` | `{"topic","retentionMs"}` |
| GET | `/admin/maintenance/cleanup/history` | signed in | The latest cleanups, up to `itdastream.admin.cleanup.history.max.records` |
| GET | `/admin/api/cluster/mode` | signed in | `active` or `standby`, and whether the cluster was promoted — see [Disaster Recovery](disaster-recovery.md) |
| POST | `/admin/api/cluster/promote` | `kafka:PromoteCluster` on CLUSTER | Makes a standby cluster active; already active → 409 |

### Topics

| Method | Path | Permission | Notes |
|---|---|---|---|
| GET | `/admin/topics`, `/admin/topics/sizes`, `/admin/topics/details/{topic}` | signed in | |
| POST | `/admin/topics` | `kafka:CreateTopic` | `{"topic","numPartitions"?,"replicationFactor"?,"configs"?}`; name `[a-zA-Z0-9._-]{1,249}`, partitions ≥ 1 (default `itdastream.topic.default.partitions`); existing name → 400 |
| POST | `/admin/topics/partitions` | `kafka:UpdateTopic` | `{"topic","numPartitions"}`; increase only |
| DELETE | `/admin/topics/{topic}` | `kafka:DeleteTopic` | Unknown topic → 404. The segments are removed in the background after the answer |

### Log storage

| Method | Path | Permission |
|---|---|---|
| GET | `/admin/browser/buckets` | `kafka:BrowseStorage` on CLUSTER |
| GET | `/admin/browser/objects?prefix=` | `kafka:BrowseStorage` on CLUSTER |

### Connections and streaming

| Method | Path | Permission | Notes |
|---|---|---|---|
| GET | `/admin/connections` | signed in | Secret-looking properties are returned as `***` |
| POST / PUT / DELETE | `/admin/connections[/{id}]`, `POST /admin/connections/test` | `kafka:ManageConnections` | POST answers `201`. PUT keeps a property sent as `***`. `test` does not contact the system yet: it always answers `ok: true` |
| GET | `/admin/streaming/jobs[/{id}]` | signed in | Inline secrets in a job spec are returned as `***` |
| POST | `/admin/streaming/jobs` | `kafka:SubmitStreamingJob` | Also used by `bin/submit.sh` with an ITOK token. Returns `{"status":"ok","jobId"}`; a spec that carries the `jobId` of an existing job replaces that job |
| DELETE | `/admin/streaming/jobs/{id}` | `kafka:KillStreamingJob` | Returns `{"status":"ok","stopped":true}` once every broker stopped the job (waits up to `itdastream.admin.streaming.kill.wait.ms`) |
| GET | `/admin/streaming/jobs/{id}/log`, `/admin/streaming/joblogs` | signed in | At most 5,000 log lines; `from=` returns the lines from that index on |
| GET / POST | `/admin/deps` | POST: `kafka:UploadDependency` | Job dependency JARs |
| POST | `/admin/iceberg/publish` | `kafka:PublishIceberg` | WAP fast-forward / cherry-pick |
| GET | `/admin/schemas/subjects`, `.../{subject}/latest`, `/admin/schemas/ids/{id}` | signed in | |
| POST | `/admin/schemas/subjects/{subject}/versions` | `kafka:RegisterSchema` | |

### IAM

| Method | Path | Permission | Notes |
|---|---|---|---|
| GET | `/admin/iam/users`, `/groups`, `/policies` | signed in | Secret keys masked |
| POST | `/admin/iam/users` | `kafka:CreateUser` | Existing id → 400 (never overwritten); password ≥ 6 |
| DELETE | `/admin/iam/users/{id}` | `kafka:DeleteUser` | Cannot delete yourself; invalidates the user's tokens |
| DELETE | `/admin/iam/users/{id}/keys/{accessKey}` | `kafka:DeleteUser` | Revokes the key and its token |
| POST | `/admin/iam/groups` / DELETE `/admin/iam/groups/{name}` | `kafka:CreateGroup` / `kafka:DeleteGroup` | Existing group → 400 |
| POST | `/admin/iam/policies` / DELETE `/admin/iam/policies/{name}` | `kafka:CreatePolicy` / `kafka:DeletePolicy` | Invalid document → 400; `AdministratorAccess` cannot be deleted |
| POST | `/admin/iam/add-user-to-group`, `remove-user-from-group`, `attach-group-policy`, `detach-group-policy` | `kafka:UpdateIAM` | Unknown user / group / policy → 400 |
| POST | `/admin/iam/keys` | `kafka:CreateKey` | `{"userId","expiresAt"?}`; returns access key, secret key and ITOK token once; unknown user → 404 |
| GET | `/admin/iam/download-key/{user}/{accessKey}` | the key's owner, or `kafka:CreateKey` | CSV; a key under the wrong owner → 404 |

### KMS, SSO, backup, license, telemetry

| Method | Path | Permission |
|---|---|---|
| GET | `/admin/kms/list`, `/admin/kms/status/{keyId}` | `kafka:ListKms` on `arn:stream:kafka:kms:*` |
| POST | `/admin/kms/create`, `/admin/kms/rotate/{keyId}` | `kafka:CreateKey` / `kafka:RotateKey` |
| GET | `/admin/sso/settings`, `/admin/sso/saml/metadata` | signed in (secrets reported only as set / not set) |
| PUT / POST | `/admin/sso/settings`, `/admin/sso/test`, `/admin/sso/saml/keypair`, `/admin/sso/saml/idp-metadata` | `kafka:ManageSso` on `arn:stream:kafka:iam:*` |
| GET / POST | `/admin/api/backup/config`, `/run`, `/history`, `/list`, `/restore` | `kafka:ManageBackup` on CLUSTER |
| GET | `/admin/license` | signed in (never returns the key) — see [License](license.md#status-api) |
| POST | `/admin/license` | administrator |
| GET / PUT | `/admin/api/telemetry-export` | administrator — see [OpenTelemetry Export](telemetry-export.md#rest-api) |
| POST | `/admin/api/telemetry-export/test` | administrator |

`POST /admin/api/backup/restore` answers `200` with `{"restored": true|false, "backupId"}`: check `restored`, not only the status code.

## Paging the list endpoints

The list endpoints below answer the whole list, in the shape they always had, unless the request carries `offset` or `limit`. With either of them the answer is one page:

```json
{ "items": [ ... ], "total": 130, "offset": 50, "limit": 50 }
```

| Parameter | Meaning |
| --- | --- |
| `offset` | Index of the first row, from 0. Default 0. |
| `limit` | Rows in the page. Default 50; lowered to `itdastream.admin.list.max.page.size` (500) when larger. |
| `q` | Keep only the rows whose name contains this text, ignoring case. `total` counts the rows left after the filter. |

| Endpoint | Order | `q` matches | Notes |
| --- | --- | --- | --- |
| `GET /admin/topics` | Topic name | Topic name | A page also carries `sizes`: the bytes of that page's topics, so `/admin/topics/sizes` (every partition of every topic) is not needed |
| `GET /admin/iam/users` | User id | User id | |
| `GET /admin/streaming/joblogs` | Newest log first | Job id | |
| `GET /admin/api/backup/list` | Newest backup first | — | |
| `GET /admin/api/backup/history` | Newest run first | — | |

Rows keep the same fields as in the unpaged answer. An `offset` past the end answers an empty `items` with the real `total`.

`GET /admin/browser/objects?prefix=` lists **every object under the prefix, recursively**. With `limit` it lists one level instead, a page at a time:

```
GET /admin/browser/objects?prefix=data/&limit=200[&token=<nextToken of the page before>]

{ "folders": ["orders", "payments"],
  "files": [ { "key": "data/readme.txt", "size": 12, "lastModified": 1765411200000 } ],
  "nextToken": "..." }
```

`nextToken` is `null` on the last page. The token is the object store's own cursor: pass it back unchanged, with the same `prefix` and `limit`.

The console uses the paged forms: Topics, IAM users, the streaming log history and the backup lists are paged by the server; groups, policies, a topic's partitions and the active jobs are paged in the browser.

## Static files

The console bundle is served from `itdastream.admin.ui.static.path`. Paths are resolved and must stay inside that directory; one that leads outside answers `404`, and an unknown one inside answers the console page. A browser navigation to a console route (for example a reload of `/admin/topics`) is answered with the console itself, while API calls on the same path return JSON.
