# IAM Policy Reference

ItdaStream's authorization layer accepts AWS IAM-style JSON policy documents. This page is the reference for writing those documents: the JSON schema, the resource ARN format, every supported action, and the evaluation rules.

For a high-level overview of the IAM subsystem (users, groups, access keys) see [AWS IAM-Compatible Access Control](iam.md).

---

## Policy Document Structure

A policy is a JSON object with a `Version` and a list of `Statement` objects.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowProduceToOrders",
      "Effect": "Allow",
      "Action": ["kafka:Produce", "kafka:Metadata"],
      "Resource": "orders-*"
    }
  ]
}
```

| Field | Required | Description |
|-------|----------|-------------|
| `Version` | No | Policy language version. Use `"2012-10-17"`; the value is not checked. |
| `Statement` | Yes | One or more statements. Each is evaluated independently and the overall decision is combined per the rules below. |
| `Statement[].Sid` | No | Free-form identifier for the statement. Useful for audit and diff. |
| `Statement[].Effect` | Yes | `"Allow"` or `"Deny"`. Case-insensitive. |
| `Statement[].Action` | Yes | A single action string or a list of action strings. Wildcards (`*`, `?`) supported. |
| `Statement[].Resource` | Yes | A single ARN/string or list. Wildcards (`*`, `?`) supported. |
| `Statement[].Condition` | No | Reserved. The field is accepted by the parser but **not evaluated** in the current release. |

---

## Resource ARN Format

Control-plane (Admin HTTP API) calls authorize against ARN-shaped resource strings:

```
arn:stream:kafka:<resource-type>:<id>
```

| Resource type | Example ARN | Guards |
|---------------|-------------|--------|
| `cluster` | `arn:stream:kafka:cluster:cluster-1` | Topic administration through the Admin API (CreateTopic, DeleteTopic, UpdateTopic) and cluster-wide operations (Rebalance, Cleanup, Drain, connections, streaming jobs, backup, …) |
| `iam` | `arn:stream:kafka:iam:*` | User, group, policy, access key and SSO management |
| `kms` | `arn:stream:kafka:kms:*` | KMS key listing, creation, rotation |

The cluster id segment is the `itdastream.cluster.id` configured on the broker.

There is no topic ARN: no call is checked against `arn:stream:kafka:topic:<name>`, so a statement whose `Resource` is only that form never matches.

### Data-plane resources are bare topic names

The Kafka wire-protocol handlers (Produce, Fetch, CreateTopics, DeleteTopics, IncrementalAlterConfigs on the Kafka port) authorize against the **bare topic name**, not an ARN. This is intentional — the wire protocol carries topic names, and translating to an ARN at request time would force every client to know the cluster id.

| Action | Resource string actually checked |
|--------|----------------------------------|
| `kafka:Produce` | `orders` (the topic name) |
| `kafka:Fetch` | `orders` |
| `kafka:CreateTopic` (wire protocol) | `orders` |
| `kafka:DeleteTopic` (wire protocol) | `orders` |
| `kafka:UpdateTopic` (wire protocol) | `orders` |
| `kafka:DeleteConsumerGroup` | the group id |

A policy intended to cover topic administration from Kafka tools **and** from the Admin API must therefore include the topic name and the cluster ARN in `Resource`, or use a wildcard:

```json
{
  "Effect": "Allow",
  "Action": ["kafka:CreateTopic", "kafka:DeleteTopic", "kafka:UpdateTopic"],
  "Resource": ["orders-*", "arn:stream:kafka:cluster:<cluster-id>"]
}
```

On the Admin API the resource is the whole cluster, so that statement allows administering every topic there.

Or, the simplest catch-all:

```json
{ "Effect": "Allow", "Action": "kafka:Produce", "Resource": "*" }
```

---

## Action Catalog

All actions live under the `kafka:` namespace. Wildcards work at any depth: `kafka:*`, `kafka:Create*`, `kafka:?etch`.

### Data plane (Kafka wire protocol, port 9092)

| Action | Resource form | Enforced at |
|--------|---------------|-------------|
| `kafka:Produce` | bare topic name | `ProduceHandler` |
| `kafka:Fetch` | bare topic name | `FetchHandler` |
| `kafka:CreateTopic` | bare topic name | `CreateTopicsHandler` |
| `kafka:DeleteTopic` | bare topic name | `DeleteTopicsHandler` |
| `kafka:UpdateTopic` | bare topic name | `IncrementalAlterConfigsHandler` |
| `kafka:DeleteConsumerGroup` | group id | `DeleteGroupsHandler` |

### Control plane — Topics (Admin HTTP API, port 8080)

| Action | Resource form |
|--------|---------------|
| `kafka:CreateTopic` | `arn:stream:kafka:cluster:<cluster-id>` |
| `kafka:DeleteTopic` | `arn:stream:kafka:cluster:<cluster-id>` |
| `kafka:UpdateTopic` | `arn:stream:kafka:cluster:<cluster-id>` |
| `kafka:Rebalance` | `arn:stream:kafka:cluster:<cluster-id>` |
| `kafka:Cleanup` | `arn:stream:kafka:cluster:<cluster-id>` |
| `kafka:Drain` | `arn:stream:kafka:cluster:<cluster-id>` |

### Control plane — Cluster operations (Admin HTTP API)

| Action | Resource form | Guards |
|--------|---------------|--------|
| `kafka:ManageConnections` | `arn:stream:kafka:cluster:<cluster-id>` | create / update / delete / test a connection |
| `kafka:SubmitStreamingJob` | `arn:stream:kafka:cluster:<cluster-id>` | `POST /admin/streaming/jobs` (also `bin/submit.sh`) |
| `kafka:KillStreamingJob` | `arn:stream:kafka:cluster:<cluster-id>` | `DELETE /admin/streaming/jobs/{id}` |
| `kafka:UploadDependency` | `arn:stream:kafka:cluster:<cluster-id>` | `POST /admin/deps` |
| `kafka:PublishIceberg` | `arn:stream:kafka:cluster:<cluster-id>` | `POST /admin/iceberg/publish` |
| `kafka:RegisterSchema` | `arn:stream:kafka:cluster:<cluster-id>` | `POST /admin/schemas/subjects/{subject}/versions` |
| `kafka:ReadBrokerLogs` | `arn:stream:kafka:cluster:<cluster-id>` | `GET /admin/logs/tail` (broker logs) |
| `kafka:BrowseStorage` | `arn:stream:kafka:cluster:<cluster-id>` | `GET /admin/browser/*` (Log Storage page) |
| `kafka:ManageBackup` | `arn:stream:kafka:cluster:<cluster-id>` | every `/admin/api/backup/*` route |
| `kafka:PromoteCluster` | `arn:stream:kafka:cluster:<cluster-id>` | `POST /admin/api/cluster/promote` ([Disaster Recovery](disaster-recovery.md)) |

Read-only listings (topics, nodes, connections with masked secrets, streaming jobs, job logs, IAM listings) only need a valid session. See the [Admin REST API](admin-rest-api.md) for the full mapping.

### Control plane — IAM

| Action | Resource form |
|--------|---------------|
| `kafka:CreateUser` | `arn:stream:kafka:iam:*` |
| `kafka:DeleteUser` | `arn:stream:kafka:iam:*` |
| `kafka:CreateGroup` | `arn:stream:kafka:iam:*` |
| `kafka:DeleteGroup` | `arn:stream:kafka:iam:*` |
| `kafka:CreatePolicy` | `arn:stream:kafka:iam:*` |
| `kafka:DeletePolicy` | `arn:stream:kafka:iam:*` |
| `kafka:UpdateIAM` | `arn:stream:kafka:iam:*` |
| `kafka:CreateKey` | `arn:stream:kafka:iam:*` (issue an access key / ITOK token; download another user's key) |
| `kafka:ManageSso` | `arn:stream:kafka:iam:*` (change SSO settings, test providers, SAML keypair / metadata import) |

### Control plane — KMS

| Action | Resource form |
|--------|---------------|
| `kafka:ListKms` | `arn:stream:kafka:kms:*` (key list and key status) |
| `kafka:CreateKey` | `arn:stream:kafka:kms:*` |
| `kafka:RotateKey` | `arn:stream:kafka:kms:*` |

### Defined but not yet enforced

These action names appear in policy templates and are reserved for future enforcement. They are not currently checked at request time, so policies using them are accepted but have no runtime effect: `kafka:UpdatePassword` (a user changes their own password with the old one), `kafka:Metadata`, `kafka:InitProducerId`, `kafka:JoinGroup`, `kafka:SyncGroup`, `kafka:Heartbeat`, `kafka:LeaveGroup`, `kafka:OffsetCommit`, `kafka:OffsetFetch`.

---

## Evaluation Rules

For each request, the broker collects every policy attached to every group the user belongs to, then iterates statements:

1. A statement applies only if **both** its `Action` and `Resource` patterns match the requested action and resource.
2. If any matching statement has `Effect: "Deny"`, the decision is **immediately DENY**.
3. Otherwise, if any matching statement has `Effect: "Allow"`, the decision is **ALLOW**.
4. If no statement matches, the decision is **ABSTAIN**, which the authorizer treats as **deny** (default-deny).

In short: **explicit Deny > explicit Allow > implicit Deny**.

### Wildcard matching

- `*` matches any sequence of characters (including empty).
- `?` matches exactly one character.
- Without `*` or `?`, the comparison is a case-sensitive exact match.
- Patterns are compiled once per process and cached (up to `itdastream.iam.policy.pattern.cache.max.entries`, default 10,000).

---

## Defaults

On first startup of a fresh cluster the leader broker seeds:

| Object | Value |
|--------|-------|
| Policy | `AdministratorAccess` — `Action: "*"`, `Resource: "*"` |
| Group | `admin-group` — bound to `AdministratorAccess` |
| User | `admin` (password `admin`, must change on first login) — member of `admin-group` |

This is the only way to bootstrap; rotate the password immediately after first login.

Names are unique: creating a user, group or policy that already exists is refused (`400`) instead of replacing it, so `admin` or `admin-group` cannot be reset by accident. `AdministratorAccess` cannot be deleted, and you cannot delete the account you are signed in with. Deleting a user revokes its access keys, ITOK tokens and console sessions on every broker.

---

## Worked Examples

### Full producer access to a single topic

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "OrdersProducer",
      "Effect": "Allow",
      "Action": ["kafka:Produce", "kafka:Metadata", "kafka:InitProducerId"],
      "Resource": "orders"
    }
  ]
}
```

### Full consumer access to a topic family

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "OrdersConsumer",
      "Effect": "Allow",
      "Action": [
        "kafka:Fetch",
        "kafka:Metadata",
        "kafka:JoinGroup",
        "kafka:SyncGroup",
        "kafka:Heartbeat",
        "kafka:LeaveGroup",
        "kafka:OffsetCommit",
        "kafka:OffsetFetch"
      ],
      "Resource": "orders-*"
    }
  ]
}
```

### Read-only admin operator

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ReadOnlyAdmin",
      "Effect": "Allow",
      "Action": ["kafka:ListKms", "kafka:Metadata"],
      "Resource": "*"
    },
    {
      "Sid": "BlockMutations",
      "Effect": "Deny",
      "Action": [
        "kafka:CreateTopic", "kafka:DeleteTopic", "kafka:UpdateTopic",
        "kafka:CreateUser", "kafka:DeleteUser",
        "kafka:CreateGroup", "kafka:DeleteGroup",
        "kafka:CreatePolicy", "kafka:DeletePolicy", "kafka:UpdateIAM",
        "kafka:CreateKey", "kafka:RotateKey",
        "kafka:Rebalance", "kafka:Cleanup", "kafka:Drain"
      ],
      "Resource": "*"
    }
  ]
}
```

### Allow producing everywhere, deny one sensitive topic

Because explicit Deny wins, a broad Allow paired with a narrow Deny is the idiomatic way to carve out exceptions.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Sid": "ProduceAnywhere", "Effect": "Allow", "Action": "kafka:Produce", "Resource": "*" },
    { "Sid": "BlockPii", "Effect": "Deny", "Action": "kafka:Produce", "Resource": "pii-*" }
  ]
}
```

---

## Limitations

- **`Condition` is parsed but not evaluated.** Authoring conditions today does nothing; the field exists for forward compatibility.
- **Anonymous requests** bypass policy evaluation only when authentication is disabled at the listener level; once SASL is enabled, every request is mapped to a user before authorization runs.
- **Resource form is asymmetric** between data plane (bare names) and control plane (ARNs). Use the topic name and the cluster ARN in `Resource`, or `"*"`, when a policy spans both surfaces.
