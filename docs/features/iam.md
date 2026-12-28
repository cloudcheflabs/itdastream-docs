# AWS IAM-Compatible Access Control

ItdaStream implements an AWS IAM-compatible policy-based authorization system with users, groups, and JSON policies for fine-grained access control.

- **Policy format**: Standard AWS IAM JSON syntax with Effect/Action/Resource statements
- **Supported actions**: Data (Produce, Fetch), topic and consumer group management, IAM, KMS, streaming, backup and cluster operations
- **Policy evaluation**: Explicit Deny > Explicit Allow > Implicit Deny (default block); wildcard support
- **User model**: Users → Groups → Policies, with access key pairs and optional expiration
- **Credentials**: each access key carries three values — an **access key**, a **secret key**,
  and a long-lived **user token** (`ITOK...`) — generated together
- **Federated identities**: a caller an external identity provider vouched for — OIDC, SAML 2.0
  or LDAP / Active Directory — carries groups from your directory instead of having an account
  here, and the policies on the mapped groups authorize them the same way. See
  [Single Sign-On](sso.md).
- **Local passwords**: stored as PBKDF2-HMAC-SHA256 hashes. Values written as plaintext by an
  earlier version still verify and are rewritten on their owner's next successful login.

For the full policy JSON schema, ARN format, action catalog, and worked examples, see the [IAM Policy Reference](iam-policy.md).

## Programmatic credentials (access key / secret key / user token)

Creating an access key for a user (Admin UI → **Identity Control**, or `POST /admin/iam/keys`) returns three
values at once:

```json
{ "accessKey": "9F2C41D07AB3E658", "secretKey": "...", "token": "ITOK..." }
```

| Credential | Used for |
|---|---|
| access key + secret key | Kafka **SASL/PLAIN** authentication (producers/consumers) |
| user token (`ITOK...`) | programmatic admin/SDK auth via the `Authorization: Token <token>` header |

The secret key and user token are shown **once** (a one-time reveal in the UI, and in the
downloadable credentials CSV) — store them securely. The user token is the recommended
credential for the [Streaming SDK](streaming-sdk.md) and CI:

```java
ItdaStreamSession.builder().adminUrl("http://broker:8080").userToken("ITOK...").build();
```

Tokens inherit the user's group policies and honor the access key's `Active` status and optional
expiration; deleting the access key revokes the token.

## When a session or a credential stops working

What a token or a connection was issued for is checked on every request, on every broker:

| Event | Effect |
|---|---|
| A user is deleted | Their console sessions, user tokens (`ITOK...`) and access keys stop at once; Kafka connections authenticated with their keys are closed. |
| A password is changed or reset | Every console session opened under the old password is ended. Sign in again with the new password. Access keys and user tokens are separate credentials and keep working. |
| An access key is deleted or expires | Its user token stops, and Kafka connections that authenticated with it are closed on their next request. The client must reconnect with a valid key. |
| A federated (SSO) session expires | Console requests are refused; Kafka connections authenticated through the provider are closed and the client authenticates again. |

A streaming job is run by the brokers once it is submitted. Revoking the token it was submitted with
does not stop the job — delete the job to stop it.
