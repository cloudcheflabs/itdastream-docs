# Connection Registry

The connection registry stores external system credentials (S3, Iceberg catalogs, Kafka,
Elasticsearch, JDBC, NeorunBase) **once**, under a named `connectionId`. Streaming jobs and the
SDK reference a connection by id and never inline secrets — the same model as an Airflow
connection or a Kafka Connect config provider.

- **Per-broker, leader-authoritative**: the controller is the source of truth; credentials are
  stored KMS-encrypted in RocksDB and synced to every broker, so a job running on any worker can
  resolve them. The sync mirrors the leader exactly: a connection deleted on the leader is removed
  from every follower too. A change made through a follower is forwarded to the leader, and that
  follower catches up before it answers, so the next listing already shows the change.
- **Administrators manage them**: creating, editing, testing and deleting a connection needs
  `kafka:ManageConnections`; listing (with secrets masked) only needs a session.
- **Encrypted at rest and in transit**: connection values are envelope-encrypted with the
  cluster KMS key (see [Envelope Encryption and KMS](kms.md)); the leader→follower sync ships a
  KMS-encrypted snapshot over the internal NIO channel.
- **Secrets never leave the cluster in clear**: list responses mask sensitive fields (anything
  whose key contains `secret`, `password`, `key`, or `token`) as `***`.

---

## How resolution works

A sink (or source) configuration carries a `connectionId`. At runtime the connector calls
`ConnectionStore.resolve(config)`:

1. the stored connection's properties become the base configuration;
2. any inline properties on the job override the stored ones;
3. the merged map is handed to the connector (e.g. the Iceberg sink builds its REST catalog from
   `catalog.rest.uri`, `catalog.warehouse`, `s3.*`).

If a referenced connection is missing on a worker, it is pulled from the controller on demand.

---

## Connection types and fields

Managed on the Admin UI **Connections** page, or via the REST API.

=== "S3"

    | Key | Example |
    |---|---|
    | `s3.endpoint` | `http://minio:9000` |
    | `s3.region` | `us-east-1` |
    | `s3.accessKey` | … |
    | `s3.secretKey` | … (masked) |
    | `s3.pathStyle` | `true` |

=== "Iceberg"

    An Iceberg connection describes **two** things: how to reach the REST catalog, and how to
    reach the object store holding the data. By default ItdaStream reads and
    writes S3 with the connection's own keys, so both halves are required; with
    `s3.credentials=vended` it uses credentials the catalog issues instead (see below).

    **Catalog, all flavors**

    | Key | Example | Notes |
    |---|---|---|
    | `catalog.rest.uri` | `http://polaris:8181/api/catalog` | REST catalog endpoint |
    | `catalog.rest.flavor` | `polaris` (default), `rest`, `glue` | Selects the auth model below |
    | `catalog.warehouse` | `regdemo_catalog` or `s3://warehouse/` | Polaris: the **catalog name**; vanilla REST: the warehouse path |
    | `catalog.name` | `prod` | Catalog name; defaults to the warehouse value |
    | `catalog.rest.auth` | `sigv4` | Only `sigv4` is meaningful — it forces Glue/SigV4 signing on any REST endpoint. Any other value (including `none`/`oauth2`) leaves the flavor to decide |
    | `catalog.rest.prefix` | `prod` | URL prefix. Defaults to the catalog name for `polaris`, unset for `rest` |

    **Polaris / OAuth2 flavor**

    | Key | Example |
    |---|---|
    | `catalog.rest.client_id` | `root` |
    | `catalog.rest.client_secret` | … (masked) |
    | `catalog.rest.scope` | `PRINCIPAL_ROLE:ALL` (default) |
    | `catalog.rest.oauth2.server.uri` | `http://polaris:8181/api/catalog/v1/oauth/tokens` |
    | `catalog.rest.token` | a pre-issued token *instead of* id/secret — cannot be renewed, see below |
    | `catalog.rest.oauth2.token-refresh-enabled` / `catalog.rest.oauth2.token-exchange-enabled` | per-connection override of the [token-renewal switches](iceberg-catalog-session.md#how-the-token-is-renewed) |

    **AWS Glue flavor** (`catalog.rest.flavor=glue`, or `catalog.rest.auth=sigv4`)

    | Key | Example |
    |---|---|
    | `catalog.rest.signing.name` | `glue` (default) |
    | `catalog.rest.signing.region` | `us-east-1` — falls back to `s3.region` |
    | `catalog.rest.aws.accessKey` / `.secretKey` / `.sessionToken` | optional; fall back to the `s3.*` keys, then to the AWS provider chain (IAM role / env / SSO) |

    `catalog.warehouse` for Glue is the AWS account id, or
    `<account-id>:s3tablescatalog/<bucket>` for S3 Tables. No `prefix` is sent — the endpoint
    derives the catalog path from `warehouse` in its `GET /v1/config` response.

    **Object store (all flavors)**

    | Key | Example |
    |---|---|
    | `s3.endpoint` | `http://minio:9000` |
    | `s3.region` | `us-east-1` |
    | `s3.accessKey` | … |
    | `s3.secretKey` | … (masked) |
    | `s3.pathStyle` | `true` |

    Bare (`accessKey`, `secretKey`, `endpoint`, `region`, `pathStyle`) and `s3.`-prefixed
    spellings are interchangeable: each missing spelling is filled in from its counterpart, so
    an S3 connection reused by id (which stores the bare keys) and an inline `s3.*` block behave
    the same.

    !!! warning "REST catalog flavor"
        For a vanilla Iceberg REST catalog (the `iceberg-rest` image, Nessie, …) set
        `catalog.rest.flavor=rest`. The default `polaris` flavor addresses catalogs by a URL
        prefix (`/v1/{prefix}/namespaces/...`); a vanilla catalog serves `/v1/namespaces/...`
        and a forced prefix yields *"No route for request"*.

    **Where the S3 credentials come from — `s3.credentials`**

    | `s3.credentials` | S3 data is read and written with | Needs |
    |---|---|---|
    | `static` (default) | the connection's `s3.accessKey` / `s3.secretKey` | those two keys on the connection |
    | `vended` | short-lived credentials the catalog issues for each table (access key, secret key and session token) | STS enabled on the catalog's storage, and a user credential in `catalog.rest.token` |

    - **`static`** tells the catalog not to issue credentials (`X-Iceberg-Access-Delegation: ""`),
      so it behaves the same whether or not the Polaris catalog has STS enabled.
    - **`vended`** asks for them (`X-Iceberg-Access-Delegation: vended-credentials`). On a Polaris
      catalog the request is made **as a user**, not as the connection's OAuth client: the bearer
      sent is `catalog.rest.token`, which holds that user's token or `accessKey:secretKey`, and the
      catalog decides what that user may read and write. The connection's client id and secret are
      not used. For a job that runs for a long time prefer `accessKey:secretKey` over a token that
      expires. Create one connection per user and let each job pick the connection to run as.
    - The connection's `s3.endpoint`, when set, is used in place of the endpoint the catalog
      reports with the credentials — the catalog's view of the object store is not always reachable
      from the broker.
    - The S3 keys may stay on a connection whose default is `vended`; they are not used in that
      mode, and a job that chooses `static` needs them.
    - A streaming job can choose for itself with `"s3Credentials"` on its sink (see
      [Streaming](streaming.md)). The order is: the job, then the connection, then the server
      default `itdastream.iceberg.s3.credentials`, then `static`. One job uses one kind throughout.
    - Nothing falls back silently. `static` without the keys, `vended` without a user credential,
      `vended` when the catalog issues nothing, and any value other than the two are errors that
      stop the job at start and say which. (A Glue connection may use `static` without keys: there
      the AWS provider chain — an IAM role — is the credential.)
    - Issued credentials expire. The sink loads its table at every write cycle and commit, and
      once the credentials in use are within
      `itdastream.iceberg.rest.credential.vending.refresh.margin.ms` of their expiry the next load
      replaces them.
    - Replacing a credential on the connection (a rotated token, key or client secret) takes
      effect on running jobs the next time the catalog rejects the old one: the broker signs in
      again with what the connection holds then. No job restart.

=== "Kafka"

    | Key | Example |
    |---|---|
    | `bootstrapServers` | `host1:9092,host2:9092` |

=== "JDBC"

    | Key | Example |
    |---|---|
    | `jdbcUrl` | `jdbc:postgresql://db:5432/mydb` |
    | `username` | … |
    | `password` | … (masked) |

=== "Elasticsearch"

    | Key | Example |
    |---|---|
    | `endpoint` | `http://es:9200` |

=== "NeorunBase"

    | Key | Example |
    |---|---|
    | `mode` | `rest` or `jdbc` |
    | `endpoint` / `jdbcUrl` | per mode |
    | `username`, `password` | … (password masked) |

---

## REST API

JWT or IAM user-token auth; mutations are forwarded to the controller.

- `GET /admin/connections` — list (secrets masked)
- `POST /admin/connections` — create `{connectionId, type, description, properties}`, answers `201`
- `PUT /admin/connections/{id}` — update (a field left as `***` keeps its stored value)
- `DELETE /admin/connections/{id}` — delete
- `POST /admin/connections/test` — accepted, but does not contact the system yet: it always answers `ok`

```bash
curl -X POST http://broker:8080/admin/connections \
  -H "Authorization: Bearer $JWT" -H 'Content-Type: application/json' \
  -d '{
    "connectionId":"prod-iceberg","type":"ICEBERG",
    "properties":{
      "catalog.rest.uri":"http://iceberg-rest:8181",
      "catalog.rest.flavor":"rest",
      "catalog.warehouse":"s3://warehouse/",
      "s3.endpoint":"http://minio:9000","s3.region":"us-east-1",
      "s3.accessKey":"...","s3.secretKey":"...","s3.pathStyle":"true"
    }}'
```

A Polaris connection, where the catalog name is both the warehouse and the URL prefix:

```bash
curl -X POST http://broker:8080/admin/connections \
  -H "Authorization: Bearer $JWT" -H 'Content-Type: application/json' \
  -d '{
    "connectionId":"prod-polaris","type":"ICEBERG",
    "properties":{
      "catalog.rest.uri":"http://polaris:8181/api/catalog",
      "catalog.rest.flavor":"polaris",
      "catalog.warehouse":"prod_catalog",
      "catalog.rest.client_id":"...","catalog.rest.client_secret":"...",
      "catalog.rest.scope":"PRINCIPAL_ROLE:ALL",
      "catalog.rest.oauth2.server.uri":"http://polaris:8181/api/catalog/v1/oauth/tokens",
      "s3.endpoint":"http://minio:9000","s3.region":"us-east-1",
      "s3.accessKey":"...","s3.secretKey":"...","s3.pathStyle":"true"
    }}'
```

The client id and secret are what lets the session renew its token — and re-authenticate if a
renewal ever fails. See [Iceberg Catalog Sessions and OAuth2 Token Renewal](iceberg-catalog-session.md).
