# Remote Thread Store

Remote thread storage lets many Codex app-server processes share a thread
without writing rollout JSONL, SQLite state, or file locks below `CODEX_HOME`.
The Rust app-server connects directly to the data services. The Python SDK and
a FastAPI service only pass configuration and child-process environment
variables; they never proxy database operations or send credentials over
app-server JSON-RPC.

## Configuration

Secrets belong in the process environment, not `config.toml`:

```toml
[experimental_thread_store]
type = "remote"

[experimental_thread_store.mongo]
url_env = "CODEX_REMOTE_MONGO_URL"
database = "codex"

[experimental_thread_store.mysql]
url_env = "CODEX_REMOTE_MYSQL_URL"
database = "codex"

[experimental_thread_store.redis]
url_env = "CODEX_REMOTE_REDIS_URL"
namespace = "codex:production"
acquire_timeout_ms = 30000
lease_ttl_ms = 120000
```

The configured MySQL/MariaDB URL must connect to an existing server-level
database (or omit the database path). By default, the runtime account needs
`CREATE` on the named database and read/write access to its tables. If database
migrations provision the schema and tables separately, set
`experimental_thread_store.mysql.auto_create_schema = false`. In this mode the
thread and queue stores check the required tables and columns with `SELECT`
and use the existing schema with CRUD grants.
The first remote thread-store operation also verifies MongoDB and Redis
connectivity and ensures the MongoDB history index exists. A missing
connection variable, an invalid database/namespace name, or an unavailable
service prevents remote thread operations from starting; Codex never falls
back to local persistence.

For FastAPI, use `RemoteThreadStoreConfig`:

```python
from openai_codex import Codex, CodexConfig, RemoteThreadStoreConfig

store = RemoteThreadStoreConfig(
    mongo_url=settings.mongo_url,
    mongo_database="codex",
    mysql_url=settings.mysql_server_url,
    mysql_database="codex",
    redis_url=settings.redis_url,
    redis_namespace="codex:production",
)
codex = Codex(CodexConfig(remote_thread_store=store))
```

Pass `mysql_auto_create_schema=False` to `RemoteThreadStoreConfig` to use the
pre-provisioned MariaDB schema.

The SDK passes the URLs to the app-server as `CODEX_REMOTE_MONGO_URL`,
`CODEX_REMOTE_MYSQL_URL`, and `CODEX_REMOTE_REDIS_URL`, and keeps them out of
the config's `repr()`. The app-server checks at startup that all three are set
and that the database and namespace names are valid.

Load `settings.*_url` from the service's secret manager. Do not populate them
from an HTTP request, log them, or store them in rollout items.

## Provisioned resources

The app-server uses the following resources. Redis keys are created only while
their leases are held.

### MongoDB

| Collection | Purpose | Required index |
| --- | --- | --- |
| `thread_rollout_items` | Canonical append-only history. Each document maps to exactly one former rollout JSONL line. | Unique `{ thread_id: 1, ordinal: 1 }` |
| `models` | Optional per-model metadata, managed by you. See [Model metadata](#model-metadata). | Unique `{ model_provider: 1, model: 1 }` |

Each document contains `thread_id`, monotonically increasing `ordinal`, and
`item_json`, the serialized `RolloutItem`. The unique compound index makes an
append retry safe and preserves replay order independent of MongoDB object
IDs.

#### Model metadata

With the remote thread store enabled, Codex looks up the model in the `models`
collection before it uses the bundled catalog (`xai_models.json`,
`openrouter_models.json`, `huggingface_models.json`, `models.json`). Without a
document, a model missing from the bundled catalog gets generic default
parameters, as before. Local and in-memory thread stores never read MongoDB.

Each document is keyed by the provider ID and the exact model slug. Every other
field uses the bundled `models.json` field names:

```js
db.models.insertOne({
  model_provider: "openrouter",      // provider ID: xai, openrouter, huggingface, or a [model_providers] key
  model: "qwen/qwen3.8-coder-max",   // exact slug passed as `model`
  display_name: "Qwen3.8 Coder Max",
  context_window: 262144,
  max_context_window: 262144,
  default_reasoning_level: "high",
  supported_reasoning_levels: [
    { effort: "medium", description: "Balanced" },
    { effort: "high", description: "Deep reasoning" }
  ],
  apply_patch_tool_type: "freeform",
  truncation_policy: { mode: "tokens", limit: 10000 }
})
```

- A document can set any subset of fields. Omitted fields keep the bundled
  entry's value, or the generic defaults when the model is not bundled. Nested
  objects merge key by key; arrays and `null` replace the value.
- A document for a bundled model overrides that model's bundled parameters.
- Session settings such as `model_context_window`, `model_auto_compact_token_limit`
  and `base_instructions` still take precedence over the document.
- Whole-number values written by mongosh (stored as doubles) are read as
  integers.
- Lookups are cached per process for 60 seconds, so an edit takes effect within
  a minute without a restart.
- If MongoDB is unreachable (5 second limit per lookup) or a document does not
  match the field types, Codex logs a warning and uses the bundled or default
  parameters.
- The collection only changes model parameters. It does not add models to the
  model list returned by `model/list`.

Codex creates the unique `{ model_provider: 1, model: 1 }` index on first use.
If the runtime account cannot create indexes, create it during provisioning:

```js
db.models.createIndex({ model_provider: 1, model: 1 }, { unique: true })
```

### MySQL or MariaDB

| Table | Purpose |
| --- | --- |
| `remote_threads` | One row per thread: complete queryable thread summary JSON, archive timestamp, and the next Mongo rollout ordinal. |
| `queued_items` | Queued user submissions, ordered per thread. |
| `queued_queue_locks` | One row per thread, locked to serialize queue writers. |
| `queued_queue_revisions` | Append-only queue change log. |
| `queued_thread_revisions` | Latest queue revision per thread. |

`remote_threads.thread_id` is the primary key. Summary updates run in a
row-locked transaction, and archive, unarchive and delete also hold the thread
writer lease. `next_ordinal` is the commit point for history: an append
writes the Mongo documents first, then advances `next_ordinal` with a
compare-and-set. Readers only return documents below `next_ordinal`, and the
next append replaces documents left behind by an append that failed half-way.
The MySQL database name must use only letters, digits, and underscores, which
prevents dynamic-DDL identifier injection.

### Redis

| Key pattern | Purpose | Lifetime |
| --- | --- | --- |
| `<namespace>:thread-writer:<thread-id>` | Exclusive writer lease for a live thread. | Configured `lease_ttl_ms`, renewed on persistence boundaries. |
| `<namespace>:chatgpt-auth:<account-id>:<user-id>` | Shared copy of a ChatGPT login (the exact `auth.json` document). | No expiry; replaced on every login and token refresh. |
| `<namespace>:chatgpt-auth-lock:<account-id>:<user-id>` | Refresh lock for that login. | 90 seconds, released by its owner after the refresh is published. |
| `<namespace>:chatgpt-auth-signed-out:<account-id>:<user-id>` | `login_owner_id` of a login that was logged out, so other processes sign out too. | 30 days. |

Leases are acquired with `SET key token NX PX ttl`. Release and renewal use
owner-token-checked Lua scripts so one process cannot delete or extend a lease
that a different process has acquired. A background task renews each lease
while its thread stays loaded, including idle periods. The owning app-server
releases its lease on thread shutdown, discard, and deletion; archive and
unarchive of a thread that is not loaded take a short-lived lease. A second
process that resumes a loaded thread waits up to `acquire_timeout_ms` and then
fails with a conflict.

### Shared ChatGPT login

With the remote store enabled, app-server processes that sign in with ChatGPT
share that login through Redis, so only one process spends each single-use
refresh token. The key is the ChatGPT workspace id plus the user id from the
login's id token; email is not used because it can change and one email can
belong to several workspaces. API-key logins and externally supplied
ChatGPT tokens are not shared.

- After a browser or device-code ChatGPT login completes, the app-server writes
  the new `auth.json` document to Redis. If that write fails, the login is
  reported as failed (`account/login/completed` with `success: false`), even
  though `auth.json` was saved locally.
- Before any token refresh, the app-server reads the Redis copy. If another
  process already refreshed (different refresh token, newer `last_refresh`),
  it writes that copy to its local `auth.json` and uses it without calling
  OpenAI.
- Otherwise it takes the refresh lock with `SET key owner NX PX 90000`,
  checks Redis again, refreshes, saves `auth.json`, writes the new document to
  Redis and releases the lock with an owner-checked script. Processes waiting
  for the lock poll Redis and adopt the published copy, giving up after 100
  seconds.
- If Redis cannot be reached, the refresh fails instead of running without the
  lock. Requests keep working until the current access token expires.
- If Redis fails between a successful refresh and the publish, the app-server
  retries for up to an hour in the background.
- Logout signs the login out everywhere. Under the refresh lock, the
  app-server deletes the Redis copy and writes a signed-out marker holding
  the login's `login_owner_id`, then revokes the tokens with OpenAI and
  removes the local `auth.json`. If Redis cannot be reached, logout fails and
  nothing is changed or revoked.
- Other processes sign themselves out (removing their local `auth.json`,
  without calling OpenAI) when they see the marker: at their next refresh, or
  within a minute through a background check that also adopts copies other
  processes refreshed. A later login of the same account has a new
  `login_owner_id`, so an old marker does not affect it.

Codex does not restore `auth.json` from Redis on startup. To bring up a new
process, write the stored value to `$CODEX_HOME/auth.json` before starting the
app-server: it is the same JSON that Codex writes to disk.

## Local-storage guarantee and current capability boundary

Selecting `remote` prevents the app-server from initializing the local SQLite
runtime and does not create rollout JSONL or thread writer lock files. The
remote store has no path-addressed rollout API, so callers must use `thread_id`
rather than a local rollout path.

The durable submission queue uses the MySQL tables above. SQLite-backed
services that have not yet been ported to the remote relational backend (for
example goals, memory jobs, structured logs, sections, projects, attachments,
and paginated-history projections) are disabled in remote mode, and threads
use legacy (non-paginated) history. This is intentional: unsupported services must fail
explicitly rather than creating local state and violating the no-local-storage
guarantee. Their eventual migration belongs in separate versioned MySQL
tables and MongoDB collections, with a documented migration version per
service.

## Operations and recovery

- Back up MySQL and MongoDB together. Mongo history is canonical; MySQL holds
  discovery metadata and the append ordinal.
- Use TLS URLs and service identities with access limited to the configured
  MongoDB database, MySQL database, and Redis namespace.
- If a process dies without shutting down (for example `kill -9`), its Redis
  lease expires after `lease_ttl_ms`; until then, resuming that thread
  elsewhere fails with a conflict. A later resume obtains a new lease and
  replays MongoDB documents in ordinal order. A graceful shutdown releases
  leases immediately.
- Keep `lease_ttl_ms` above the longest expected persistence operation. Every
  persist/flush/append operation renews ownership before writing.

## Local testing

On macOS, Homebrew runs all three services on localhost:

```sh
brew tap mongodb/brew
brew install mongodb-community mysql redis
brew services start mongodb-community
brew services start mysql
brew services start redis

mysql -uroot -e "
CREATE DATABASE IF NOT EXISTS codex;
CREATE USER IF NOT EXISTS 'codex'@'localhost' IDENTIFIED BY 'codex';
CREATE USER IF NOT EXISTS 'codex'@'%' IDENTIFIED BY 'codex';
GRANT ALL ON codex.* TO 'codex'@'localhost';
GRANT ALL ON codex.* TO 'codex'@'%';"

export CODEX_REMOTE_MONGO_URL="mongodb://127.0.0.1:27017"
export CODEX_REMOTE_MYSQL_URL="mysql://codex:codex@127.0.0.1:3306/codex"
export CODEX_REMOTE_REDIS_URL="redis://127.0.0.1:6379/0"
```

Inspect what the app-server stored:

```sh
mysql -ucodex -pcodex -h127.0.0.1 codex -e "SELECT thread_id, next_ordinal, archived_at FROM remote_threads"
mongosh codex --quiet --eval "db.thread_rollout_items.countDocuments()"
redis-cli --scan --pattern "codex:*"
```

The thread-store integration tests run when these variables point at
disposable services. They create their own databases, so the MySQL user needs
`CREATE` on new databases (for example `root`):

```sh
CODEX_REMOTE_TEST_MONGO_URL="mongodb://127.0.0.1:27017" \
CODEX_REMOTE_TEST_MYSQL_URL="mysql://root:PASSWORD@127.0.0.1:3306" \
CODEX_REMOTE_TEST_REDIS_URL="redis://127.0.0.1:6379/0" \
cargo test -p codex-thread-store remote
```

To also exercise a pre-provisioned schema, create the listed MariaDB tables
using a separate provisioning account. Set
`CODEX_REMOTE_TEST_MYSQL_PROVISIONED_URL` to a user with only `SELECT`, `INSERT`,
`UPDATE`, and `DELETE` on that disposable schema and set
`CODEX_REMOTE_TEST_MYSQL_PROVISIONED_DATABASE` to its name.
