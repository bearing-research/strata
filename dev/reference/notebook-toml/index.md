# notebook.toml

`notebook.toml` is the **committed** configuration for a notebook. It declares the per-notebook environment, mounts, workers, database connections, and any AI/secret-manager wiring. Each cell's own settings (its language, its place in the notebook) live beside its source, in [`cells/<id>.toml`](#cellsidtoml-a-cells-entry), so two people adding a cell change no file in common. The file is human-editable and git-diffable; the matching backend writer round-trips it so external edits survive UI saves.

Runtime state - display outputs, per-cell provenance hashes, console snapshots, `uv sync` timestamps - lives in `.strata/runtime.json`, **not** here. `notebook.toml` only changes when a notebook-wide setting does (a worker, timeout, env, mounts or AI settings); adding, removing or moving a cell writes that cell's files alone.

The schema is defined in `src/strata/notebook/models.py::NotebookToml` and the round-tripping rules in `src/strata/notebook/writer.py`.

## Top-level keys

```toml
notebook_id = "01HZJV4Y9G..."       # required; UUID-like, backend-generated on create
name = "Iris classifier"            # human-readable display name
created_at = 2026-04-12T10:31:00Z
scratchpad = true                   # keep every variable, read or not (`strata scratch`)

worker = "fly-cpu"                  # notebook-level default; overridden by @worker annotations
timeout = 300                       # notebook-level default in seconds; overridden by @timeout
```

| Key | Type | Description |
| --- | --- | --- |
| `notebook_id` | string (required) | Stable opaque ID generated on create. Never edit by hand. |
| `name` | string | Display name. Default: `"Untitled Notebook"`. |
| `created_at` | datetime (UTC) | Set on create; never updated. |
| `scratchpad` | bool \| absent | Keep every variable a cell defines, read or not, so the first cell to read one loads it rather than rerunning the cell that made it. `strata scratch` sets it on its notebook. Absent: only variables a downstream cell reads are stored. |
| `worker` | string \| absent | Notebook-level default worker name. Overridden by cell-level `worker` (below) or `# @worker` annotations. |
| `timeout` | float \| absent | Notebook-level default cell timeout in seconds. Same precedence as `worker`. |

## `[env]` - Notebook environment variables

```toml
[env]
LOG_LEVEL = "info"
DATA_BUCKET = "s3://my-bucket"
ANTHROPIC_API_KEY = ""              # blanked: keys matching KEY/SECRET/TOKEN/PASSWORD/CREDENTIAL
```

**What gets blanked.** Values for keys whose name contains `KEY`, `SECRET`, `TOKEN`, `PASSWORD`, or `CREDENTIAL` are written as empty strings to disk. The blanked entry is still committed so users can see which env vars a notebook *expects* without leaking the value into the repo. A value typed in the Runtime panel stays in the server's memory for the session, and no response or WebSocket frame carries it: clients get `"__strata_masked__"` in its place (see [Update Notebook Default Env](https://bearingresearch.com/strata/dev/reference/rest-api/#update-notebook-default-env)). In a new session the key comes back empty: fill it in the Runtime panel, or let a [secret manager](#secret_manager-external-secret-manager-wiring) fill it. Until then a cell sees the server's own value for that variable, if it has one: an empty secret-looking value is a placeholder, not an override.

**Whole-block elision.** If every entry is either empty or a blanked sensitive key, the writer omits the `[env]` block entirely on save. Typing an API key into the Runtime panel doesn't churn the committed file.

## `[ai]` - LLM configuration for prompt cells

```toml
[ai]
model = "claude-sonnet-4-6"
```

| Key | Type | Description |
| --- | --- | --- |
| `model` | string | Notebook-level default LLM model. Overridden by `# @model <id>` in prompt cells. |
| `base_url` | string | OpenAI-compatible API base URL, e.g. a local Ollama or vLLM server. |
| `api_key` | string | API key. Written to disk as is, not blanked, so it is committed with the file; prefer the Runtime panel. |
| `max_output_tokens` | integer | Max output tokens requested. Default `4096`. |
| `timeout_seconds` | float | Request timeout. Default `60.0`. |

The UI edits `base_url`, `model` and `timeout_seconds` under **Notebook settings → AI**; an
empty field removes its key, and the other keys stay as written.

Every key is optional and overrides the same setting from the notebook's environment (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `GEMINI_API_KEY`, `MISTRAL_API_KEY`, `STRATA_AI_API_KEY`) and from the server's `STRATA_AI_*`. See [Provider configuration](https://bearingresearch.com/strata/dev/guides/cells/prompt/#provider-configuration).

## `[secret_manager]` - External secret-manager wiring

```toml
[secret_manager]
provider = "infisical"
project_id = "62a9b0f1c4..."
environment = "prod"
path = "/notebook-secrets"
base_url = "https://app.infisical.com"
```

Routing-only config for an external secret manager. Infisical is the only supported `provider`. The authentication token for the manager itself lives in the strata-notebook's process environment, **not** here. See [Secret Manager](https://bearingresearch.com/strata/dev/notebook/secrets/).

Allowed keys: `provider`, `project_id`, `environment`, `path`, `base_url`. Unknown keys are dropped on save.

In every mode, `base_url` must be the server's `INFISICAL_HOST` (or the public default when unset); any other host is refused, since the server would log in there with its own credentials.

## `[[mounts]]` - Filesystem mounts

```toml
[[mounts]]
name = "taxi_zones"
uri = "s3://nyc-tlc/misc"
mode = "ro"

[mounts.options]
anon = true
endpoint_url = "https://s3.us-east-1.amazonaws.com"
```

Each mount becomes a `pathlib.Path` variable in the cell namespace. Cells access remote data via standard Path operations; the executor materializes the prefix on first read.

| Key | Type | Description |
| --- | --- | --- |
| `name` | string (required) | Identifier - injected as a `Path` variable in the cell. Must match `[a-zA-Z_][a-zA-Z0-9_]*`. |
| `uri` | string (required) | `file:///path`, a path (`../data` is relative to the notebook's directory), `s3://bucket/prefix`, `gs://bucket/prefix`, `az://container/prefix`. |
| `mode` | `"ro"` \| `"rw"` | Default `"ro"`. |
| `pin` | string \| absent | Pinned version/etag - disables auto-fingerprinting. |
| `options` | table | Backend storage options passed through to fsspec. Common keys: `anon`, `endpoint_url`, `profile`. On a service-mode server and on a remote worker only a few keys are allowed ([below](#mount-options-on-a-shared-server)). |
| `credential` | string \| absent | Name of a server-defined credential ([Named credentials](#named-credentials)) whose fields become fsspec storage options, so no secret lives in this file. `options` still win on a shared key. |
| `doi` | string \| absent | The published dataset the files are from, bare (`10.5061/dryad.8515`). Recorded with each result that reads the mount; changing it reruns nothing. |

Cell-level mounts (`[[mounts]]` in a [cell's entry](#cellsidtoml-a-cells-entry)) supplement notebook-level ones.

A notebook-level mount reaches only the cells that name it. Other cells don't list it,
download it, or run again when it changes, and a read-write one doesn't stop them being
cached. A Python cell calling `eval`, `exec`, `globals`, `locals`, `vars` or `dir` gets
every mount, since its reads can't be told from its source, and so does a cell's test
run, which reads `cell.<name>`. A mount declared on a cell is always bound. An R cell
gets the mounts whose names appear anywhere in its source, comments and strings
included, and every mount if it uses a way of reading a variable by a computed name,
such as `get`, `eval`, `source`, `ls` or `environment`. A SQL cell reads the mounts its
[connection](#connectionsname-named-database-connections) names.

### Mount options on a shared server

On a server in service mode, a mount's `options` may set only these keys, whether or not the mount names a credential:

- **`s3`**: `anon`, `requester_pays`, `version_aware`, `cache_regions`, `default_block_size`, `default_cache_type`, `default_fill_cache`, `use_listings_cache`.
- **`gs`**: `requester_pays`, `version_aware`, `consistency`, `cache_timeout`, `block_size`, `use_listings_cache`, and `token = "anon"` for anonymous reads.
- **`az`**: `anon`, `version_aware`, `blocksize`, `default_cache_type`, `default_fill_cache`, `use_listings_cache`.

Anything else, such as a key, secret, token or token file (`token`, `federated_token_file`), a profile, a tenant or client id, an account name, or where requests go (`endpoint_url`, `client_kwargs`), comes only from the server's [named credentials](#named-credentials) and scheme defaults. A notebook that sets one fails its cell with `mount option 'endpoint_url' cannot be set by a notebook on this server`, before anything is read. Otherwise a notebook could send the server's credentials to a host of its choosing, or have the server read a file and hand it to a token service the author picked. A mount bound for a remote worker is checked before it is sent. A remote worker also holds a mount's options to the same list, whatever mode the server that dispatched it runs in, since its credentials are its operator's: there, put an endpoint or a profile in the worker's own `STRATA_NOTEBOOK_CREDENTIALS`. A personal server's local mounts take any option.

## Named credentials

A mount or a connection can name a credential instead of carrying one:

```toml
[[mounts]]
name = "raw"
uri = "s3://lab-bucket/raw"
credential = "lab-bucket"

[connections.warehouse]
driver = "postgresql"
host = "db.internal"
credential = "warehouse-ro"
```

The server defines what each name means, with `STRATA_NOTEBOOK_CREDENTIALS`:

```bash
STRATA_NOTEBOOK_CREDENTIALS='{
  "lab-bucket":   {"key": "${LAB_AWS_KEY}", "secret": "${LAB_AWS_SECRET}"},
  "warehouse-ro": {"user": "analyst", "password": "${WH_PASSWORD}"}
}'
```

- A mount's fields become fsspec storage options; a connection's become driver `auth`.
- `${VAR}` resolves against the notebook's environment first, which is where a configured [secret manager](#secret_manager-external-secret-manager-wiring) puts what it fetches, and then the server's.
- `${file:/path}` is the file's contents, read each time the name resolves, without trailing line breaks. The path must be absolute and name a regular file of at most 64 KiB, as must a keyless `token` or `federated_token_file` (below). When `STRATA_NOTEBOOK_CREDENTIAL_FILE_ROOTS` is set, the path must also resolve inside one of its directories, checked at each read. A host that writes secrets as files rotates one by rewriting its file, with no restart and no call.
- The **name** is part of a cell's provenance, because a different credential can see different data. The **values** never are, so rotating a secret invalidates nothing.
- A name the server does not define, or a reference that is not set, fails the cell with a message naming the credential.
- `STRATA_NOTEBOOK_MOUNT_CREDENTIALS='{"s3": "org-bucket"}'` applies a credential to every mount of a scheme that names none, so the organization's primary store works without editing notebooks.
- A remote worker resolves names against its own `STRATA_NOTEBOOK_CREDENTIALS`; only the name travels in the dispatch.
- On a service-mode server, and on any remote worker, a mount's own `options` cannot override a credential's fields or name another secret, file or endpoint: see [Mount options on a shared server](#mount-options-on-a-shared-server).
- `STRATA_NOTEBOOK_CREDENTIAL_PATHS='{"lab-a": ["/srv/projects/lab-a"]}'` keeps a name to the notebooks under those directories, for a server that hosts several projects. Anywhere else, the cell fails with `credential 'lab-a' is not available to this notebook`, naming the credential and none of its fields. Mounts, connections and catalogs are all checked, and so is a mount sent to a remote worker, before it is sent. A listed name is not usable outside a notebook at all, for example by a scan through a catalog that names it. Names not listed stay open to every notebook.
- `STRATA_NOTEBOOK_CREDENTIAL_WRITERS='{"lab-bucket": ["user_*", "agent:agt_1/*"]}'` says who may write through a name, as glob patterns over the principal who started the run (`["*"]` is anyone). It gates three writes: an `rw` mount, a `-- @sql connection=... write=true` cell whose connection names the credential, and a [`# @write_table`](https://bearingresearch.com/strata/dev/reference/annotations/python/#write_table) into a catalog whose `strata_credential` names it. Once it is set, even to `{}`, a name not listed is read-only. A write through a name the run may not write with fails before the run with `credential 'lab-bucket' is read-only on this server` or `... is not writable by '<principal>'`, and nothing is staged or written. An `rw` mount from a cell or from `notebook.toml` is checked, and so is one sent to a remote worker, before it is sent. A mount names a credential when its scheme has a default (`STRATA_NOTEBOOK_MOUNT_CREDENTIALS`) as well as when it names its own, and both are checked, since the write uses both. An `rw` mount on `s3`, `gs` or `az` that names no credential, and whose scheme has no default, fails with `a read-write s3 mount must name the source it writes to with credential=<name>`, since it would write as the server's own identity. A `file://` mount is outside the setting. A run with no principal (personal mode) matches only `*`. Unset, every name writes. Reads and provenance are unchanged.

What these settings limit is what Strata stages and syncs back. A cell never receives a credential's resolved values from Strata: the manifest names a mount's local path, not its options. But a value can reach a cell another way, and then the cell can use it directly, whatever the settings say:

- a `${VAR}` that resolves from the notebook's environment, which the cell also gets;
- the server's environment, which reaches every cell unless `STRATA_NOTEBOOK_HARNESS_ENV_ALLOWLIST` is set (a cell under a [harness user](https://bearingresearch.com/strata/dev/deployment/service-mode/#who-a-cell-is-strata_notebook_harness_user) still cannot read the server's own environment through `/proc`);
- on a remote worker, the variables its own credentials reference, under the same allowlist rule.

So a credential is read-only in fact when its values come from the server's environment, the allowlist is set and leaves them out, and the notebook's environment does not hold them.

The `@mount` annotation takes the name too: `# @mount raw s3://lab-bucket/raw ro credential=lab-bucket`.

A name can be keyless, so each source gets its own short-lived identity from a
token file the host keeps fresh, rather than a stored key:

```bash
STRATA_NOTEBOOK_CREDENTIALS='{
  "lab-s3":  {"profile": "lab-s3"},
  "lab-gcs": {"token": "/run/creds/lab-gcs/external-account.json"},
  "lab-az":  {"account_name": "labdata", "tenant_id": "<tenant>", "client_id": "<app>",
              "federated_token_file": "/run/creds/lab-az/token"}
}'
```

- **`s3`**: a profile in `AWS_CONFIG_FILE` with a `web_identity_token_file`.
- **`gs`**: a `token` naming a workload identity federation file (`"type":
  "external_account"`, sourced from a file or a URL). Strata loads it and hands
  gcsfs the credentials; any other `token` reaches gcsfs as given.
- **`az`**: `tenant_id`, `client_id` and `federated_token_file` exchange the
  file's token for the app's, in place of an account key.

Each exchange reads the file again, so a rewritten token is used at the next
refresh without a restart. This holds on a server and on a worker alike.

### Changing them while the server runs

`PUT /v1/admin/notebook-credentials` replaces `notebook_credentials`,
`notebook_mount_credentials`, `notebook_credential_paths`,
`notebook_credential_writers`, `notebook_credential_read_cost` and `catalogs`
together, so a source a host connects, rotates, restricts or removes, with its
egress rate, reaches a running server without closing its sessions:

```bash
curl -X PUT "$STRATA/v1/admin/notebook-credentials" -H 'Content-Type: application/json' -d '{
  "notebook_credentials": {"lab-bucket": {"key": "${file:/run/creds/lab-bucket/key}",
                                          "secret": "${file:/run/creds/lab-bucket/secret}"}},
  "notebook_mount_credentials": {"s3": "lab-bucket"},
  "notebook_credential_paths": {},
  "notebook_credential_writers": null,
  "notebook_credential_read_cost": {"lab-bucket": 0.09},
  "catalogs": {"lake": {"type": "rest", "uri": "https://catalog.example"}}
}'
```

- A value is a literal or a `${file:...}` reference under one of the server's
  `STRATA_NOTEBOOK_CREDENTIAL_FILE_ROOTS` (here `/run/creds`). The path counts
  as inside when it resolves there with every symlink followed; one outside, or
  any `${file:...}` while the setting is empty (the default), is refused with
  `422` naming the path and the setting. The check runs again at each read, so
  a file swapped for a link out of the root afterwards is not read. A file
  rewritten in place is used at the next run with no second call.
- A `${VAR}` reference is always refused with `400` naming the field: the
  server's environment holds its own secrets, such as the proxy token. Variable
  references keep working in the server's startup `STRATA_NOTEBOOK_CREDENTIALS`.
- `notebook_credential_paths`, `notebook_credential_writers` and
  `notebook_credential_read_cost` are required in every body, so leaving one
  out cannot lift a restriction or clear the rates unnoticed: such a body is
  refused with `422` naming the field, and changes nothing. Paths `{}`
  restricts no name; writers `null` is unset (every name writes), and `{}`
  makes every name read-only; read cost `{}` gives no name a rate, so only the
  size threshold can ask.
- Any other setting left out of the body is replaced by its default, as if unset.
- `notebook_credential_read_cost` is dollars per GB for each name, the rate
  [asking before a large read](https://bearingresearch.com/strata/dev/notebook/lake-aware-cells/#asking-before-a-large-read)
  uses. A rate that is not a number, or is negative, NaN or infinite, is
  refused with `422` naming the field, as it is at startup.
- The next run uses the new settings, in a session opened before the call too. A
  running cell keeps what it resolved. A removed name fails its next use naming
  it, as an unknown name does.
- A changed catalog is rebuilt from its new properties at its next use.
- It is validated as the settings are at startup, and a refused body (`400`)
  changes nothing.
- `GET` returns the six settings, rates as set. A credential's literal values read
  `<redacted>`; a `${...}` reference is shown, since it only says where a value
  lives. A catalog shows only the keys known to hold no secret (`type`,
  `warehouse`, `strata_credential`, `s3.region`, `client.region`,
  `glue.region`, `glue.id`, `adls.account-name`, `gcs.project-id`); every other
  value, `uri` included, reads `<redacted>`.
- It changes this process only. A restart goes back to the environment, and
  each replica of a service takes its own call. A remote worker resolves names
  from its own environment and is unaffected.
- Under principal auth it needs the `admin:notebook-credentials` scope. A cell's
  run token never carries an `admin:` scope.

A named catalog in the server's `STRATA_CATALOGS` takes one as
`strata_credential`, so the catalog's secrets (a SQL catalog's database URI, a
REST token, `s3.*` keys) stay out of the catalog config. Not `credential`: that
is pyiceberg's own key, a REST catalog's OAuth `client_id:secret`, and it passes
through to the catalog untouched (as a property, or as a named credential's
field):

```bash
STRATA_CATALOGS='{"lake": {"type": "sql", "warehouse": "s3://lake/wh", "strata_credential": "lake-db"}}'
STRATA_NOTEBOOK_CREDENTIALS='{"lake-db": {"uri": "${LAKE_DSN}", "s3.access-key-id": "${LAKE_KEY}"}}'
```

Its fields become pyiceberg catalog properties, beneath the catalog's own keys.
Wherever a notebook reads the catalog (an `@table` snapshot, a DuckDB cell's
attach and the snapshots of the tables it reads, staleness checks), the
references resolve against the notebook's environment first, as a mount's do.
A scan through `POST /v1/materialize`, including `client.materialize` from a
cell, has no notebook, so it resolves them against the server's environment
only. A missing name fails the read with a message naming it. The
catalog's credential is not part of provenance: a table read is already keyed
by its snapshot.

## `[[workers]]` - Remote worker registry

```toml
[[workers]]
name = "fly-cpu"
backend = "executor"
runtime_id = "fly-cpu-v1"

[workers.config]
url = "https://my-strata-worker.fly.dev/v1/execute"
transport = "direct"
token_env = "STRATA_FLY_WORKER_TOKEN"
```

| Key | Type | Description |
| --- | --- | --- |
| `name` | string (required) | Worker name referenced in `# @worker <name>` annotations. Must match `[a-zA-Z0-9][a-zA-Z0-9._-]*`. |
| `backend` | `"local"` \| `"executor"` | Default `"local"`. `"executor"` for HTTP workers; `"local"` for in-process. |
| `runtime_id` | string \| absent | Stable fingerprint hashed into cell provenance. Bump to invalidate the cache for cells using this worker. |
| `config` | table | Backend-specific. For `"executor"`: `url`, `transport` (`"direct"` push, the default, or `"signed"` pull-model), `token` (literal - dev only), `token_env` (env var name - preferred), and for `"signed"` an optional `strata_url`, the server address the worker uses for the manifest's URLs (default: the server's own URL). See [Workers](https://bearingresearch.com/strata/dev/notebook/workers/). |

## `[connections.<name>]` - Named database connections

```toml
[connections.warehouse]
driver = "postgresql"
host = "warehouse.internal"
database = "analytics"

[connections.warehouse.auth]
user = "${WAREHOUSE_USER}"
password = "${WAREHOUSE_PASSWORD}"

[connections.warehouse.options]
application_name = "strata"
connect_timeout = 5
```

SQL cells reference these by name via `-- @sql connection=<name>`.

| Key | Type | Description |
| --- | --- | --- |
| `<name>` | section header | Connection name - referenced by `-- @sql connection=<name>`. Must match `[a-zA-Z_][a-zA-Z0-9_]*`. |
| `driver` | string (required) | One of the shipped adapters: `duckdb`, `sqlite`, `postgresql`, `snowflake`, `bigquery`. MotherDuck and MySQL are planned but not yet implemented. |
| `auth` | table | `${VAR}` indirections only, resolved at execute time and never hashed into provenance. A personal server reads them from its own process environment. A server in service mode reads them from the notebook's env (`[env]` and its secret manager) and never from its own, so a variable the notebook does not set fails the connection; give a connection a server-held secret with `credential`. |
| `credential` | string \| absent | Name of a server-defined credential ([Named credentials](#named-credentials)) whose fields become driver auth, underneath this block's own `auth`. |
| `options` | table | Driver-specific runtime tunables that don't change which objects the connection sees (`application_name`, `connect_timeout`, etc.). |
| (driver-specific top-level keys) | varies | `uri`, `host`, `account`, `database`, `role`, `path`, ... - interpreted by the driver adapter. |
| `catalog` (DuckDB) | string \| absent | A REST, Glue or SQL catalog to attach under its name, from the server's catalogs or, in personal mode, this file's [`[catalogs.<name>]`](#notebook-catalogs); the query reads each of its tables at the snapshot the cell's provenance folds. See [DuckDB over the lake](https://bearingresearch.com/strata/dev/guides/cells/sql/#duckdb-over-the-lake). |
| `mounts` (DuckDB) | list of strings \| absent | Mounts declared for the cell (`file`, `s3`, `gs` or `az`) to expose as views by name over their Parquet, CSV or JSON files. |

**Malformed connection preservation.** If a `[connections.<name>]` block fails validation (bad name, missing `driver`, etc.), its body is written back verbatim under the same `[connections.<name>]` table on save, so a typo doesn't get silently erased by an unrelated edit. The annotation-validation layer surfaces a user-visible diagnostic.

## `[catalogs.<name>]` - Notebook-level catalogs { #notebook-catalogs }

On a personal server, a notebook can define the Iceberg catalogs its DuckDB
connections attach, instead of the server's `STRATA_CATALOGS`:

```toml
[catalogs.lake]
type = "glue"
"glue.id" = "123456789012"
"glue.region" = "eu-west-1"
strata_credential = "lake-ro"

[connections.lake]
driver = "duckdb"
path = ":memory:"
catalog = "lake"
```

Each entry is a set of PyIceberg catalog properties, the same shape as an
entry in `STRATA_CATALOGS`, and `strata_credential` names a server-defined
[credential](#named-credentials) so no secret is written here. A notebook entry
wins over a server catalog of the same name, as a notebook's workers do.

- Only a DuckDB connection's `catalog` reads these. `@table` and the scans a
  Python cell runs resolve catalog names on the server, so they see the
  server's catalogs only.
- A server in service mode ignores them, and a cell whose connection names one
  fails saying so: on a shared server the operator configures the catalogs.
- The UI edits them under **Notebook settings → Catalogs**. It refuses a
  property that holds a secret, since this file is committed: a name containing
  `secret`, `token`, `password`, `account-key` or `connection-string`,
  pyiceberg's `credential`, an `Authorization` header (`header.Authorization`),
  or a URI with a password in it (`postgresql://user:password@host/db`).
  `strata_credential` names a credential instead. Two names that differ only in
  case are refused too: DuckDB folds them into one.

## `[[variant_group]]` - Active-variant pointers

```toml
[[variant_group]]
group = "model_choice"
active = "logistic"
mode = "sweep"                # optional; absent means "switch"
```

Cells declare group membership via `# @variant <group> <name>` in their source. This block records which member is currently active - only the active cell participates in the DAG.

| Key | Type | Description |
| --- | --- | --- |
| `group` | string (required) | Variant group identifier. Must match the group name used in `# @variant`. |
| `active` | string (required) | Currently active variant name within the group. Empty means the first variant in source order. Ignored in sweep mode. |
| `mode` | `"switch"` \| `"sweep"` \| absent | `switch` (the default, written by leaving the key out) runs only the active variant; `sweep` runs every variant and hands downstream cells a `{variant: value}` dict. Any other value is treated as `switch` and flagged by annotation validation. |

## `cells/<id>.toml` - a cell's entry

Each cell has an entry file beside its source, named by the cell's id. A cell is in the
notebook when its entry is; the file's name is the id.

```toml
# cells/e5f6g7h8.toml
file = "e5f6g7h8.py"
language = "python"
order = "a1Kx7Qp2"
worker = "fly-cpu"            # cell-level override of notebook default
timeout = 600                 # cell-level override

[env]                         # cell-level env additions (same blanking rules)
CUDA_VISIBLE_DEVICES = "0"

[[mounts]]                    # cell-level mount additions
name = "model_weights"
uri = "s3://my-models/bge-large"
mode = "ro"
```

| Key | Type | Description |
| --- | --- | --- |
| (file name) | string | The cell's id: `cells/<id>.toml`. Backend generates an 8-character UUID prefix when cells are created via UI / REST; hand-written ones can use any unique string (e.g. `seed`, `top-orders`). This is what `@after` and `@loop start_from=` resolve against - **not** `@name`. See [Cell IDs](https://bearingresearch.com/strata/dev/reference/annotations/python/#cell-ids). |
| `file` | string (required) | Path to the cell source under `cells/`. The backend names a new cell's file by its language: `<id>.py`, `<id>.sql`, `<id>.prompt`, `<id>.md`, `<id>.r` or `<id>.widget`. The name is only for outside editors; `language` decides how the cell runs. |
| `language` | `"python"` \| `"prompt"` \| `"sql"` \| `"markdown"` \| `"r"` \| `"widget"` (required) | How the cell runs. There is no default and the file's extension is never read for it: a notebook with a cell that leaves it out does not open, and the error names the entry file. |
| `order` | string | Display order: cells sort by it, and by id when two are equal. A key that sorts between any two others (`a0`, `a0V`, `a1`), so placing or moving a cell rewrites its own entry alone. A placed cell's key ends in random characters, so two people adding a cell at the same spot on two branches get distinct keys. Hand-written keys work: any string sorts, and one out of place is given a new key when a cell next to it moves. Default `""`, first. |
| `worker` | string \| absent | Cell-level worker override. Beaten by `# @worker` in the cell source. |
| `timeout` | float \| absent | Cell-level timeout override. Beaten by `# @timeout`. |
| `env` | table | Cell-level env additions / overrides. Same sensitive-key blanking as the notebook-level `[env]`. |
| `mounts` | array of `MountSpec` | Cell-level mounts. Supplement notebook-level mounts. |
| `created_by` | string \| absent | Who added the cell. Written by the server, not meant to be hand-edited. |
| `updated_by` | string \| absent | Who last changed it. |

`created_by` and `updated_by` record who wrote a cell, so a reader can tell cells an agent wrote from cells a person did. The value is the authenticated principal where the server has one. Otherwise it is what the client declared: `local` for the browser, or an external agent's own name sent through MCP or `--author`. In personal mode nothing checks that declaration, so treat it as a claim rather than an attestation. Both keys are absent on cells written before authorship was recorded.

An edit to a cell's source rewrites its entry when it changes who last edited it, and at no other time. So one person editing their own cell never touches the entry, and the first edit by someone else touches it once.

### From a `[[cells]]` list

A notebook from before entries listed its cells in `notebook.toml`, under `[[cells]]`
with a numeric `order`, beside an `updated_at`. Opening it moves each cell to its own
entry, in the order the list gave, and drops both keys; the rest of `notebook.toml`,
comments included, stays as it was. The move writes the same files on every machine,
so two people who open one commit and push merge cleanly. A cell that already has an
entry keeps it. A list entry that cannot be read stops the move before anything is
written, and the error names the cell.

## Annotation precedence

When the same piece of metadata is declared in multiple places, the most specific wins:

1. `# @worker X` / `# @timeout T` / `# @env K=V` annotations in the cell source (highest)
2. Cell-level `worker` / `timeout` / `env` in the cell's entry (`cells/<id>.toml`)
3. Notebook-level `worker` / `timeout` / `env` in the top-level table

Annotations are the canonical per-cell configuration surface; there's no UI editor for per-cell overrides. See [Annotations](https://bearingresearch.com/strata/dev/reference/annotations/).

## `[r]` (legacy)

A `[r]` block from an older release is written back as it was read and otherwise ignored. The R runtime state (lockfile hash, last sync, R version) lives in `.strata/runtime.json`.

## What lives elsewhere

| Belongs in `.strata/` (runtime state, gitignored) | Belongs in `notebook.toml` |
| --- | --- |
| Cached display outputs (DataFrames, plots, scalars) | Cell IDs, source filenames, order |
| Per-cell provenance hashes | Cell-level worker/timeout/env overrides |
| Per-cell console (stdout/stderr) snapshots | Mounts, workers, connections, variant pointers |
| `uv sync` timestamps | AI default model, secret-manager routing |
| Artifact-store SQLite + blobs | Notebook name, created/updated timestamps |

Runtime writers never touch `notebook.toml`; structural-edit writers never touch `.strata/`. The invariant is enforced at the writer layer.

### What to commit

`strata new` writes a `.gitignore` covering the runtime side, so `git add -A`
in a notebook directory stages the right things. It never replaces an existing
one; `strata new --no-git` skips it.

The committed set is:

- `notebook.toml`
- `pyproject.toml` and `uv.lock` (plus `renv.lock` for R notebooks)
- everything under `cells/`, including cell tests
- the `.gitignore` itself

The `.mcp.json` and `CLAUDE.md` that `strata agent` writes are ignored: each
launch rewrites them with the server's port and the session id, so they
describe one machine's run rather than the notebook. So is `work/`, the
directory cells run in and write their files to.

The rules live in `strata.notebook.layout`: `committed_paths()` returns the
set for a given directory and `IGNORED_PATTERNS` is what the `.gitignore`
contains, so this list is a rendering of the code rather than a second source
that drifts from it. The ZIP and snapshot exports carry exactly
`committed_paths()`, and `strata import` writes those files back.

## Round-trip safety

The writer preserves unknown top-level keys verbatim. If you hand-edit the file with a key the parser doesn't know about, it survives saves - useful for experimental settings or external tooling. A malformed `[connections.<name>]` block (no `driver`, etc.) is likewise written back verbatim under its own `[connections.<name>]` table so you don't lose the data while you debug.
