# Hazelcast MCP Server (multi-cluster)

A [Model Context Protocol (MCP)](https://modelcontextprotocol.io/) server that gives AI agents controlled
access to **one or more Hazelcast clusters, of different versions, through a single endpoint**.
It wraps the Hazelcast Java client and exposes maps, queues, lists, sets, multimaps, topics,
ringbuffers and SQL as MCP tools.

> **Fork notice.** This repository is a fork of [bhmortim/Hazelcast-MCP](https://github.com/bhmortim/Hazelcast-MCP)
> (Apache License 2.0). It is **not an official Hazelcast product**. See
> [Changes from the upstream project](#changes-from-the-upstream-project) for what was modified.

What this fork is built for:

- **Several clusters behind one server.** Every tool takes a `cluster` argument; `list_clusters` tells the
  agent what exists and what each cluster can do.
- **Mixed versions.** One client jar (Hazelcast 5.7.0) talks to members from 5.3 upwards. Capabilities are
  derived per cluster from the member version, the edition and the client jar.
- **Safe defaults.** Read-only unless a cluster is explicitly opened for writes, SQL limited to `SELECT`,
  secrets only from the environment, an audit line for every call, loopback bind by default.
- **Resilience.** The server starts with any cluster down, keeps serving the others and reconnects on its own.

## Contents

- [Quick start](#quick-start)
- [Configuration](#configuration)
- [Capabilities and version compatibility](#capabilities-and-version-compatibility)
- [Tools](#tools)
- [Resources and prompts](#resources-and-prompts)
- [Security model](#security-model)
- [Deploying on OpenShift](#deploying-on-openshift)
- [Build, test and CI](#build-test-and-ci)
- [What was and was not verified](#what-was-and-was-not-verified)
- [Changes from the upstream project](#changes-from-the-upstream-project)
- [License and attribution](#license-and-attribution)

## Quick start

Two single-member clusters of different versions (5.3 and 5.7) and one MCP server in front of both:

```bash
HAZELCAST_MCP_TRANSPORT=http docker compose up --build
```

The MCP endpoint is `http://localhost:3000/mcp` (Streamable HTTP, published on 127.0.0.1 only).
Cluster `legacy` is read-only (the default); cluster `current` has writes enabled. See
[`docker/hazelcast-mcp-compose.yaml`](docker/hazelcast-mcp-compose.yaml).

Connect a client:

```bash
# Claude Code
claude mcp add --transport http hazelcast http://localhost:3000/mcp
```

Claude Desktop speaks stdio only, so bridge with [`mcp-remote`](https://www.npmjs.com/package/mcp-remote):

```json
{
  "mcpServers": {
    "hazelcast": {
      "command": "npx",
      "args": ["-y", "mcp-remote", "http://localhost:3000/mcp"]
    }
  }
}
```

Then try: *"List the clusters. Put `{"hello":"world"}` under key `k1` into map `demo` on the current
cluster, and show me what happens if you try the same on the legacy cluster."*

Without Docker:

```bash
./mvnw clean package -DskipTests
java -jar target/hazelcast-mcp-server-1.0.0-SNAPSHOT.jar /path/to/hazelcast-mcp.yaml
```

Requires Java 17+. Start from [`hazelcast-mcp.example.yaml`](hazelcast-mcp.example.yaml).

## Configuration

The configuration file is passed as the first program argument. Without an argument the server looks
for `hazelcast-mcp.yaml` in the working directory and then falls back to a built-in default (one local
cluster, read-only, stdio). **An invalid file stops startup**: unknown keys, YAML errors, a missing
file, duplicate ids or unresolved secret references are errors, not warnings.

### Clusters

```yaml
hazelcast:
  connection:                      # defaults for all clusters
    connectTimeoutSeconds: 10      # one connection attempt (1-600)
    retryIntervalSeconds: 15       # pause between attempts to an unreachable cluster (1-3600)
  clusters:
    - id: core                     # value of the 'cluster' tool argument; letters, digits, '-', '_'
      name: core-prod              # Hazelcast cluster name
      members: ["hz-core-1:5701", "hz-core-2:5701"]
      edition: community           # community | enterprise (declared: a client cannot detect it)

    - id: payments
      name: payments-prod
      members: ["hz-pay-1:5701"]
      edition: enterprise
      connection:
        connectTimeoutSeconds: 5   # per-cluster override
      security:
        username: "mcp-reader"     # password: see Secrets
      access:                      # replaces the top-level 'access' block for this cluster
        mode: allowlist
        allowlist:
          maps: ["payment-status", "fx-rates"]
        operations:
          sql: true
          write: false
          clear: false

mcp:
  server:
    transport: "http"              # stdio | http (Streamable HTTP) | sse-legacy
    http:
      host: "127.0.0.1"            # default; see Security model before binding wider
      port: 8080

access:                            # default for clusters without their own 'access' block
  mode: "all"
  operations:
    sql: true
    write: false
    clear: false
```

`cluster` is **required** on every tool call when more than one cluster is configured and optional
with exactly one. A missing or unknown id is answered with the list of configured ids.

**Single-cluster form.** The original layout still works and is treated as one cluster with the id
`default`:

```yaml
hazelcast:
  cluster:
    name: "dev"
    members: ["127.0.0.1:5701"]
```

Use one form or the other; mixing both is rejected.

### Secrets

Passwords, tokens and keystore passwords are **never read from the YAML file**. A value written there
(`password:`, `token:`, `keystorePassword:`, `truststorePassword:`) is rejected at startup, without
being echoed. They are resolved in this order:

| Source | Example |
|---|---|
| Explicit environment reference | `passwordEnv: MY_VARIABLE` |
| Mounted secret file (trailing newline stripped) | `passwordFile: /var/run/secrets/hz/password` |
| Conventional variable name | `HAZELCAST_MCP_CLUSTER_<ID>_PASSWORD` |

`<ID>` is the cluster id in upper case with `-` replaced by `_` (`core-prod` → `CORE_PROD`). The same
pattern exists for `_TOKEN`, `_KEYSTORE_PASSWORD` and `_TRUSTSTORE_PASSWORD`, each with matching
`…Env` / `…File` keys. For the single-cluster form the older `HAZELCAST_MCP_SECURITY_PASSWORD` and
`HAZELCAST_MCP_SECURITY_TOKEN` (and `HAZELCAST_MCP_TLS_KEYSTORE_PASSWORD` /
`HAZELCAST_MCP_TLS_TRUSTSTORE_PASSWORD`) are honoured as well.

A username without a resolvable password, or a reference to a variable that is not set, stops startup.

> **Only configure credentials for clusters that have security enabled.** A Community member has no
> security and *rejects* a client that presents username/password credentials (observed on 5.3.8).

### Access control

Per cluster (or globally through the top-level `access` block):

```yaml
access:
  mode: "allowlist"          # "all" (default), "allowlist" or "denylist"
  allowlist:                 # an empty list for a type means "all of that type"
    maps: ["session-cache"]
    queues: []
    lists: []
    sets: []
    multimaps: []
    topics: []
    ringbuffers: []
    atomics: []
    vectors: []
  denylist:                  # used when mode is "denylist"
    maps: ["internal-config"]
  operations:
    sql: true                # false disables all SQL tools
    write: false             # false = read-only; SQL accepts a single SELECT only
    clear: false             # map_clear / queue_clear; effective only together with write
```

### Environment variables

| Variable | Description |
|---|---|
| `HAZELCAST_MCP_TRANSPORT` | `stdio`, `http` (alias `sse`) or `sse-legacy` |
| `HAZELCAST_MCP_HTTP_HOST` / `HAZELCAST_MCP_HTTP_PORT` | HTTP bind address and port |
| `HAZELCAST_MCP_ACCESS_MODE` | Mode of the top-level `access` block |
| `HAZELCAST_MCP_CLUSTER_<ID>_PASSWORD` / `_TOKEN` / `_KEYSTORE_PASSWORD` / `_TRUSTSTORE_PASSWORD` | Secrets of cluster `<ID>` |
| `HAZELCAST_MCP_CLUSTER_NAME`, `HAZELCAST_MCP_CLUSTER_MEMBERS`, `HAZELCAST_MCP_SECURITY_USERNAME` | Single-cluster form only; ignored (with a warning) when `hazelcast.clusters` is used |
| `HAZELCAST_MCP_CONFIG` | Container image only: path of the configuration file |

### Connection behaviour

- Nothing has to be reachable at startup. The server makes one bounded, parallel attempt per cluster
  (at most the connect timeout) and then starts serving regardless of the outcome.
- A cluster that is down fails only its own calls, immediately and with an explanation. It is retried
  in the background every `retryIntervalSeconds` and on demand once that interval has passed.
- If an established connection is lost, calls fail fast instead of hanging; the connection is
  re-established automatically when the members return.
- `System.exit` is not used. Only an invalid configuration or a transport that cannot start (for
  example a port in use) ends the process, with a non-zero status.

## Capabilities and version compatibility

On connect the server reads the **lowest member version** (a client cannot ask for the cluster
version), combines it with the configured edition and with what the client jar supports, and derives
a capability set per cluster:

| Capability | Members | Client jar |
|---|---|---|
| Map, Queue, List, Set, MultiMap, Topic, Ringbuffer | 5.3+, any edition | any |
| SQL | 5.3+, any edition; the Jet engine must be enabled on the members¹ | any |
| AtomicLong (CP Subsystem) | 5.3–5.4 any edition; **5.5+ Enterprise only** | must contain CP: Enterprise client, or a Community client older than 5.5 |
| VectorCollection | **5.5+ Enterprise only** | Enterprise client (the API is not in the Community jar) |
| Cluster TLS (connection, not a tool) | Enterprise | Enterprise client |

¹ Jet is enabled by default in the Docker/ZIP distributions and disabled by default for embedded
members. With Jet off, SQL tools answer with a clear message; other tools are unaffected.

- A call that the addressed cluster cannot serve is rejected with that cluster's version and edition,
  e.g. `Tool 'atomic_get' is not supported on cluster 'cache' (Hazelcast 5.7.0, community edition): …`.
- A tool that **no** configured cluster can serve is not registered at all. A cluster that has not
  been reachable yet has an unknown version and counts as "might support".
- `list_clusters` shows the result per cluster, including the reason for everything unsupported.

### Community client (default) and Enterprise client

The default build bundles the **Hazelcast Community client 5.7.0**. With it:

- all core structures and SQL work against 5.3 and 5.7 members (integration-tested, see below);
- `atomic_*` and `vector_*` are never registered (the Community client has had no CP support since
  5.5 and does not contain the VectorCollection API), so 49 tools are published instead of 58;
- a cluster with `tls.enabled: true` cannot be connected ("SSL/TLS requires Hazelcast Enterprise").

An optional Maven profile swaps in the Enterprise client, which lifts these three limits:

```bash
./mvnw -Penterprise clean package
```

The Enterprise client jar is published only in Hazelcast's own Maven repository and needs no license
key on the client side. **This profile and the Enterprise-only features could not be built or tested
while this fork was written** (no access to that repository or to a licensed member). The code detects
the client edition at run time, so nothing else has to change, but treat TLS, AtomicLong and
VectorCollection as unverified until you have run them against your own Enterprise cluster.

## Tools

Every tool below except `list_clusters` takes the additional argument `cluster` (the id of a
configured cluster).

#### Clusters and discovery

| Tool | Description |
|------|-------------|
| `list_clusters` | Configured clusters with id, cluster name, connection status, version, edition, member count and capabilities |
| `list_structures` | Every distributed object of a cluster: maps, queues, lists, sets, topics, and more |

#### IMap (13 tools)

| Tool | Description |
|------|-------------|
| `map_get` | Get a single entry by key |
| `map_put` | Put a key-value pair (supports JSON values) |
| `map_delete` | Remove an entry by key |
| `map_get_all` | Batch get multiple keys at once |
| `map_put_all` | Batch put multiple entries |
| `map_size` | Get the number of entries |
| `map_keys` | List all keys (with optional limit) |
| `map_values` | List all values (with optional limit) |
| `map_contains_key` | Check if a key exists |
| `map_clear` | Remove all entries (requires `write: true` and `clear: true`) |
| `map_put_if_absent` | Atomic insert: only writes if the key doesn't already exist |
| `map_replace` | Atomic replace with optional compare-and-set (old value check) |
| `map_entry_set` | Bulk key-value retrieval with optional server-side SQL predicate filtering |

#### SQL (4 tools)

| Tool | Description |
|------|-------------|
| `sql_execute` | Run a SQL statement with positional parameters and pagination. On a read-only cluster only a single `SELECT` is accepted |
| `sql_create_mapping` | Create a SQL mapping for an IMap (requires `write: true`) |
| `sql_drop_mapping` | Remove a SQL mapping (requires `write: true`) |
| `sql_show_mappings` | List all SQL mappings |

#### IQueue (6 tools)

| Tool | Description |
|------|-------------|
| `queue_offer` | Add an item to the tail of the queue |
| `queue_poll` | Remove and return the head item |
| `queue_peek` | View the head item without removing it |
| `queue_size` | Get the number of items in the queue |
| `queue_drain` | Remove multiple items at once (batch dequeue) |
| `queue_clear` | Remove all items (requires `write: true` and `clear: true`) |

#### IList (5 tools) and ISet (5 tools)

| Tool | Description |
|------|-------------|
| `list_add` | Add an item (optionally at a specific index) |
| `list_get` | Get an item by index |
| `list_remove` | Remove an item by index |
| `list_size` | Get the list length |
| `list_sublist` | Get a range of items by index (from/to) |
| `set_add` | Add an item (no-op if already present) |
| `set_remove` | Remove an item |
| `set_contains` | Check if an item exists |
| `set_size` | Get the set size |
| `set_get_all` | Get all items |

#### MultiMap (7 tools)

| Tool | Description |
|------|-------------|
| `multimap_put` | Add a value for a key (allows multiple values per key) |
| `multimap_get` | Get all values for a key |
| `multimap_remove` | Remove a specific value or all values for a key |
| `multimap_keys` | List all keys |
| `multimap_values` | List all values |
| `multimap_size` | Total entry count across all keys |
| `multimap_value_count` | Count values for a specific key |

#### ITopic (2 tools) and Ringbuffer (5 tools)

| Tool | Description |
|------|-------------|
| `topic_publish` | Publish a message (JSON or plain text) to all subscribers |
| `topic_info` | Get topic statistics |
| `ringbuffer_add` | Append an item (overwrites oldest when full) |
| `ringbuffer_read` | Read a single item by sequence number |
| `ringbuffer_read_many` | Read a batch of items from a starting sequence |
| `ringbuffer_size` | Current number of items stored |
| `ringbuffer_capacity` | Maximum capacity of the ringbuffer |

#### AtomicLong (5 tools) and VectorCollection (4 tools): Enterprise client only

`atomic_get`, `atomic_set`, `atomic_increment`, `atomic_decrement`, `atomic_compare_and_set`;
`vector_search`, `vector_put`, `vector_get`, `vector_delete`. Registered only when the bundled client
and at least one configured cluster support them (see [Capabilities](#capabilities-and-version-compatibility)).

## Resources and prompts

Resources are read-only context; every URI names its cluster:

| URI | Content |
|---|---|
| `hazelcast://clusters` | All clusters with status, version, edition, member count, capabilities |
| `hazelcast://{cluster}/cluster/info` | One cluster: the above plus its member list |
| `hazelcast://{cluster}/cluster/health` | Connection status, member count, latency |
| `hazelcast://{cluster}/structures/list` | Distributed objects with type and size |
| `hazelcast://{cluster}/map/{name}/info` | Template: entry count and local statistics of one map (honours the cluster's access rules) |
| `hazelcast://{cluster}/vector/{name}/info` | Template: whether VectorCollection is available on that cluster |

Prompts: `cache-lookup`, `data-exploration`, `vector-search`, plus custom prompts from `mcp.prompts`.

## Security model

**Read-only by default.** With no `access` configuration a cluster accepts no writes and no clear.
Writes are enabled per cluster with `operations.write: true`; `clear` additionally needs
`operations.clear: true`.

**SQL is limited to `SELECT` on a read-only cluster.** `sql_execute` accepts exactly one statement
that starts with `SELECT` (comments and whitespace are skipped; `INSERT`, `UPDATE`, `DELETE`,
`SINK INTO`, `CREATE …`, `DROP …`, `SHOW`, `EXPLAIN` and multi-statement input are refused before the
cluster is contacted). As a second line of defence the statement is sent with the expectation that it
produces rows, which makes the member itself refuse data-changing statements.

**Access rules per cluster.** Allowlist/denylist by structure type and name, per cluster. They apply to
all tools, including the vector tools, and to the map info resource.

**Secrets** come only from the environment or mounted files, are held in a type that prints
`[REDACTED]`, and are blanked out of error messages. Nothing the server logs or returns contains a
password or token; this is checked by a test that connects to a real member with Hazelcast's own
logging at DEBUG.

**Audit log.** Every tool call and resource read writes one line to the logger `hazelcast.mcp.audit`:

```
AUDIT tool=map_get cluster=core target=map:customers outcome=ok durationMs=3 session=… client=…
AUDIT tool=map_put cluster=core target=map:customers outcome=error durationMs=0 session=… client=…
AUDIT tool=sql_execute cluster=payments target=sql:SELECT outcome=ok durationMs=12 session=… client=…
AUDIT tool=map_size cluster=prod target=map:x outcome=rejected reason=unknown_cluster durationMs=0 …
```

`outcome` is `ok`, `error` (the tool ran and reported an error, which includes access denials) or
`rejected` (`unknown_cluster`, `cluster_unavailable`, `unsupported`, `invalid_cluster_argument`).
Records never contain keys, values, SQL text, query parameters or credentials; SQL is recorded by
statement type only. Structure names supplied by the caller are encoded so they cannot break or forge
a line. Route the logger to your audit sink in `logback.xml` if needed.

**HTTP endpoint.** The Streamable HTTP endpoint has **no authentication of its own**. It therefore

- binds to `127.0.0.1` by default; binding to another address has to be configured explicitly and is
  logged with a warning,
- must be protected by the network when exposed: a `NetworkPolicy` (an example is included), a
  service mesh, or an authenticating gateway in front of it,
- can validate `Origin`/`Host` headers with `mcp.server.http.allowedOrigins` / `allowedHosts`.

Remember that "read-only" still means the caller can read every structure the access rules allow.

**Logging.** Logs go to stderr (and, outside the container image, to `hazelcast-mcp-server.log`).
The container image logs to stderr only and needs no writable file system.

## Deploying on OpenShift

Example manifests are in [`deploy/openshift`](deploy/openshift):

| File | Purpose |
|---|---|
| `configmap.yaml` | `hazelcast-mcp.yaml` with two clusters, HTTP transport on `0.0.0.0:8080`, read-only access. No secrets |
| `secret.yaml` | **Example** Secret with one password per authenticated cluster. Create the real one out of band |
| `deployment.yaml` | One replica, restricted security context (non-root, arbitrary uid, read-only root file system, no capabilities), passwords injected from the Secret, TCP probes |
| `service.yaml` | ClusterIP service on port 8080 |
| `networkpolicy.yaml` | Ingress only from pods labelled `hazelcast-mcp-client: "true"` |

```bash
oc create secret generic hazelcast-mcp-credentials --from-literal=payments-password='…'
```

Edit `deploy/openshift/configmap.yaml` (clusters) and, if you mirror the image, `deployment.yaml`, then:

```bash
oc apply -k deploy/openshift
```

The MCP endpoint inside the cluster is `http://hazelcast-mcp-server.<namespace>.svc:8080/mcp`.

Notes:

- The image runs with any user id and a read-only root file system (restricted SCC).
- Probes are plain TCP checks on purpose: a Hazelcast outage must not restart the pod, because the
  server keeps serving the other clusters and reconnects by itself.
- MCP sessions are held in memory. Run one replica, or put session affinity in front of several.
- The server needs network access from the pod to the on-prem member addresses (port 5701 by default).
  The client connects to every member, so all member addresses must be routable from the pod.

## Build, test and CI

```bash
./mvnw verify
```

runs the unit tests and the integration tests; the latter need a running Docker daemon.
`./mvnw test` runs the unit tests only.

Integration tests use Testcontainers and start a Hazelcast **5.3.8** and a **5.7.0** member side by
side. Override the images with `-Dhazelcast.test.legacyImage=…` / `-Dhazelcast.test.currentImage=…`.

GitHub Actions ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs `./mvnw verify` on every
push and builds the container image. When the repository secret `DOCKER_PASSWORD` is set, the image is
pushed to Docker Hub as `chosenwar/hazelcast-mcp-server` (set the optional secret `DOCKER_USERNAME` to
push to another account).

## What was and was not verified

Verified by the automated tests in this repository (Community client 5.7.0, members 5.3.8 and 5.7.0
running at the same time; the 5.3 suites were additionally run once against 5.3.0):

- all Map tools and one round trip per tool family (Queue, List, Set, MultiMap, Topic, Ringbuffer,
  SQL mapping + query, `list_structures`) on both versions;
- routing by `cluster`, missing/unknown id errors, per-cluster access rules;
- capability detection from real member versions, capability errors, tool registration;
- server start with a cluster down, late start of a cluster, outage and recovery of a connection;
- read-only mode blocking every write tool and every non-`SELECT` statement, on real members;
- the SQL error when Jet is disabled; secrets absent from logs; audit records; the whole stack end to
  end over Streamable HTTP with the MCP SDK client.

Checked against the client jar's byte code and by live test rather than documentation
(docs.hazelcast.com was not reachable from the build environment): the Community client 5.5+ rejects
CP data structures on the client side; `VectorCollection` is absent from the Community jar; the
Community client refuses TLS; `Cluster.getClusterVersion()` is unsupported on a client.

**Not verified:** anything that needs Hazelcast Enterprise, that is the `enterprise` Maven profile,
cluster TLS, AtomicLong on 5.5+, VectorCollection, and Enterprise members in general. Member versions
between 5.3 and 5.7 (5.4, 5.5, 5.6) were not started in the tests.

## Changes from the upstream project

This fork is based on [bhmortim/Hazelcast-MCP](https://github.com/bhmortim/Hazelcast-MCP) by Brian Mortimore.
The following changes were made (Apache License 2.0, section 4(b)):

- **Removed** the financial demo (`demo/` package: demo data loader, live market/news feeds, Jet
  pipeline) together with the related Docker Compose service and documentation.
- **Renamed** the Maven `groupId` from `com.hazelcast` to `io.github.srdrcn` and the Java package from
  `com.hazelcast.mcp` to `io.github.srdrcn.hazelcast.mcp`, because this is not an official Hazelcast project.
- **Multi-cluster:** `hazelcast.clusters` configuration, a `cluster` argument on every tool, the
  `list_clusters` tool, cluster-scoped resource URIs (the former `hazelcast://cluster/info` etc. no
  longer exist).
- **Capabilities:** per-cluster capability detection from member version, edition and client jar;
  unsupported calls are rejected with an explanation and tools nobody can serve are not registered.
- **Client:** Hazelcast client 5.6.0 → 5.7.0; optional `enterprise` Maven profile.
- **Resilience:** lazy, independent, self-healing connections; `System.exit` removed; configurable
  connect timeout and retry interval.
- **Security:** read-only by default (was: writes enabled); SQL restricted to `SELECT` in read-only
  mode (the previous prefix check missed DDL, `SINK INTO` and comment-prefixed statements); `clear`
  requires `write`; secrets only from environment/files; audit logging; HTTP listener honours the
  configured host and defaults to loopback (was: all interfaces, host setting ignored).
- **Configuration loading:** invalid or missing configuration is fatal (was: silently replaced by
  defaults). Plain-text passwords in the YAML file are rejected.
- **Fixes:** `security.token` was parsed but never applied; the vector tools other than
  `vector_search` and the map info resource ignored the access rules; `VectorTools` referenced a
  non-existent API class; a disabled Jet engine produced a misleading SQL error; the integration
  tests did not run on current Docker versions.
- **Packaging:** non-root container image without file logging; OpenShift manifests; CI workflow;
  `LICENSE` and `NOTICE` files.

The behaviour of the individual data-structure tools is otherwise unchanged.

## License and attribution

Licensed under the [Apache License, Version 2.0](LICENSE).

Original work: "Hazelcast Client MCP Server", Copyright 2026 Brian Mortimore
([bhmortim/Hazelcast-MCP](https://github.com/bhmortim/Hazelcast-MCP)). Modifications in this fork are listed
above and in [NOTICE](NOTICE). Hazelcast is a trademark of Hazelcast, Inc.; this project is not affiliated
with or endorsed by Hazelcast, Inc.
