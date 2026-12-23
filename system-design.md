# System Design: 1 TB/Day Webhooks

**Author:** Abhinaya Angaitkar  
**Status:** Final proposed design for interview review — not a deployed or benchmarked implementation  
**Date:** 23 December 2026

## Executive summary

Accept 1 TB/day of authenticated webhooks, deduplicate sender retries and preserve events despite downstream failures. Ingestion and downstream delivery are independent.

Java/Spring Boot atomically commits identity, raw payload, processing state and outbox in CockroachDB before HTTP success. Native Changefeeds stream references to Kafka; leased workers use fencing, stable downstream idempotency keys and durable outcomes. Indexed retries and reconciliation recover unfinished work.

Guarantees: one logical acceptance per identity within the sender contract, at-least-once notifications, and effectively-once business effects **conditional on downstream idempotency or equivalent atomic uniqueness**. Correctness takes priority during partitions.

Design targets: peak 11,574 requests/s, p99 acknowledgement ≤200 ms, 99.95% ingestion availability and 72-hour downstream outage tolerance. Validation is pending.

## 1. Problem, scope and requirements

### 1.1 Explicit requirements

| ID | Interview requirement |
|---|---|
| R-01 | Receive 1 TB of incoming webhook data per day. |
| R-02 | Handle duplicate retries without processing the same logical event twice. |
| R-03 | Durably preserve events despite downstream crashes or unavailability. |

R-02 concerns one logical acceptance and no duplicate business effects, not one physical worker execution. Section 1.5 defines the external correctness contract.

### 1.2 Derived functional requirements

| ID | Capability |
|---|---|
| FR-01 | Expose an HTTP webhook ingestion endpoint. |
| FR-02 | Authenticate senders; validate integrity, freshness, size and schema. |
| FR-03 | Identify each logical event by a stable sender-scoped identity. |
| FR-04 | Atomically deduplicate concurrent deliveries; detect conflicting payloads. |
| FR-05 | Durably persist identity, payload, state and publication intent. |
| FR-06 | Return success only after confirmed durable acceptance. |
| FR-07 | Process events independently of HTTP requests. |
| FR-08 | Prevent duplicate business effects under the downstream idempotency contract. |
| FR-09 | Retry recoverable failures using bounded, controlled scheduling. |
| FR-10 | Isolate poison events and uncertain outcomes. |
| FR-11 | Recover unfinished work after service or worker crashes. |
| FR-12 | Expose operational metrics and event lifecycle tracking. |
| FR-13 | Apply admission control when safe capacity is unavailable. |
| FR-14 | Manage identity, payload, state and outbox retention safely. |
| FR-15 | Deliver each event to its configured downstream destination and track the outcome. |
| FR-16 | Support authorized recovery of isolated events (secondary capability). |

### 1.3 Scope

One region, three independent AZs, multiple authenticated senders, one logical downstream operation/destination per event. No global or per-entity ordering, fan-out, complex transformation, arbitrary completed-event replay, analytics platform or custom admin UI. Regional disaster recovery and entity ordering are future scope.

### 1.4 Non-functional targets

| ID | Target |
|---|---|
| NFR-01/02 | 1 TB/day incoming payloads; 5× average traffic peak for 15 minutes under assumed size distribution. |
| NFR-03 | Server-side acknowledgement p99 ≤ 200 ms for valid, admitted requests during supported normal workload; measure from entry to response, including body reception and durable commit. Measure client-observed latency separately. Bound failure-response time. |
| NFR-04 | 99.95% monthly request-based ingestion availability. Count correct new/duplicate successes in numerator; eligible offered requests in denominator, including internally rejected requests within contract. Exclude malformed/unauthorized/out-of-contract calls, not internal overload. |
| NFR-05 | RPO = 0 for acknowledged events against application/worker crash, single storage-node or single-AZ loss, with correctly placed durable replicas and quorum. |
| NFR-06 | Restore ingestion within five minutes for supported infrastructure failures; other healthy partitions should continue. |
| NFR-07 | Support 72 hours of complete downstream unavailability at the daily workload; finite capacity limits apply. |
| NFR-08 | Drain backlog in 24 hours while accepting new events, conditional on sustained downstream capacity of at least 8,334 successes/sec under the baseline. |
| NFR-09/10 | Atomic identity uniqueness and confirmed durability before ACK; reject affected writes if guarantees cannot be established. |
| NFR-11/12 | Independently scale ingestion and workers horizontally; single region, multiple AZs. |
| NFR-13 | Sender authentication, signed integrity/freshness, encryption and least privilege. |
| NFR-14 | Metrics, tracing, alerts and auditable recovery. |
| NFR-15 | Lifecycle-aware retention; do not silently expire unfinished work. |
| NFR-16 | Minimize cost subject to correctness and SLO targets. |

All numeric targets other than daily volume are assumptions. Normal processing latency and destination limits require agreement. 99.95% corresponds to 21.6 minutes per 30 days in time terms; the actual SLO is request-based.

### 1.5 External contracts

Senders must use a stable event ID scoped to an authenticated, non-reused sender identity, preserve the original event timestamp and body bytes across retries, and retry transient rejections with exponential backoff/jitter. Retry window: seven days from original event creation (proposed); original event age and future clock skew are bounded. Fresh delivery timestamps/signatures are expected on each retry. Event ID reuse for a different event is prohibited. If a sender cannot meet these requirements, integration-specific identity and replay semantics are needed.

Downstream services must atomically associate a stable idempotency key with the business effect and return the original outcome on a matching retry, or offer equivalent atomic business uniqueness. Their key retention must cover **all internal retries, recovery and authorized replay**, not merely the seven-day sender retry window. A non-idempotent destination may be onboarded only with an explicit degraded contract: ambiguous outcomes go to reconciliation instead of automatic retry.

## 2. Workload and capacity estimates

All units are decimal (1 KB = 1,000 bytes; 1 TB = 10^12 bytes). One event per request, equal mean unique/duplicate payload sizes and a fixed daily volume accounting for the peak. Retries during failures can raise offered traffic above this baseline.

| Parameter | Assumption |
|---|---:|
| Incoming volume including duplicate deliveries | 1 TB/day |
| Mean payload | 5 KB |
| Maximum body | 1 MB (provisional) |
| Duplicate share of requests | 10% |
| Peak multiplier and duration | 5× for 15 min |
| Successful payload retention | 7 days after completion |
| Minimum identity/state retention | 8 days after acceptance, extended as needed |
| Outage reserve | 72 hours |
| Kafka reference size / retention | 200 bytes / 7 days (provisional) |
| Downstream retry failure probability | 5% illustrative independent attempts outside correlated outages |
| Additional throughput capacity | 20% above modeled workload |
| Replication | Three copies across independent AZs |
| Disk free reserve | 20% of provisioned capacity |

### 2.1 Ingestion

- Total deliveries: 10^12 / 5,000 = **200,000,000/day**.
- Unique events: 200M × 0.9 = **180M/day**; duplicate deliveries = 20M/day.
- Unique payload: 900 GB/day; repeated payload traffic: 100 GB/day.
- Mean incoming rate: 200M / 86,400 = 2,314.81/sec; peak = 11,574.07/sec. Unique mean = 2,083.33/sec; peak = 10,416.67/sec.
- External payload bandwidth: 11.57 MB/s average, 57.87 MB/s peak (92.59 and 462.96 Mbps). Unique payload writes peak at 52.08 MB/s. Headers, TLS, responses and internal traffic are extra.
- Three-zone application capacity target: ceil(11,574.07 × 1.20 / 2) = 6,945 req/s per AZ; three zones = 20,835 req/s total. This is provisioned throughput rather than normal demand; DB, network and load balancer must also survive the failure.

Sensitivity: at 1 KB mean payload the same volume yields 1B requests/day, ~57,870 peak RPS and 5× identities. If 1 TB is unique data, offered volume at 10% duplicates is 1.111 TB/day. Extra retries on top of unchanged unique traffic raise volume; limit request rate, bytes/sec and concurrency independently.

### 2.2 Processing and recovery

At mean arrival rate, 72 hours without successful processing accumulates 540M events / 2.7 TB of unique payloads, excluding any preexisting pending work.

To clear in 24 hours with new work arriving: (540M + 180M) / 86,400 = 8,333.33 successes/sec. Net backlog reduction = 6,250/sec. With a 5% independent attempt failure assumption, 8,333.33 / 0.95 = 8,771.93 attempts/sec. Add 20% throughput capacity: 10,526.32, rounded up to 10,527 attempts/sec. Correlated outages are handled by circuit breakers, not the independent retry model.

If destination capacity is 5,000 **successful** operations/sec, net drain = 2,916.67/sec, so recovery takes 51.43 hours. If 5,000 is attempts/sec at 95% success, recovery is 56.25 hours. If success rate <= arrival rate, the backlog never clears. Therefore recovery is explicitly conditional; do not claim that more workers alone fix downstream capacity.

At 200 ms mean attempt duration, Little’s Law gives 10,527 × 0.2 ≈ 2,106 in-flight attempts. At 100 in-flight per pod, 22 healthy worker pods are needed; 11 per AZ / 33 total leaves 22 after one AZ failure. Validate real latency, connections, CPU and memory; this is illustrative, not a fixed deployment count.

### 2.3 Storage capacity

The conservative storage envelope includes retained processed payloads, unfinished work, identity/state records, outbox publication outages and one full-backlog republication allowance.

| Component | Calculation | Logical TB |
|---|---|---:|
| Successful payload reserve | 0.9 TB/day × 7 | 6.3000 |
| Unfinished payload reserve | 0.9 × 3 | 2.7000 |
| Identity records | 180M/day × (8 + 3) × 100 B | 0.1980 |
| Processing state | 180M/day × (8 + 3) × 200 B | 0.3960 |
| Outbox normal + publication outage | 180M/day × 200 B × (1 + 3) = 144 GB | 0.1440 |
| Outbox ordinary extra publications | 10% of 144 GB | 0.0144 |
| Outbox one explicit full-backlog republication allowance | 540M × 200 B | 0.1080 |
| **DB total logical** | | **9.8604** |

Identity/state: 1.98B records including reserve, 1.44B at eight days. Metadata sizes (100 B and 200 B) are incremental planning assumptions; long IDs, route references, indexes, MVCC and CDC history require measurement. The payload reserve assumes a small normal backlog and isolated-event population; it is conservatively 9 TB, not necessarily actual occupancy.

DB replicated bytes = 9.8604 × 3 = 29.5812 TB. Assume 30% overhead and 80% maximum utilization: 29.5812 × 1.30 / 0.80 = **48.06945 TB ≈ 48.07 TB**.

Kafka base daily references = 36 GB/day; seven days = 252 GB. Add 10% ordinary extra publications (25.2 GB) plus a full 540M-event republication (108 GB): 385.2 GB logical. With RF3, 20% record overhead, 80% utilization: 385.2 × 3 × 1.20 / 0.80 = **1,733.4 GB ≈ 1.73 TB**.

**Total provisional primary storage envelope ≈ 49.80 TB**, excluding backups, monitoring, replica rebuild space and indefinite failed-event accumulation. A repeated replay or extended outage can exceed this allowance; validate actual row/message sizes and overhead.

Deduplication comparison: 30 days at 100 B/event = 540 GB; 8 days = 144 GB; savings = 396 GB (73.3%), or 1.188 TB with three copies before overhead.

### 2.4 Mixed database workload (logical row operations, NOT transactions or disk IOPS)

| Stress-path operation | Approx. ops/sec |
|---|---:|
| Peak identity insertion/duplicate resolution | 11,574 |
| Three additional records for peak unique events (payload, state, outbox) | 31,250 |
| Recovery claim + payload read + durable dispatch reservation + outcome (4 × 8,771.93/sec) | 35,088 |
| Four normal cleanup deletions per unique event averaged over day | 8,333 |
| Concurrent recovery reissue: 6,250/s deferred backlog + ~439/s internal retry notifications; 2 mutations each (state + outbox) | 13,377 |
| **Mixed stress subtotal** | **~99,622** |
| With 20% additional throughput capacity (unrounded inputs) | **~119,547 logical ops/sec** |

Model: one claim and dispatch reservation per attempt. Extra no-dispatch claims, duplicate/stale reads, config lookup, due queries, heartbeat, foreign keys, extra cleanup, CDC re-scans, transaction retries, indexes and replica maintenance are excluded. Parking also incurs state changes. Kafka peak: ~10,417 new refs/s or ~17,106/s with recovery reissue and retries, before duplicates/control messages; throttle and benchmark catch-up.

Network stress subtotal: ingress 57.87 + DB replication 104.17 + downstream 43.86 = 205.90 MB/s across distinct paths; add payload reads 43.86 MB/s, Kafka publication up to 3.42 MB/s (17,106 × 200 B) before replication, fetch traffic, metadata, protocol and rebuild traffic. Measure network paths and inter-AZ cost separately.

### 2.5 Database capacity under single-AZ loss

RF3 protects quorum only with correct placement. Load-test peak ingestion plus mixed recovery with a complete AZ offline, targeting ~119,547 logical ops/sec including headroom after failover. Verify per-range placement/quorum, leaseholder redistribution, CPU, memory, disk IOPS/throughput, pools, transaction retries, CDC lag, network and per-store space. Confirm RPO = 0 for acknowledged events and RTO ≤5 minutes; measure failover latency/SLO impact and verify normal p99 ≤200 ms after stabilization. Do not assume balanced AZ throughput.

48.07 TB covers healthy-cluster capacity, not repair/re-replication or skew reserve. Validate these separately. Expand capacity or throttle/admit conservatively if the surviving cluster cannot meet demand; never weaken durability. Eligible rejections count against availability.

## 3. Logical architecture and technology selection

```mermaid
flowchart TD
    S[External webhook senders] --> L[Regional load balancer / WAF]
    L --> I[Stateless Java Spring Boot ingestion]
    I -->|Atomic acceptance transaction| D[(CockroachDB: identity, payload, state, outbox)]
    I -.->|202 or 200 only after confirmation| S
    D -->|Committed outbox rows| C[Native CockroachDB Changefeed]
    C --> K[Apache Kafka: event references]
    K --> W[Spring Boot processing workers]
    W <-->|Claim, fetch, durable outcome| D
    W -->|Stable operation idempotency key| T[External downstream APIs]
    R[Retry / lease recovery / reconciliation / cleanup] <-->|Indexed discovery and atomic transitions| D
    O[Prometheus / Grafana / OpenTelemetry] -.-> I
    O -.-> D
    O -.-> C
    O -.-> K
    O -.-> W
    O -.-> R
```

Deploy application services, CockroachDB replicas and Kafka replicas across three AZs; downstream APIs are outside the system's durable acceptance boundary. Kafka is a notification transport; CockroachDB is the source of truth for all accepted events and their unfinished work.

| Component | Decision and trade-off |
|---|---|
| Ingestion/workers | Java + Spring Boot (MVC, Spring Security, Spring JDBC, HikariCP, Spring for Apache Kafka). Separate processes and resource pools; explicit transaction retries and bounded concurrency. |
| Database | CockroachDB distributed SQL; serializable transactions, atomic uniqueness, range placement/scaling. Costs: quorum latency, transaction retry, storage and operational cost. |
| Broker | Apache Kafka (KRaft, managed or self-hosted to be evaluated): partitioned transport, replay and worker scaling. Additional storage/operations. |
| CDC | Native CockroachDB Changefeeds from outbox only; no mandatory Debezium connector. |
| Scheduling | Spring Boot services with DB indexes and atomic state transitions; no separate lock/cache infrastructure. |
| Deployment | Docker/Kubernetes candidate (or managed container platform); provider/edition/version and actual sizing not yet determined. |
| Observability | Micrometer, Prometheus, Grafana, OpenTelemetry; structured redacted logging. |
| Secrets | Managed secrets store; TLS; separate scoped service identities. |

### Alternatives and rationale

- **ACK before persistence / synchronous processing:** rejected due to acknowledged loss / downstream coupling.
- **DB-only polling:** simpler, but discovery and coordination add DB pressure. Kafka reduces direct worker discovery queries; indexed recovery and payload reads remain.
- **Broker-only:** producer dedup does not ensure sender-scoped acceptance; another authoritative store would require coordination.
- **PostgreSQL:** replicas scale reads; manual sharding scales writes but complicates routing, rebalancing, failover and CDC. Citus is viable with distribution-aware colocation. CockroachDB avoids application-level routing; compare mixed-load performance and cost.
- **Full payload Kafka:** references reduce 5 KB to 200 B (96% before overhead) but add reads. Full payload is a fallback if reads are prohibitive.
- **Object storage:** lower byte cost but ~5.4B unique PUTs/month plus GETs and dual-write recovery. If adopted, confirm immutable object durability before atomic identity/reference/outbox commit; clean only unreferenced objects. Batching adds latency/retrieval complexity.
- **Polling vs CDC:** 500/batch needs ~21 full batches/s at new peak, plus claims/updates. Native CDC reduces polling at the cost of checkpoint/history complexity; polling is a fallback.
- **CAP:** authoritative acceptance favors consistency during partitions; 503 is failed acceptance. Durability is independently required. Healthy ranges may continue; reporting can be eventually consistent.

## 4. API contract and atomic acceptance

`POST /api/v1/webhooks` — one event per request, application/json, maximum 1,000,000 body bytes (provisional). The server maps external sender ID to the registered internal UUID; route/destination comes from trusted configuration.

Example headers (values illustrative):

```http
X-Sender-Id: SENDER-01
X-Event-Id: EVT-101
X-Event-Created-At: 1797991000
X-Webhook-Timestamp: 1797991200
X-Key-Id: key-v1
X-Webhook-Signature: sha256=<signature>
Content-Type: application/json
```

```json
{"eventType":"PRODUCTION_ORDER_CREATED","productionOrderNumber":"PO-1001","quantity":100}
```

Use HMAC-SHA256 with a per-sender secret and constant-time comparison. Sign protocol/version, sender/event IDs, original/delivery timestamps, key ID, content type and exact body using unambiguous length-prefixed encoding. Enforce fresh delivery time (±5 minutes initially) and original event age (seven days plus agreed skew below one day); reject excessive future timestamps. Use TLS and reject unsupported content encodings or enforce decompressed-size bounds.

| HTTP | Meaning / action |
|---|---|
| 202 | New event durably accepted; stop retrying. |
| 200 | Previously durably accepted matching identity and immutable envelope; stop retrying. |
| 400 | Missing/invalid fields, unsupported event age or structure; correct or investigate, no automatic retry. |
| 401/403 | Authentication/authorization error. |
| 409 | Identity exists with conflicting immutable metadata/body; investigate. |
| 413/415 | Size/content type unsupported. |
| 429 | Sender-specific limit; honor Retry-After and backoff. |
| 503 | System overload or cannot confirm authoritative acceptance; retry same identity with fresh delivery timestamp/signature. |

Example success: `{"eventId":"EVT-101","status":"ACCEPTED","duplicate":false}`. A successful response does not assert downstream processing completed.

### Acceptance transaction

Authenticate and validate the delivery envelope, bounded body and original event age. Hash exact raw body bytes with SHA-256. In a serializable transaction:

1. Resolve the authoritative identity (sender_id, event_id). Existing identities are checked against the original sender-supplied immutable fields (body fingerprint, original event time and content type), not against current server-side routing configuration. Fresh delivery timestamp, signature and key ID are not part of the duplicate fingerprint.
2. For a matching existing identity, return 200 after confirming durable acceptance. For changed immutable sender fields, return 409. Do not create an outbox record or rewrite the accepted route.
3. For a new identity, validate the applicable business schema and resolve the authorized destination, operation and route/configuration version. Snapshot this logical destination/operation and stable idempotency-key scope. Conditionally insert the composite identity (`ON CONFLICT DO NOTHING RETURNING ...`) together with payload, processing state (PENDING, generation 1) and initial outbox record in the **same transaction**. If another transaction won the insert, resolve the committed identity using step 2, retrying the transaction if required.
4. Confirm durable commit before returning 202. If any new-event write fails, roll back.

**Configuration changes:** If EVT-101 was accepted for A and routing later points to B, a matching, currently authenticated/authorized retry still receives 200; unfinished work uses A and the original operation key. New events use current schema/routing. Retain the authorized route/version for unfinished events; rotate credentials independently. If the pinned route is unavailable or unauthorized, isolate rather than silently reroute. If new-event routing/validation fails during a concurrent acceptance, recheck the authoritative identity before rejecting; transient configuration unavailability returns 503.

Bound retries for SQLSTATE 40001 serialization errors. On ambiguous commit (e.g., 40003 or connection loss), use authoritative lookup or idempotent retry with the same identity; if unresolved by deadline, return 503. Never execute external side effects inside a retried DB transaction.

```mermaid
sequenceDiagram
    participant S as Sender
    participant A as Ingestion API
    participant D as CockroachDB
    participant C as Changefeed
    participant K as Kafka
    participant W as Worker
    participant T as Downstream API
    S->>A: POST signed event
    A->>A: Authenticate and validate
    A->>D: Atomic identity + payload + state + outbox
    D-->>A: Durable commit confirmed
    A-->>S: 202 Accepted
    D-->>C: Committed publication intent
    C->>K: Publish reference (may repeat)
    K->>W: Deliver notification
    W->>D: Conditional claim and fetch payload
    D-->>W: Lease and fencing token
    W->>T: Call with stable idempotency key
    T-->>W: Outcome
    W->>D: Conditionally persist outcome
    D-->>W: Commit confirmed
    W->>K: Commit contiguous safe offset
```

CDC can start immediately after DB commit, independently of sender ACK receipt. The sequence abstracts the durable pre-call dispatch reservation, detailed in Section 5.

## 5. Authoritative data model and indexes

Logical schema (not executed DDL): composite identity PK/FK; acceptance UUID and generation distinguish stale notifications. Validate exact types, constraints and indexes in the selected database release.

| Table | Key / main fields |
|---|---|
| event_identity | PK (sender_id UUID, event_id VARCHAR(128)); acceptance_id UUID, payload_hash BYTES, original_event_at, accepted_at, dedup_not_before, content_type, destination_id, route_version, operation_type, cleanup_bucket |
| event_payload | PK/FK (sender_id,event_id); raw_payload BYTES NOT NULL, payload_size (validated byte length 1..1,000,000) |
| event_processing_state | PK/FK (sender_id,event_id); status, dispatch_generation BIGINT, worker_id, fencing_token BIGINT, claim_count, downstream_attempt_count, last_dispatch_fence, last_attempt_at, lease_expires_at, last_heartbeat_at, next_retry_at, reconcile_at, completed_at, last_error_code, scheduler_bucket, updated_at |
| webhook_outbox | PK outbox_id UUID; FK (sender_id,event_id); acceptance_id, event_key, generation, publication_reason INITIAL/RETRY/RECOVERY, created_at, cleanup_bucket; immutable records |
| sender/destination registry (control plane) | Authenticated sender UUID/keys in secret store, versioned destination mapping, integration capabilities, rate limits, durable/shared circuit-breaker state |

Raw bytes preserve the original request/fingerprint. Separate immutable payloads from mutable state to reduce write amplification. Use trusted routing configuration and scoped access.

Physical design: sequential IDs may create hotspots. Use supported hash-sharded composite indexes or an enforced deterministic hash prefix preserving composite uniqueness. Benchmark range distribution, warm-up, hot senders and keys; identical keys do not eliminate cross-table transaction coordination.

Use bucketed partial indexes (64 buckets as an initial testing value; stable deterministic hash of sender + event identity):
- `(scheduler_bucket, next_retry_at)` WHERE status = 'RETRY_SCHEDULED'.
- `(scheduler_bucket, lease_expires_at)` WHERE status = 'PROCESSING'.
- `(scheduler_bucket, reconcile_at)` WHERE status = 'PENDING' — crucial to recover missing/expired notifications and bound repeated redrive.
- `(scheduler_bucket, completed_at)` WHERE status = 'COMPLETED'; remove payload only once, track a cleanup marker or use existence checks to avoid repeatedly scanning deleted payloads.
- `(cleanup_bucket, dedup_not_before)` on identity; move/reschedule cleanup eligibility if dependencies remain, rather than scan the same ineligible prefix indefinitely.
- `(cleanup_bucket, created_at)` on outbox for candidate discovery only; timestamp is not proof of commit or publication.
- Include destination-aware scheduling indexes if needed by measured access patterns; avoid indexing every column and adding redundant unique indexes.

### State machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: atomic acceptance
    PENDING --> PROCESSING: acquire lease and fencing token
    PENDING --> RETRY_SCHEDULED: destination open, defer
    PROCESSING --> COMPLETED: confirmed success
    PROCESSING --> RETRY_SCHEDULED: safe retry or expired lease with safe contract
    PROCESSING --> FAILED_PERMANENT: permanent / exhausted individual failure
    PROCESSING --> RECONCILIATION_REQUIRED: unsafe ambiguous outcome
    RETRY_SCHEDULED --> PENDING: due; new generation + outbox
    RECONCILIATION_REQUIRED --> COMPLETED: verified success
    RECONCILIATION_REQUIRED --> RETRY_SCHEDULED: verified safe authorized retry
    FAILED_PERMANENT --> RETRY_SCHEDULED: authorized safe recovery
```

### Worker coordination and safety

- Match event identity, acceptance_id and current dispatch_generation on every claim. Conditionally claim only eligible PENDING records. Check destination circuit before external dispatch; when open park work without consuming a downstream attempt.
- Claim atomically: set PROCESSING, assign worker UUID, increment fencing_token and claim_count, and record lease deadline. Read immutable payload and pinned destination/route. Candidate lease 30 s, heartbeats every 10 s for long-running work, bounded API timeouts; tune from latency data.
- **Separate claims from downstream attempts.** After validation and circuit/rate-limit permission, reserve dispatch in a short transaction conditioned on owner, fence, PROCESSING, unexpired lease and last_dispatch_fence unequal to this fence (or NULL). Increment downstream_attempt_count, set last_dispatch_fence and last_attempt_at; confirm commit before sending. One call per lease; disable hidden HTTP retries. This counter measures durable reservations, including crashes after reservation but before send; it controls retry budget, not claim_count. A claim lost before reservation, duplicate or circuit-open deferral consumes no downstream attempt. Record actual HTTP attempts/outcomes separately.
- Use DB time and stable owner/fence/status/lease conditions for renewals, completion, retry and release. Expired leases cannot be revived; stale workers stop dispatching/updating upon detecting loss, but in-flight external calls cannot be undone.
- On lease expiry, no reservation under that fence means no call was authorized: recover without charging an attempt. A reservation means the effect may have occurred; apply the downstream contract or isolate as RECONCILIATION_REQUIRED. Old workers cannot reserve under an expired fence.
- Fencing tokens survive restarts; they protect DB state, not an external API that ignores fences. Idempotency is still necessary.
- Keep the operation key pinned to accepted identity/destination/operation across claims, retries and configuration changes (Section 1.5). Resolve uncertain reservation commits authoritatively before sending; never call downstream inside a retried DB transaction.
- Without idempotency, isolate ambiguous outcomes and reconcile. A preflight GET is insufficient because a prior request may still be in flight; retry only with proof of no effect and no in-flight ambiguous operation.

### Notification generations

Generation 1 starts at acceptance. A due retry advances dispatch_generation atomically with PENDING and its outbox record. Missing-notification reconciliation instead **keeps the current generation**, using a new publication ID. Either original or reissued reference can win the atomic claim; stale generations, wrong acceptance UUIDs and terminal states cannot claim. Fences change on ownership acquisition, not publication.

## 6. Kafka and Changefeed publication

Use the CockroachDB native Kafka Changefeed on the outbox table only. The reference contains sender ID, event ID, acceptance UUID, dispatch generation and publication ID; optionally event type/reason. 200 B is a sizing assumption, including key/value; real JSON and envelope overhead may exceed it. No raw business payload is carried.

- Configure a durable TLS Changefeed and all-ISR sink acknowledgements. Prefer unambiguous composite event identity as key; verify key_column and required options (including unordered) for the release. Fall back to native primary-key routing if unsupported; correctness is independent of affinity.
- Consume actual work records, ignore tombstones and resolved timestamps; handle snapshot/backfill duplicates idempotently. Partitioning does not deduplicate or guarantee end-to-end ordering.
- Kafka configuration: RF3 across AZs, min.insync.replicas=2, acks=all, unclean leader election disabled, delete retention seven days, no auto offset commits. Under supported single-replica failure, remaining in-sync replicas can accept messages; if insufficient ISR, publishing fails safely. Select versions/edition and rack placement, internal offset topic replication and KRaft controller quorum appropriately.
- Benchmark 96 partitions: ~109 new refs/s/partition or ~178 with recovery reissue. At 100 ms mean handling time, sequential consumers across 96 partitions support only ~960/s; use bounded concurrency.
- Poll Kafka using the owning consumer thread; dispatch bounded work to worker executors, pause partitions on pressure, continue required polling/heartbeats, and handle rebalances by stopping dispatch and avoiding commits for revoked partitions. Commit the next offset after the contiguous range of safely handled delivered messages, not after any later message finishes. Kafka offsets may contain gaps for non-delivered records; use delivered record order and position, not a simplistic numeric counter that waits for nonexistent offsets.

### When an offset is safe

| Notification outcome | Action |
|---|---|
| Durable completed outcome | Mark safe and advance contiguous eligible offset. |
| Durable retry schedule, permanent isolation or reconciliation state | Mark safe: the DB owns further work. |
| Duplicate for completed event or stale generation | Mark safe after authoritative verification. |
| Event actively leased elsewhere | May mark safe only after confirming durable lease recovery/index exists; otherwise defer. |
| DB unavailable, claim/outcome uncertain, missing payload for unfinished event | Do not commit unhandled work; pause affected work, alert and recover. |
| Notification for a removed identity | Confirm authoritatively that lookup succeeded and no unresolved event could have been removed under lifecycle invariants; discard stale notification. Unexpected absence is an integrity incident; never fabricate a new event from a reference. |

A consumer may crash after persisting an outcome but before commit, causing redelivery, which must be harmless. Kafka transactions alone cannot atomically commit an external HTTP business effect with database state and therefore do not eliminate downstream idempotency.

### CDC crash and cleanup

Retain outbox during Kafka outages. Resume from checkpoint; duplicate publication is expected. Lag or protected history can increase disk usage; monitor high-water, GC, disk and job errors. Pause semantics depend on version/options.

Clean only immutable records whose **actual committed version** is covered by the confirmed CDC high-water frontier, after operational retention. Application-created_at is not commit evidence. Proposed: discover records from a consistent historical snapshot at/before the frontier; delete conditionally in batches. Validate MVCC/frontier and historical-read availability. If unverified, retain until durable publication evidence or terminal state plus tested reconciliation establishes safety; never rely on unconditional TTL.

If CDC history is unavailable, bootstrap retained outbox and reconcile indexed pending state; throttle publication and dispatch.

## 7. Retry scheduling, fairness and lifecycle retention

- Retry scheduler scans due-time bucketed partial indexes and performs the atomic retry transition described in Section 5, using bounded batches.
- Use exponential backoff (illustrative base 5 s, max 900 s) with jitter, respecting destination Retry-After and budgets. HTTP 429/503 can only be retried automatically if the downstream contract guarantees safety (response alone is not proof of no side effect); ambiguous 5xx/timeouts follow idempotency rules. Distinguish permanent data errors from destination-wide failures.
- Share circuit-breaker state and limit probes. When open, durably park notifications without business calls, or pause an isolated destination lane; do not block healthy destinations in shared partitions. Suppress retry republication and unnecessary payload reads. Otherwise 540M events retrying every 900 s could demand 600,000 attempts/sec.
- Rate-control by destination and reserve live/backlog capacity. Example at 5,000 successes/s: reserve 2,750 for old and 2,250 for live, reclaim unused capacity. Age-aware fairness is best-effort; strict freshness may require separate lanes/CDC filters. Persist deferral before committing offsets.
- Scan aged PENDING and expired leases. Reissue PENDING only for suspected delivery gaps (expiry, lost CDC progress, overdue beyond lag-aware grace). If CDC/Kafka is down or healthy lag explains delay, defer; use cooldowns, rate budgets and alerts. Atomically match PENDING, acceptance UUID, generation and due reconcile_at, advance the deadline and insert an immutable outbox row with **same generation**, new publication ID. This CAS prevents competing scans from repeating the same due intent. Missing unfinished payload is an integrity incident.
- Retain completed payload seven days after completion; keep identity/state at least eight days after acceptance and while payload, outbox, unfinished work or authorized recovery depends on them. Check dependencies and terminal status in bounded cleanup; failed or uncertain events require authorized disposition.
- Outbox sizing reserves 24h normal history; cleanup follows Section 6. Kafka retention is seven days; stale notification handling follows Section 5.
- Admission thresholds: 70% warn, 80% expand, 85% restrict, 90% reject when safe capacity cannot be assured. Evaluate cluster/per-store space, time-to-full, maintenance and repair reserve. Protect processing/cleanup/replication writes; never delete unfinished work. 503 for system constraints, 429 for sender quota; confirm matching duplicate before 200. Unaccepted events depend on sender retry.

## 8. Failure matrix and correctness invariants

| Failure | Required behavior |
|---|---|
| API crashes before commit | No ACK; sender retries. |
| Commit succeeds but response lost | Durable identity and intent remain; retry gets 200. |
| Simultaneous duplicate requests | Atomic unique identity, one logical record, matching duplicates acknowledged. |
| Same key, changed sender-supplied immutable envelope | 409, no mutation. |
| Matching duplicate after destination configuration changes | 200 if authenticated and within contract; original route and operation key unchanged. |
| Commit ambiguous or DB partitioned | Confirm authoritative outcome where possible; otherwise 503. |
| DB node or one AZ fails | Correctly placed durable quorum; healthy authorities continue; no acknowledged loss in model. |
| Kafka fails | DB acceptance continues while capacity permits; intent retained until publication. |
| CDC repeats or loses progress | At-least-once; re-scan retained outbox and reconcile state safely. |
| Worker crashes or becomes stale | Lease expires; stale fences rejected; reserved dispatches follow ambiguity policy, pre-reservation crashes do not consume downstream retry budget. |
| Downstream effect succeeds, response lost | Repeat same key only under safe contract; else isolate. |
| DB unavailable, Kafka healthy | No new claims or unsafe side effects; halt affected new attempts, do not commit unresolved offsets. Already in-flight external calls may finish, and must be reconciled or safely retried after recovery. |
| Destination outage/slow recovery | Shared circuit breaker, durable parking, rate-controlled reissue; conditional recovery target. |
| Consumer rebalances, offsets lost or records expired | Replay safely; reconcile all unfinished states. |
| Storage near full | Backpressure, expansion and reserve protected write capacity; no unfinished deletion. |
| Full region loss, operator deletion or corruption | Outside RPO-zero failure model; restore from separately protected backups, with tested reconciliation before resuming external delivery. |

Core invariants:
1. Every successful new acceptance corresponds to a durable transaction containing identity, raw payload, initial processing state and initial publication intent.
2. One authoritative identity exists per sender/event within the contract; duplicates never create new work records.
3. Every unfinished accepted event has a durable payload and discoverable state (including permanent isolation/reconciliation). Offset commits never destroy its only recovery path.
4. Worker mutations and dispatch reservations require current lease and fence. Reconciliation preserves a PENDING generation; only a lifecycle retry advances it. Routing and operation key remain pinned to acceptance.
5. The downstream business effect happens at most once only under the declared idempotency contract. Multiple attempts and notifications are expected.
6. Data is deleted only when lifecycle dependencies and correctness windows permit it.

Encrypted independent backups, restricted deletion and tested restores protect beyond replica failures. Frequency, regional location, backup RPO/RTO and cost are deployment decisions. Restores may roll back completion markers but not downstream effects: pause dispatch, reconcile and retain original keys before resuming.

## 9. Security and monitoring

### Security

- TLS externally and internally; encrypted DB, Kafka and backups. HMAC sender-specific keys, constant-time comparison, key rotation with overlap and access to secrets only where required. Delivery timestamp alone does not bound the event retry horizon: original signed time and immutable identity do.
- Rate-limit unauthenticated IP traffic, authenticated sender requests and bytes, concurrent transactions and per-destination attempts; protect expensive validation and memory via bounded parsing/body reads. Use edge WAF/DDoS protection and private service networks.
- Sender isolation, least-privilege scoped DB accounts, Kafka TLS/ACLs, controlled egress to configured downstream endpoints (never arbitrary URLs supplied by event bodies), and authenticated administrative recovery with audit logs.
- Never log raw payload by default, secrets, signatures or credentials. Apply retention and access policies for sensitive identifiers. Use separately authorized event inspection and redaction.

### Observability and SLOs

| Signal | Initial alert / objective |
|---|---|
| Eligible ingestion success and latency | 99.95% request-based monthly SLO; p99 ≤200 ms; monitor multi-window error-budget burn and latency. |
| Accepted/duplicate/conflict and offered traffic | RPS, bytes/sec, status codes, duplicate rates; per bounded sender class. |
| CockroachDB | Unavailable ranges/quorum immediate critical; p99 TX latency, retry rate, locks, hotspots, utilization and node health. |
| CDC | High-water lag, job failure, protected history and outbox age; lag above ~60s sustained initially warning. |
| Kafka | Consumer lag/age by partition, ISR deficits, leader changes, disk, publication rate. |
| Workers | Claims/sec, dispatch reservations/sec, actual HTTP attempts/sec, successful effects/sec, failures, fence rejections, lease expiration, queue concurrency and downstream latency. |
| Retry/reconciliation | Due/overdue retry count, aged pending, isolated/ambiguous work and redrive rate. |
| Backlog | Count AND oldest unfinished age per destination; estimate drain time; alert when recovery projected beyond 24h. |
| Capacity/retention | Per-store disk utilization, time-to-full, cleanup lag, outbox growth, replica rebuilding; 80% high / 90% critical initially. |

Use incremental/bounded DB summaries, sampled traces and redacted logs; avoid event IDs or unbounded sender IDs as metric labels. Calibrate thresholds. A 30-day month with 6B eligible requests permits ~3M unsuccessful outcomes at 99.95%, not per incident.

## 10. Cost, validation and remaining risks

Cost depends on region, edition, compute, IOPS and licensing. Measure cost per million deliveries/unique events and per TB; include replicated disks, DB CPU/IO, brokers, inter-AZ network, compute, backups, security and observability. Evaluate sharded PostgreSQL/object storage if benchmarks justify; reserve separate repair space.

### Validation plan

| Test | Acceptance evidence |
|---|---|
| Concurrent same-key requests and routing change | One accepted event and initial outbox; matching duplicate 200 even after route mapping changes; conflicting body 409; unfinished event still uses pinned route/key. |
| Crash injection before/after commit and ACK | No acknowledged event lost; retries resolve safely. |
| Mixed workload | 11,574 incoming req/s at 5 KB avg + recovery attempts + cleanup/CDC/reissue; p99 ≤200 ms in supported normal conditions, with no sustained growing backlog. Include large payloads, skew, sender retry storms, hot keys, CDC lag and transaction retries. |
| Realistic storage | Seed representative multi-billion identities/state or equivalent partition granularity/cardinality and retained bytes; measure index/MVCC amplification, compaction and time-to-full. |
| Single AZ outage under peak + recovery | Remove an entire AZ. Verify quorum/placement, Kafka ISR and surviving database mixed workload/headroom, per-store disk/repair reserve, resource saturation and latency per Section 2.5. No acknowledged loss; restore ingestion within 5 min; account for SLO failures. |
| 72-hour downstream outage + recovery | No accepted data removed; no retry storm; backlog clears by 24h only with sufficient destination capacity. |
| Kafka/CDC outage and retention gap | No missing pending work; same-generation reissue does not invalidate queued messages; conditional deadlines prevent duplicate scheduling; measure publication rate and protected history. |
| Worker timeout/lease theft | Stale token rejected; pre-reservation claim loss does not charge downstream budget; reservation is durable before call; same-key effect once under contract; unsafe outcomes isolated. |
| Offset gap/rebalance | Never commit beyond earlier unhandled delivered records; duplicates do not repeat business effects. |
| Retention/identity boundary | Late valid retries recognized, old invalid event rejected, unfinished retained, stale messages cannot claim deleted/recreated identity. |
| Security and admission | Invalid signature, altered signed identity, stale time, oversized body, per-sender overload and storage pressure return correct errors. |
| Backup/restore | Restore, verify event consistency and reconcile downstream before restarting processing. |

Validation gates: mixed DB performance/cost and row sizes, CDC version/cleanup proof, serialized Kafka size, downstream capacity/idempotency, fairness, normal processing latency, backup/DR and transient repair capacity.

## 11. Architectural decision log

| ADR | Final design decision and rationale |
|---|---|
| 001 | Persist before ACK; async processing prevents acknowledged loss and decouples downstream. |
| 002 | Atomic sender-scoped identity enforcement with payload persistence; eliminates check-then-act race. |
| 003 | Reject affected acceptance if consistency or durability unconfirmed; healthy authorities continue. |
| 004 | Hybrid DB + transactional outbox + broker; avoid unrecoverable dual write. |
| 005 | Reference messages to reduce broker data; accept indexed DB reads. |
| 006 | Native Changefeed, with retained outbox and reconciliation; polling fallback. |
| 007 | Stable downstream operation key or equivalent atomic uniqueness; reconcile uncertain non-idempotent outcomes. |
| 008 | Leases, fencing and separate claim/dispatch counts; record fenced reservation before calling downstream. |
| 009 | CockroachDB distributed SQL; compare with sharded PostgreSQL/Citus if cost/performance fails. |
| 010 | Raw payload and metadata in same DB, separate logical tables; object storage alternative. |
| 011 | Java + Spring Boot; independently scalable services. |
| 012 | Apache Kafka partitioned durable notification transport. |
| 013 | Composite logical identity preferred Kafka key; routing/version not a correctness dependency. |
| 014 | Manual contiguous safe offset commits after durable outcome/handoff. |
| 015 | Indexed DB-backed retry scheduler; atomic state transition plus outbox. |
| 016 | Seven-day Kafka retention provisional; DB reconciliation overrides notification expiry. |
| 017 | Composite sender/event primary key; hash/range distribution to be tested. |
| 018 | Exact request body bytes and SHA-256 fingerprint. |
| 019 | Bucketed partial indexes, including pending reconciliation and lease/retry scans. |
| 020 | Independent lifecycle-aware retention: minimum eight-day identity/state and seven-day completed payload. |
| 021 | Versioned API: 202 new acceptance, 200 matching duplicate independent of current routing, 409 immutable sender conflict. |
| 022 | Six-state lifecycle; pinned routing, acceptance UUID and dispatch generation; pending redrive preserves generation. |
| 023 | Backoff, jitter, shared destination circuit breakers and bounded recovery. |
| 024 | Safe bounded cleanup; verify CDC frontier against actual committed versions. |
| 025 | Best-effort age-aware fair scheduling; admission control before exhaustion. |
| 026 | Defense-in-depth, HMAC signed original/delivery timestamps and event identity, least privilege. |
| 027 | SLO-driven metrics, age and throughput forecasts, sampled/redacted observability. |
| 028 | Conditional 24-hour drain objective; 8,334 successes/s minimum. |
| 029 | Capacity envelope includes lifecycle state, replay reserve, dispatch reservation, replication and cleanup; estimates provisional. |
| 030 | Benchmark normal and surviving-AZ capacity before provisioning; no fixed server count or cost claim. |

Implementation details and sizing assumptions remain subject to sender/destination contracts, selected product versions and the validation plan.

## 12. Conclusion

This design prioritizes durable acceptance and recoverable work. Its primary trade-offs are replicated database cost, distributed transaction latency and Kafka/CDC complexity. Deployment depends on validating the capacity, failure model and downstream contracts described above.

## References

Primary documentation supporting technology behavior (version-specific behavior must be checked once release/edition is chosen; references consulted during the architecture review):

1. [CockroachDB — Idempotent writes with ON CONFLICT](https://docs.cockroachlabs.com/docs/cookbook/idempotent-writes)
2. [CockroachDB — Performance tuning and serialization retries](https://docs.cockroachlabs.com/docs/stable/performance-recipes)
3. [CockroachDB — Replication controls](https://docs.cockroachlabs.com/docs/v26.2/configure-replication-zones)
4. [CockroachDB — Hash-sharded indexes](https://docs.cockroachlabs.com/docs/stable/hash-sharded-indexes)
5. [CockroachDB — Changefeed messages](https://docs.cockroachlabs.com/docs/stable/changefeed-messages)
6. [CockroachDB — CREATE CHANGEFEED](https://docs.cockroachlabs.com/docs/stable/create-changefeed)
7. [CockroachDB — Monitor and debug changefeeds](https://docs.cockroachlabs.com/docs/stable/monitor-and-debug-changefeeds)
8. [CockroachDB — Advanced changefeed configuration](https://docs.cockroachlabs.com/docs/stable/advanced-changefeed-configuration)
9. [Apache Kafka — KafkaConsumer offset semantics](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)
10. [Apache Kafka — Broker configurations](https://kafka.apache.org/44/configuration/broker-configs/)
11. [Apache Kafka — Topic configurations](https://kafka.apache.org/43/configuration/topic-configs/)

## Submission checklist

Publish the design document alongside a short README and the complete authentic AI conversation history as a separate HTML export. Verify the rendered Markdown and Mermaid diagrams, references and full conversation before submission. Do not include credentials or unrelated private material.
