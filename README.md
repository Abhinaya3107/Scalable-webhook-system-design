# 1 TB/Day Webhook Ingestion — System Design

A system design assignment by **Abhinaya Angaitkar** for a scalable, durable and idempotent webhook ingestion platform.

## Problem

Receive 1 TB of incoming webhook data per day, handle duplicate deliveries and preserve acknowledged events during downstream failures.

## Proposed solution

- **Java and Spring Boot:** horizontally scalable ingestion and processing services.
- **CockroachDB:** authoritative storage, atomic deduplication, processing state and transactional outbox.
- **Apache Kafka:** asynchronous distribution of event references via CockroachDB Changefeeds.
- **Reliability:** durable acknowledgement, leased workers with fencing tokens, controlled retries and reconciliation across three availability zones.

The design targets approximately 11,574 incoming requests per second at peak, 180 million unique events per day, p99 acknowledgement latency of 200 ms or less, and 72 hours of downstream outage tolerance. Preventing duplicate downstream business effects depends on downstream idempotency or equivalent atomic uniqueness.

## Repository contents

| File | Description |
|---|---|
| [system-design.md](./system-design.md) | Complete design, architecture diagrams, capacity estimates, failure analysis and architectural decisions. |
| `ai-conversation-history.html` | Complete AI collaboration history (add the authentic HTML export before submission). |

This repository documents a proposed architecture, not a deployed or benchmarked implementation. Numerical targets and infrastructure sizing require workload validation.
