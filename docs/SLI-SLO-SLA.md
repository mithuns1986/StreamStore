# StreamStore Reliability Objectives: SLI, SLO and SLA

This document defines proposed objectives for the StreamStore learning project. These are engineering targets for a local demonstration, not measured production performance or a customer contract.

## Definitions

- SLI: Service Level Indicator; the measured value describing user-visible service behavior.
- SLO: Service Level Objective; the internal target for an SLI over a defined window.
- SLA: Service Level Agreement; an external, contractual commitment that may include remedies if missed.

An SLO is not automatically an SLA. StreamStore has no external customer SLA in this demo.

## Service and measurement boundaries

The measured service is the order-processing path from the consumer receiving an order event to the application completing its processing decision. Business-rule rejections are tracked separately from technical processing failures. A valid order rejected by a venue's business rules is not automatically a platform reliability failure.

The current prototype exposes process-level Prometheus counters and a processing-duration histogram. It does not yet persist orders, measure durable end-to-end completion, or export Kafka consumer lag. Those capabilities are planned follow-up work. Do not claim the objectives below are fully measurable until those pieces are implemented.

## Proposed SLIs and SLOs

| SLI | Proposed SLO | Measurement |
|---|---:|---|
| Technical processing success | 99.9% over 30 days | Successfully processed technically eligible orders / technically eligible orders |
| Processing latency | 99% within 5 seconds over 30 days | Eligible orders completed within 5 seconds / eligible orders |
| API availability | 99.9% over 30 days | Successful eligible API requests / all eligible API requests; applies after REST API implementation |
| Business rejection rate | Investigate above 5% for 5 minutes | Business-rule rejections / all received orders, segmented by venue and reason |
| Duplicate processing | Zero unintended duplicate business effects | Duplicate effects detected through idempotency and audit checks |
| Consumer lag | Alert on sustained growth; set target after load tests | Per-partition consumer lag; exporter still to be implemented |

## Error budget example

For a 99.9% time-based SLO over 30 days (43,200 minutes), the allowed unavailability is 0.1%, or 43.2 minutes. For a request-based SLO, the error budget is 0.1% of eligible requests. State which model is used; do not mix time-based availability and request-based success ratios.

## Current Prometheus metrics

- streamstore_orders_received_total
- streamstore_orders_processed_total
- streamstore_business_rejections_total{venue,reason}
- streamstore_processing_failures_total{stage}
- streamstore_kafka_poll_errors_total
- streamstore_order_processing_seconds

Prometheus scrapes the consumer at host.docker.internal:8000.

## Initial alerting policy

- Orders are arriving but successful processing has stopped.
- Business rejection rate exceeds 5% for five minutes.
- Processing p99 latency exceeds five seconds for five minutes.

These are demo rules. Tune thresholds using representative traffic and error-budget policy before production use.

## SLA position

No customer-facing SLA is offered by this repository. A real SLA requires an agreed service boundary, measurement source, exclusions, maintenance policy, reporting process, support commitments and remedies. Do not advertise the proposed SLO as an SLA.

## Planned reliability milestones

1. Persist order state and outcomes in PostgreSQL.
2. Implement idempotency so replay does not create duplicate business effects.
3. Add controlled retries and a dead-letter topic for poison messages.
4. Export Kafka consumer lag per group and partition.
5. Add Grafana dashboards for traffic, errors, latency, saturation, venue rejection and SLO burn.
6. Add load tests and failure-injection scenarios.
7. Add SLO reporting and error-budget burn-rate alerts.
