# StreamStore SRE Interview Runbook

## Kafka consumer lag increases

1. Confirm consumer group and per-partition lag.
2. Compare producer ingress rate with consumer processing rate.
3. Check consumer health, rebalances, restarts and assignment distribution.
4. Inspect processing latency, CPU, memory, GC and errors.
5. Check downstream database/API latency, connection pools and rate limits.
6. Do not blindly add consumers: partition count and downstream capacity constrain useful parallelism.
7. Mitigate the actual bottleneck and verify lag is declining without message loss or duplicate business effects.

Command:

```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group order-tracker
```

## Venue rejection rate exceeds 5%

1. Calculate rejection rate by venue and time window.
2. Group errors by reason and client.
3. Distinguish business validation rejections from transient technical failures.
4. Check venue API latency, timeouts, response codes and network health.
5. Correlate order IDs and timestamps across application logs and dependencies.
6. Do not blindly replay rejected orders.
7. Retry only eligible transient failures after checking whether the venue may already have accepted a timed-out request. Use idempotency keys and an auditable replay process.

## Database saturation

If database CPU and query latency are high, do not blindly scale Kafka consumers. More consumers can increase database concurrency and worsen saturation. Inspect slow queries, execution plans, locks, connection pools and downstream capacity.

## Interview communication format

1. Business impact
2. Scope and timeline
3. Evidence and hypotheses
4. Isolation of the bottleneck
5. Safe mitigation
6. Validation and recovery
7. Prevention and follow-up actions
