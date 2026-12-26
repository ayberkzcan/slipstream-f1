# ADR-001: Streaming Message Broker Selection (Redpanda vs. Apache Kafka KRaft)

- **Status:** Accepted
- **Date:** 2026-12-26
- **Scope:** Real-Time Telemetry Ingestion Layer

---

## 1. Context & Problem Statement

The F1 Telemetry & Pit-Wall Strategy Pipeline requires a durable, low-latency streaming message broker to decouple high-frequency telemetry ingestion (FastF1 replay) from downstream stream processing, ML inference, and state storage.

Specifically, the broker is responsible for:
- **Decoupling & Buffering:** Absorbing telemetry bursts without blocking producers or dropping messages if downstream consumers lag.
- **Ordering Guarantees:** Preserving chronological event order per driver using partition keys (e.g., `key="VER"`).
- **Replayability:** Allowing downstream engines to re-read historical race streams for debugging or model evaluation.

**Primary Constraint:** The entire pipeline (broker, stream processor, time-series database, Redis, and UI) must run locally inside Windows Docker Desktop (WSL2) within a strict **7.7 GiB total RAM budget**. Expected production load for this pipeline is **~160 msg/s** (20 drivers at 1x real-time) up to **~1,600 msg/s** (10x replay speed).

---

## 2. Considered Options

1. **Redpanda (`v24.2.4`):** C++ Kafka-API-compatible streaming platform running without a JVM, configured with `--overprovisioned --smp 1 --memory 512M --reserve-memory 0M`.
2. **Apache Kafka (`3.8.0`, KRaft mode):** Industry-standard JVM-based distributed event streaming platform running without ZooKeeper, configured with `KAFKA_HEAP_OPTS="-Xmx512m -Xms256m"`.

---

## 3. Benchmark Methodology

To avoid relying on vendor claims, both brokers were benchmarked locally under identical client conditions:
- **Client:** Python 3.12 with `confluent-kafka` (`librdkafka`) connecting via exposed host port `19092`.
- **Workload:** 100,000 realistic FastF1 JSON telemetry payloads (~141 bytes each, pre-serialized outside the loop to isolate broker performance from Python serialization overhead).
- **Durability & Verification:** `acks="all"` enabled; successful deliveries and errors counted explicitly via an `on_delivery` callback and finalized with `flush(timeout=10)`.
- **Partitioning Note:** All messages used a single partition key (`key="VER"`). This intentionally measures **single-partition throughput** as a worst-case hot-partition baseline rather than multi-partition parallelism.
- **Queue Boundary Note:** `100,000` matches `librdkafka`'s default `queue.buffering.max.messages` limit; production ingestion scripts will include `BufferError` backpressure handling (`poll` retry loop) for unbounded streams.

---

## 4. Empirical Findings

Measured across 100,000 delivered messages with `0` errors and `0` undelivered messages on both brokers:

| Metric | Apache Kafka KRaft (`3.8.0`) | Redpanda (`v24.2.4`) |
| :--- | :--- | :--- |
| **Elapsed Time** | **0.23 s** | 0.29 s |
| **Throughput** | **439,165 msg/s** | 342,353 msg/s |
| **Delivery Accuracy** | 100,000 / 100,000 (0 errors) | 100,000 / 100,000 (0 errors) |
| **Post-Load RAM Usage** | 319.6 MiB (4.04%) | **152.3 MiB (1.93%)** |
| **Process Threads (PIDs)** | 110 (JVM) | **3** |
| **Network I/O** | 15.6 MB / 13.4 kB | 15.6 MB / 11.3 kB |
| **Block I/O (Read / Write)** | 144 MB / 3.13 MB | 417 MB / 15.9 MB |

![Broker Benchmark](assets/adr-001-benchmark.png)

**Key Observations:**
- Kafka achieved ~28% higher raw throughput because it utilized multiple JVM threads (110 PIDs) and relied heavily on the OS Page Cache, whereas Redpanda was intentionally capped to a single core (`--smp 1`, 3 PIDs) and flushed more aggressively via Direct I/O.
- Both brokers exceed our 10x peak workload (~1,600 msg/s) by **more than 200x**; raw throughput is not a differentiating bottleneck.
- Redpanda consumed **52% less RAM** (saving ~167 MiB) and **36x fewer threads** than Kafka.

---

## 5. Decision

We select **Redpanda (`v24.2.4`)** as the streaming message broker for the local F1 telemetry pipeline.

With throughput comfortably saturated by both candidates, **memory footprint and operational simplicity** are the decisive factors under our 7.7 GiB Docker budget. Preserving ~167 MiB of RAM and avoiding JVM thread overhead leaves critical headroom for the upcoming stream processing engine (`ADR-002`) and storage layers.

---

## 6. Consequences & Trade-offs

**Positive:**
- **Resource Efficiency:** Minimal RAM (~152 MiB) and CPU overhead on a single-node local environment.
- **Zero Lock-in:** Full Kafka wire-protocol compatibility means all producer/consumer code (`confluent-kafka`) and downstream connectors work identically with Apache Kafka.
- **Operational Ergonomics:** Built-in `rpk` CLI simplifies topic creation, partitioning, and cluster inspection without extra JVM tooling.

**Negative & Mitigations:**
- **Licensing:** Redpanda uses the Source-Available BSL license (unlike Apache Kafka's Apache 2.0). *Mitigation:* Because the pipeline adheres strictly to the Kafka wire protocol, migrating to Apache Kafka or Confluent Cloud in a commercial/production deployment requires only a Docker/config swap with zero application code changes.
- **Disk Activity:** Higher immediate Block I/O under synthetic burst loads due to Direct I/O. *Mitigation:* Negligible at real F1 telemetry rates (160–1,600 msg/s).