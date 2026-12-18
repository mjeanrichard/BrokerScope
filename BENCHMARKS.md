# Benchmarks

Latest results only. Machine: 12 cores, Windows 11, .NET 11, Release, workstation GC unless noted.
Run: `dotnet run -c Release --project bench/BrokerScope.Benchmarks -- <mode>`.

## End-to-end backend (`throughput 3000000`)
In-process producer → pipeline (tree + window) → optional recording to SSD. ~1 KB JSON payload, 100k topics, 2 overlapping subscriptions, window warmed to its 256 MB cap.

| Scenario | msg/s | written MB/s | alloc B/msg | GCs |
|---|---:|---:|---:|---|
| tree + window only | ~1,000,000–1,500,000 | – | 0 | 0 |
| single-file recording, classify inline | ~130,000–300,000 | ~140–330 | 0 | 0 |
| single-file recording (5 classifier threads) | ~370,000–390,000 | ~410–440 | 0 | 0 |
| per-subscription recording | ~370,000 | ~460 | 0.4 (sidecars) | 0 |

## Receive path (`receive 3000000`)
Raw TCP server streaming pre-encoded MQTT 3.1.1 QoS 0 PUBLISH packets → MQTTnet client → BrokerConnection → pipeline.

| Client | msg/s | alloc B/msg |
|---|---:|---:|
| MQTTnet, default socket stream (`receive-raw`, empty handler) | ~25,000 | ~3,500 |
| BrokerConnection (read-buffered stream) | ~170,000 | ~3,300 |
| BrokerConnection, `DOTNET_gcServer=1` | ~215,000 | ~3,300 |

Allocations are MQTTnet's (message object, topic string, payload copy); our code adds none.

## Docker broker (`network 127.0.0.1 18830 1000000 4`)
4 MQTTnet publishers → Mosquitto 2 in Docker Desktop → BrokerConnection: ~25,000 msg/s received, Mosquitto drops ~50% (publishers ~56,000 msg/s). Limited by Docker Desktop networking / broker, not by BrokerScope.

## Components (`--filter * --job short --inProcess`)
| Operation | Mean | Alloc |
|---|---:|---:|
| Classify 1 KB JSON / text / binary | 3.1 µs / 29 ns / 9 ns | 0 |
| Format JSONL line, 1 KB text / binary (classification precomputed) | ~0.37 µs / ~0.39 µs | 0 |
| Tree lookup + record (100k topics) | 0.26 µs | 0 |
| Window add at cap (eviction) | 0.14 µs | 0 |
| Producer write + process (tree + window) | 0.68 µs | 0 |
| Topic filter match / 4-filter set match | 60 ns / 166 ns | 0 |

## Memory (`footprint 1000000`)
1M topics, 8 levels (3M tree nodes), 64 B preview.

| Component | MB | per item |
|---|---:|---:|
| Topic strings (from MQTT client, retained once per topic) | 99 | 104 B/topic |
| Topic tree | 362 | 379 B/topic (~120 B/node) |
| Window, 1 KB payloads | – | ~1,100 B/message (payload class + 64 B slot) |
| Pipeline total (tree + 256 MB window + 64 MB ingest buffer) | 711 | – |

## Known limits / next steps
- JSON validation (Utf8JsonReader) dominates recording CPU; parallelized, not reduced.
- Payload arena slabs are 1 MiB LOH arrays shared by all size classes; empty slabs beyond 4 are released. Growing to the window cap triggers gen2 GCs once; native memory would remove this.
- MQTTnet allocates ~3.3 KB/message; a custom PUBLISH reader could make the receive path allocation-free.
- Server GC (DATAS) gives ~25% more receive throughput; consider for the app.
