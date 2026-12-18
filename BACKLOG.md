# Backlog

## Current: performance-critical backend
- [x] Solution skeleton (Core, Tests w/ coverage gate, Benchmarks)
- [x] Core model: pooled payloads, interned topics, connection tag
- [x] Topic matching (wildcards, subscription matcher), allocation-free
- [x] Ingest pipeline: bounded channel, batching, fan-out
- [x] Topic tree model (counts, last message, dirty tracking)
- [x] In-memory message window (per-topic N + global cap)
- [x] Payload detection (UTF-8 / JSON / binary)
- [x] Recording writer + reader: both layouts, rollover, sidecar, disk check
- [x] MQTT adapter (MQTTnet): connect/subscribe, user/pass, TLS, 3.1.1/5
- [x] Benchmarks + optimization (zero-alloc steady state, ≥100k msg/s, 1M-topic footprint) → BENCHMARKS.md
- [x] 100% Core coverage (adapter excluded for now)
- [x] Parallel reviews; record findings
- [x] Fix high-severity review findings
- [ ] Fix remaining review findings (REVIEW.md)

## Performance follow-ups
- [ ] Payload arena in native memory (no gen2 GCs while the window grows)
- [ ] Custom allocation-free PUBLISH reader (MQTTnet allocates ~3.3 KB/msg)
- [ ] Decide Server GC for the app (~25% more receive throughput)
- [ ] Faster JSON validation (dominates recording CPU)

## Later
- [ ] Topic tree view (UI)
- [ ] Payload display: Text + JSON (auto-detect, override, large payload handling)
- [ ] Payload display: Hex
- [ ] Tree filter (text/wildcard)
- [ ] Message list filter (payload text, QoS, retain)
- [ ] Load generator CLI + Docker broker (Mosquitto/EMQX)
- [ ] Basic publish (separate tab)
- [ ] Client certificate auth
- [ ] WebSocket transport (ws/wss)
- [ ] Saved connection profiles (encrypted passwords)
- [ ] Multiple simultaneous connections in UI
- [ ] Replay recording into tree
- [ ] Republish recording to broker
- [ ] Recording filters: topic excludes
- [ ] Recording filters: payload content
- [ ] Additional decoders (auto base64, ...)
- [ ] Retention limits per recording (max size/age, roll off oldest files)
- [ ] Compress closed recording files (low prio)
- [ ] Search in recordings (low prio)
