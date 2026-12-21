# Backlog

## Performance follow-ups
- [ ] Payload arena in native memory (no gen2 GCs while the window grows)
- [ ] Custom allocation-free PUBLISH reader (MQTTnet allocates ~3.3 KB/msg)
- [ ] Decide Server GC for the app (~25% more receive throughput)
- [ ] Faster JSON validation (dominates recording CPU)

## Later
- [ ] Payload display: manual Text/JSON/Hex override, JSON highlighting, "show more" for large payloads
- [ ] Tree filter (text/wildcard)
- [ ] Message list filter (payload text, QoS, retain)
- [ ] Client certificate auth
- [ ] WebSocket transport (ws/wss)
- [ ] Saved passwords on macOS (Keychain) / Linux (Secret Service)
- [ ] Subscription presets (saved filter sets)
- [ ] Multiple simultaneous connections in UI
- [ ] Replay recording into tree
- [ ] Republish recording to broker
- [ ] Recording filters: topic excludes
- [ ] Recording filters: payload content
- [ ] Additional decoders (auto base64, ...)
- [ ] Retention limits per recording (max size/age, roll off oldest files)
- [ ] Compress closed recording files (low prio)
- [ ] Search in recordings (low prio)
