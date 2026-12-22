# Architecture

**Purpose:** .NET app to monitor and record MQTT messages, show them in a topic tree, and record them to readable files; must handle high volumes.

## Stack
- .NET: 11
- UI: Avalonia
- MQTT: MQTTnet
- Storage: JSON Lines files (readable)
- Tests: xUnit (core logic), BenchmarkDotNet (ingest + recording, no network), load generator CLI against Mosquitto/EMQX in Docker. No automated UI tests.
- Limit: 64 subscriptions per connection (match mask is a `ulong`).

## Recording format
Two layouts, chosen when starting a recording; same JSONL line format, same pipeline and reader.
- Line: timestamp, connection, topic, QoS, retain, MQTT 5 properties, payload (UTF-8 text as-is, binary as base64 via `enc` field).
- Recording is started/stopped manually; live tree updates regardless.
- No automatic deletion; recording stops safely with a warning below a configurable free-disk-space threshold.
- Design so recordings can later be replayed into the tree and republished to a broker (not implemented yet).

**Single file** (low volume): every message once, in time order, to one user-chosen `.jsonl` (must not exist; with rollover existing numbered files are skipped); each line lists matched subscriptions; optional rollover; no sidecar.

**Per subscription** (high volume):
```
recordings/<start>_<connection>/
  <subscription>/   000001.jsonl, 000001.meta.json, 000002.jsonl, ...
```
- One folder per subscription (name = sanitized topic filter, unique ignoring case via `~2` suffix; original filter stored in folder).
- Message matching multiple subscriptions is written to every matching stream (matched client-side).
- Rollover to a new file at configurable size / message count.
- Sidecar `.meta.json` per file: time range, message count, topics (used to skip files when filtering).
- Single batched sequential writer per stream.

## Projects
- `src/BrokerScope.Core` – no UI/MQTT dependencies; all performance-critical code.
- `src/BrokerScope.Mqtt` – MQTTnet adapter.
- `src/BrokerScope.App` – Avalonia desktop app (CommunityToolkit.Mvvm). Per-user app data folder (`%APPDATA%`, `~/Library/Application Support`, `~/.config` + `/BrokerScope`): `connections.json` (named profiles, no passwords), `settings.json` (last connection, subscriptions, recording). Passwords via `ISecretStore`: Windows Credential Manager (`BrokerScope/connection/<id>`); other OS: not saved yet.
- `tools/BrokerScope.LoadGen` – publishes generated traffic (`--help`); `docker/compose.yml` – Mosquitto on 1883 (EMQX on 1884 with `--profile emqx`).
- `tests/*` – xUnit; Core has a 100% line/branch coverage gate (`dotnet test /p:CollectCoverage=true`).
- `bench/BrokerScope.Benchmarks` – BenchmarkDotNet + throughput/footprint/receive tools; results in BENCHMARKS.md.
- `.github/workflows` – `ci.yml`: build + test (with coverage gate) on PRs and pushes to master. `release.yml` (manual; version input or, if empty, next version from conventional commits since the last `v*` tag via git-cliff, `cliff.toml`; same tool writes the release notes): build, test, publish portable single-file `win-x64` exe as artifact; tag `v<version>` and create a GitHub release (master only). Dependabot (weekly, NuGet + Actions, grouped); `dependabot-automerge.yml` squash-merges its PRs once the required `build-test` check passes.
- Commits: conventional commits (`feat` minor, `fix`/`perf`/`refactor`/`docs`/`chore(deps)` patch, `!` breaking; versions `major.minor.patch`).

## Components
- **BrokerConnection** (Mqtt) – connect/subscribe, `Disconnected` event; copies each message (topic, QoS, retain, MQTT 5 properties blob, payload) into its connection's producer. Plain TCP uses a read-buffered stream (MQTTnet's tiny reads otherwise cap throughput).
- **IngestProducer** – per connection, single-producer/single-consumer ring (entry ring + byte ring), no allocations; backpressure Block (default) or Drop.
- **IngestPipeline** – one consumer thread, batches per connection: under `SyncRoot` updates tree + window; payload classification runs in parallel on worker threads (for recording); then calls recording sinks outside the lock. A throwing sink is detached; any other error stops the pipeline (`Error`) and completes all sinks.
- **TopicTree** – struct-of-arrays nodes; paths are prefixes of received topic strings (no extra strings); open-addressing index; per node own/subtree counts, timestamps, preview (only for nodes with messages), cached subscription mask; change queue for the UI.
- **MessageWindow** – per-topic limit + global memory cap; slots in linked lists (global arrival order + per topic), payloads in a size-class slab arena (slabs shared between classes, empty slabs released beyond a small pool, so reserved memory follows the cap).
- **Recording sinks** – `SingleFileRecordingSink`, `PerSubscriptionRecordingSink`; shared JSONL formatter (`enc`: json raw / utf8 / base64), rollover, sidecars, disk-space stop, any error → Faulted status. `RecordingReader` reads files back (for replay later).
- **UI** – pages via a left icon rail: Monitor (tree, details on the right), Connection, Subscriptions, Recording, Publish (topic, text/hex payload, QoS, retain, MQTT 5 properties; `BrokerConnection.PublishAsync` on the connection's client, bypasses the pipeline); status bar (connection, recording, totals) on all pages. Light/dark theme follows the OS (palette in `App.axaml`, styles in `Styles.axaml`). Opens on Connection, switches to Monitor after connecting. `Session` owns the pipeline and the one broker connection (one pipeline connection per connection name, reused on reconnect; the name is the tree root and recording name). Connecting (ingest buffer allocation, MQTTnet connect/subscribe) runs off the UI thread. A 250 ms timer captures changed values under `SyncRoot` and updates view models after releasing it. Details copy only new window messages of the selected topic; with "Include subtopics" they walk the window newest first until the last copied message, keep messages of the subtree, list capped at 1000. Selecting a message pauses the list (new messages held back, count shown); clearing the selection ("Show newest", Esc, Ctrl+click) resumes live. User properties table collapsed by default. Keyboard: row lists handle arrows/PgUp/PgDn/Home/End; tree Left/Right collapse/expand or go to parent/first child, Enter toggles; Ctrl+1..5 pages; F6 tree ↔ message list. Tree is a flattened virtualized list: one row per visible node (indent by depth, expander); expand/collapse inserts/removes child rows; children sorted by name. Count is shown next to the node name.
- Hot paths allocate nothing in steady state (verified by tests and benchmarks). The only per-message allocations are MQTTnet's.

## Diagrams

### Decomposition
```plantuml
@startuml
skinparam componentStyle rectangle
actor User
node "MQTT broker" as Broker
database "Recording files\n*.jsonl, *.meta.json" as Files

package "BrokerScope.App (Avalonia)" {
  [Views / view models] as UI
}
package "BrokerScope.Mqtt" {
  [BrokerConnection]
}
package "BrokerScope.Core" {
  [IngestProducer\n(one per connection)] as Producer
  [SubscriptionSet]
  [IngestPipeline] as Pipeline
  [BatchClassifier]
  [TopicTree]
  [MessageWindow]
  package "Recording" {
    [SingleFileRecordingSink] as Single
    [PerSubscriptionRecordingSink] as PerSub
    [JsonlFormatter]
    [RecordingReader]
  }
}

User --> UI
UI --> BrokerConnection : connect / subscribe
UI --> Pipeline : start / stop,\nAddSink / RemoveSinkAsync
UI ..> TopicTree : read under SyncRoot
UI ..> MessageWindow : read under SyncRoot
Broker --> BrokerConnection : PUBLISH (3.1.1 / 5)
BrokerConnection --> Producer : TryWrite (copy)
BrokerConnection --> SubscriptionSet : replace on (un)subscribe
Producer --> Pipeline : SPSC ring
Pipeline --> TopicTree
Pipeline --> MessageWindow
Pipeline --> BatchClassifier : payload kind
Pipeline --> Single : Write / EndBatch
Pipeline --> PerSub : Write / EndBatch
Pipeline ..> SubscriptionSet : match mask
Single --> JsonlFormatter
PerSub --> JsonlFormatter
Single --> Files
PerSub --> Files
RecordingReader --> Files
@enduml
```

### Message flow (one batch)
```plantuml
@startuml
box "MQTT client thread"
participant BrokerConnection
participant IngestProducer
end box
box "Ingest thread"
participant IngestPipeline
participant TopicTree
participant MessageWindow
participant "Recording sinks" as Sinks
end box
box "Classifier workers"
participant BatchClassifier
end box

BrokerConnection -> IngestProducer : TryWrite(topic, qos, retain, props, payload)
alt ring full
  IngestProducer -> IngestProducer : Block until space, or Drop (counted)
end
IngestProducer -> IngestPipeline : SignalData (only if consumer sleeps)
...
IngestPipeline -> IngestProducer : Available, GetEntry(i)
opt sinks attached
  IngestPipeline ->> BatchClassifier : Begin(batch)
end
group lock SyncRoot
  loop each message
    IngestPipeline -> TopicTree : GetOrAddTopic, RecordMessage
    IngestPipeline -> MessageWindow : Add (evicts per topic / memory cap)
    IngestPipeline -> TopicTree : subscription mask (cached per node)
  end
end
opt sinks attached
  IngestPipeline -> BatchClassifier : End (helps, waits)
  loop each message
    IngestPipeline -> Sinks : Write(message, mask, kind)
  end
  IngestPipeline -> Sinks : EndBatch (flush)
end
IngestPipeline -> IngestProducer : Release(count)
@enduml
```

### Recording (per subscription)
```plantuml
@startuml
actor User
participant UI
participant IngestPipeline
participant PerSubscriptionRecordingSink as Sink
participant "RecordingFileSet\n(one per filter)" as FileSet
database Disk

User -> UI : start recording
UI -> Sink : new(recording folder, options)
UI -> IngestPipeline : AddSink(sink)
loop each batch (ingest thread)
  IngestPipeline -> Sink : Write(message)
  Sink -> Sink : free disk check every N bytes
  opt first message of a filter
    Sink -> Disk : folder + subscription.json
  end
  Sink -> FileSet : Append(line) per matched subscription
  opt size / count limit reached
    FileSet -> Disk : close file, write .meta.json, open next
  end
  IngestPipeline -> Sink : EndBatch
  FileSet -> Disk : write buffered lines
end
alt low disk space or any error
  Sink -> Disk : close files
  Sink -> Sink : Status = StoppedLowDiskSpace / Faulted
end
User -> UI : stop recording
UI -> IngestPipeline : RemoveSinkAsync(sink)
IngestPipeline -> Sink : Complete() after current batch (ingest thread)
Sink -> Disk : flush, close, .meta.json
IngestPipeline --> UI : task completes
@enduml
```

### UI refresh
```plantuml
@startuml
participant "UI timer\n(few times per second)" as UI
participant IngestPipeline
participant TopicTree
participant MessageWindow

UI -> IngestPipeline : lock SyncRoot
activate UI
UI -> TopicTree : DrainChanges(list)
UI -> TopicTree : counts, timestamps, preview of visible changed nodes;\nnew children of expanded nodes
UI -> MessageWindow : GetTopicMessages(selected), copy new ones
UI -> IngestPipeline : release SyncRoot
deactivate UI
UI -> UI : insert new rows sorted, update row text,\nmessage list, status bar
@enduml
```

## Requirements
- Monitor and record MQTT messages.
- Show topics as a tree.
- Export: recordings are the readable export. No separate export function for now.
- Handle large message volumes.
- Performance targets (ambitious, backend first): 100k msg/s sustained, ~1 KB payloads, 1B messages per recording, 1M topics. Backend must ingest, filter and record at this scale.
- UI message history in memory: last N messages per topic (configurable, e.g. 50) plus a configurable global memory cap; when reached, oldest messages across all topics are evicted first. Full history only in recordings.
- Tree (virtualized, lazy): node shows name, last payload preview, last timestamp, own message count; when collapsed also sum of descendants' counts. Activity indicator when a message arrives in the node (or descendants, if collapsed). No rate.
- Selecting a node shows its last message details and a message list; toggle to include descendants' messages.
- Payload display: auto-detect (JSON pretty-printed + highlighted, UTF-8 text, else hex); manual override Text/JSON/Hex. Tree preview truncated; detail view loads full payload lazily with "show more" above a size limit.
- Pluggable decoder design (e.g. auto base64, Protobuf, images); none beyond Text/JSON/Hex implemented yet.
- Filtering: tree filter (text/wildcard, view only); message list filter (payload text, QoS, retain). Pipeline designed for recording filters (topic excludes, payload content); not implemented yet.
- Basic publish (topic, payload, QoS, retain, MQTT 5 props) in a separate tab (implemented); must not interfere with monitoring/recording (non-blocking, independent of ingest pipeline).
- Desktop UI (not a web app); high performance is the priority, cross-platform is a secondary plus.
- MQTT 3.1.1 and 5, selectable per connection; show MQTT 5 properties.
- Security: username/password, TLS (allow self-signed with warning), client certificates, WebSocket (ws/wss).
- Subscriptions are global, not part of a connection: applied to every connection. Each can be disabled without deleting it; only enabled ones count toward the 64 limit. Saved subscription presets later.
- UI uses one broker connection at a time; storage and ingest are designed for multiple (messages tagged with connection).
- Saved connection profiles; passwords encrypted via OS secure storage.
