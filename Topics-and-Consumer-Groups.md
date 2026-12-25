# Topics and consumer groups

Pass `--help` to `kite topic`, `kite group`, or `kite consume` for available options. Commands accept `-b HOSTS`, `--config FILE`, and named clusters (see [Configuration](https://github.com/addisonhuddy/kite/wiki/Configuration)).

## Manage topics

```sh
kite topic list @prod           # sorted names in a pipe; table on a terminal
kite topic list -a --format json  # include internal topics, one JSON object per topic
kite topic create --if-not-exists -p 6 -r 2 -s retention.ms=86400000 events
kite topic update -p 12 events   # increase partition count
kite topic update --set cleanup.policy=compact events
kite topic update --unset retention.ms events
kite topic delete -y --if-exists old-a old-b
```

Bare `kite topic` lists topics. JSON rows have `name`, `partitions`, `replication_factor`, and `internal`. Partition count can grow but not shrink; topic update does not change the replication factor. Delete permanently removes records. Since v0.5.2, the confirmation prompt shows the active cluster and bootstrap brokers. Without an accessible confirmation terminal, delete requires `-y` / `--yes`.

## Inspect groups and lag

```sh
kite group list @prod
kite group list --all --format json  # include classic groups
kite group describe orders --format json
```

The list queries every known broker, warning if only partial results are available. Describe supports consumer-protocol and classic groups. It shows one row per assigned or committed partition with group, topic, partition, committed offset, end, lag, member ID, and client ID. Before v0.5.1, classic groups showed committed offsets only, without member/client IDs. A terminal gets an aligned table; a pipe gets headerless TSV. Use `--format json` for JSON Lines or `--format tsv` for headerless output on a terminal. Missing commits, end offsets, and lag are `-` in TSV and `null` in JSON. An unassigned row has empty member/client IDs in JSON.

Since v0.5.2, `group describe` adapts to terminal width to keep lag visible, switching to a vertical layout if the essential columns don't fit.

Lag is a snapshot measured against the **high watermark**, not the read-committed last stable offset. Negative lag after truncation is clamped to zero. A deleted topic may leave committed offsets but no end or lag. Depending on ACLs, kite may warn and skip an assigned classic-group topic, and Kafka can silently omit denied committed-offset rows for an inactive group. Neither command changes offsets.

## Join a consumer group

```sh
kite consume -g orders -o start -n 100 --idle 3s events
```

`-g` joins a Kafka 4.0 consumer-protocol (KIP-848) group and shares partitions. It resumes committed offsets. Since v0.6.0, use `-o start` to choose the earliest retained offset for partitions without a commit, or `-o end` (the default) to choose the latest. Other positions and `--partition` cannot be combined with `-g`. Standalone consume doesn't join a group or commit offsets.

**A commit means stdout accepted the records, not that a downstream process handled them.** Commits use flushed fetch positions, or the last emitted offset plus one when `-n` stops mid-batch. Routine commits have a 1-second floor, bypassed when revoking partitions or leaving. Output failures don't commit the failed round; an interruption, crash, or timeout can replay records. A normal idle, count-limit, or SIGINT stop attempts to commit flushed progress and leave. A broken pipe leaves without committing the failed output round.

Use the same isolation mode across members. A read-uncommitted member can commit past records still hidden from read-committed members. To replay with different isolation, use a new group and `-o start`; an existing group resumes at its commit.

Idle timing starts at the first successful assignment heartbeat; an empty assignment can still idle out. Since v0.5.2, group fetches respect the idle deadline, and records that arrive after it aren't printed or committed. Since v0.5.3, group consumers reset cursors when a topic is deleted and recreated with a new topic ID, retry retriable revoke commits (`STALE_MEMBER_EPOCH`, `REQUEST_TIMED_OUT` with coordinator rediscovery) up to the 30 s rebalance timeout before releasing revoked partitions, and report a final commit failure on exit if fencing or a failed revoke commit left emitted offsets uncommitted. Drain stdout within the broker session timeout (45 seconds by default) or the broker can expire the member. Bounded recovery can fail with a replay warning if a member, partition leader, or pending commit doesn't recover in time. `--follow` allows ongoing recovery attempts; fetching pauses behind a failed commit while heartbeats and commit retries continue. See [Group consume internals](https://github.com/addisonhuddy/kite/wiki/Code-Paths#group-consume) for how these paths interact.
