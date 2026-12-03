# THIS IS A FORK, WE ARE USING THIS TO IMPLEMENT FEATURES WE NEED BUT DO NOT INTEND ON MAKING A FEATURE REQUEST FOR. IF YOU HAVE A FEATURE REQUEST PLEASE GO TO THE ORIGINAL REPOSITORY.

## https://github.com/chamburr/twilight-dispatch

## twilight-dispatch

Connects to the Discord gateway (with the
[twilight](https://github.com/twilight-rs/twilight) library), keeps a state
cache in Redis and publishes every dispatch event to the `gateway` topic
exchange of an AMQP broker (LavinMQ / RabbitMQ) as `{"op", "t", "d", "old"?}`,
with the event name as the routing key. Gateway commands published to the
`gateway.send` queue (`{"op": 0, "shard": N, "data": {...}}` to send,
`{"op": 1, "shard": N}` to reconnect a shard) are sent to the matching shard.
Only the gateway opcodes 3, 4, 8, 31 and 43 may be sent, and `data` (as
compact JSON) may be at most 4096 bytes; other commands, and commands for a
shard the bot does not have, are dropped and counted in
`gateway_commands{result="invalid"}`. `{"op": 2, "data": {"channel_id": ...,
"content": ..., "embeds": [...], "components": [...]}}` on `gateway.send`
posts a message to a channel through Discord's REST API (see Operations).

Configuration is read from environment variables (or `.env`); see
[`.env.example`](.env.example).

`PUBLISH_EVENTS` (optional, a comma-separated list of dispatch event names such
as `MESSAGE_CREATE,GUILD_CREATE,GUILD_DELETE`) limits what is published: only
the listed events go to the exchange. Every other event is still applied to the
state cache and still completes its sequence number, so the saved resume point
keeps advancing; it is just not sent to the broker. Unset, every event is
published. An empty entry, or a name with anything but capital letters,
digits and underscores, is a configuration error. A well-formed name this
build does not know is accepted (events twilight does not model are published
when the variable is unset), and logged as a warning at startup so a typo is
seen; so are names that are never the type of a dispatched event
(`UNAVAILABLE_GUILD`, `GATEWAY_*`).

`CHAT_FILTER=true` (off by default) leaves out of the published events the
`MESSAGE_CREATE` events that are not chat: those from bots (`author.bot`), from
webhooks (`webhook_id`), DMs (no `guild_id`) and system messages (any message
type except 0, default, and 19, reply). With `CHAT_FILTER_WINDOW_SECS` above 0
(default 0, no window) a message is also left out when a message of the same
(guild, user) pair was published less than that many seconds before; the window
starts at each published message. The filter remembers at most 1000000 pairs in
memory (roughly 100 to 150 MB), forgetting those whose window is over first;
with more live pairs than that, a new pair is published without being
remembered. A drop count that waited at least twice the window for the pair's
next message is stale and reported as 0 (see `COMPACT_MESSAGE_CREATE`). A
message whose publish failed does not start its window: the pair's next
message is published at once, with the count the failed one would have carried
(if it comes within twice the window). Like an event left out by
`PUBLISH_EVENTS` (which is checked first), a filtered message is still applied
to the state cache and still completes its sequence number. They are
counted in `gateway_chat_filtered{reason}` (`bot`, `webhook`, `dm`, `system`,
`window`).

The gateway's drop is final: a dropped message is never published and the
consumer cannot get it back. `CHAT_FILTER_WINDOW_SECS` should therefore not be
longer than the consumer's own cooldown for the same (guild, user), or messages
the consumer would have accepted are lost.

`COMPACT_MESSAGE_CREATE=true` (off by default) publishes `MESSAGE_CREATE` as a
small body, for consumers that only need to know who spoke where and when. It
needs `CHAT_FILTER=true`: the gateway refuses to start with it on and the filter
off, because the compact body has no author or bot flag, so without the filter
a consumer could not tell bot messages apart. The envelope
(`{"op", "t", "d"}`), the routing key and the message id are unchanged, and `d`
is exactly `guild_id`, `channel_id`, `parent_id`, `user_id`, `message_id`,
`timestamp` (the message's own) and `dropped`. The ids are strings.
`parent_id` is the parent channel when `channel_id` is a thread the state cache
knows, and `null` otherwise. The state cache must be on (`STATE_ENABLED`) for
parent ids: with it off `parent_id` is always `null`, and so it is when Redis
cannot be read (counted in `state_update_errors{reason="parent"}`). `dropped` is
how many messages of the same (guild, user) pair the window dropped since the
previous one that was published (0 without a window, and when the pair's count
waited twice the window or longer). A `MESSAGE_CREATE` that cannot be read into
this shape, or that the filter cannot read, is not published, so that
consumers see one shape: it completes its sequence number like a filtered
message, is logged (rate limited) and counted in `gateway_compact_unreadable`.
Other events are published whole.

### Operations

- `GET /metrics` (Prometheus) and `GET /healthcheck` on `PROMETHEUS_HOST:PROMETHEUS_PORT`.
  `/healthcheck` returns 503 only when restarting helps: a connected shard
  that received nothing for longer than `SHARD_SILENCE_SECS`, or a shard whose
  closed connection has not finished closing after 2 minutes (twilight would
  wait for it forever). Broker outages and shards closed by Discord with
  a non-reconnectable code are reported as `warnings` with status 200, because
  a restart would re-identify every shard and burn the daily identify limit.
  The image's `HEALTHCHECK` runs `twilight-dispatch healthcheck`.
- The binary takes no argument (run the service) or `healthcheck`; any other
  argument exits with status 2 without starting anything. A `.env` that
  cannot be parsed is reported as `Failed to load .env: ...` (dotenvy applies
  only the lines before the bad one).
- Every log line of a shard, twilight's own included, is prefixed with
  `shard{id=N}:`. Logs have ANSI colours only when stdout is a terminal and
  `NO_COLOR` is not set.
- On SIGTERM shards are closed resumably, queued events are flushed and the
  sessions are saved, so the next start resumes them. Set
  `stop_grace_period: 30s` in Swarm / Compose (Docker's default is 10s).
- Redis and the broker are reconnected automatically; while Redis is down
  events are still published (without cache updates or `old`).
- By default an event counts as published once it is written to the broker
  connection, so a broker crash or a connection drop right after the write
  can lose it. With `AMQP_CONFIRMS=true` it counts as published only once the
  broker confirmed it (publisher confirms); only then may the saved resume
  point pass it. An event the broker nacked, did not confirm within 5 s, or
  whose connection dropped first is retried and, failing that, dropped. The
  saved resume point stays before it for 15 minutes (`seq::FAILED_RETENTION`),
  so a restart within that time that resumes the saved sessions (`RESUME` on,
  `SHARDS_*` set, `SHARDS_TOTAL` unchanged) makes Discord replay it. A
  reconnect of the running process resumes from the shard's own sequence and
  does not replay it. Delivery is at-least-once: when the connection drops
  after the broker stored an event but before its confirm arrived, the event
  is published again (as after a restart), so consumers should dedupe by the
  `message_id` property (`shard:session:seq`). Each worker waits for its
  confirm before the next event, and LavinMQ confirms only after syncing its
  data directory, so the broker's disk bounds the rate per worker.
- With confirms, `WORKERS` is the setting for the publish rate: with one
  event in flight per worker, the confirmed rate of a process grows with the
  number of workers.
  Measured on a dev machine (LavinMQ 2.10 with its default disk sync, 1 KiB
  events): about 200 events/s from one worker, 2.5k/s from 32 and 10k/s from
  128 (about 60k/s from 32 before confirms). Raise it (up to 1024) when shards
  log `Event queue is full; holding events until it drains`. Each worker
  buffers up to 1024 events, so memory for queued events grows with `WORKERS`
  (about a million payloads at 1024). It does not help one busy guild: a
  guild's events always use the same worker, to stay in order, so a guild is
  capped at one worker's rate (presence updates of a large guild, which the
  `INTENTS` of `.env.example` include, can exceed it), and while its worker's
  queue is full the whole shard pauses. Only faster confirms (the broker's
  disk) lift that cap. The numbers depend on the disk: compare the production
  peak of `gateway_events` with a measurement on the production broker.
- Events of one guild are cached and published in order; a consumer that reads
  the cache after receiving an event sees that event applied if its cache
  update succeeded (an update that failed or was skipped while Redis is down
  is not applied, and one that timed out may still be applied after the event
  was published).
- Active threads are cached under `thread:<guild>:<thread>` (indexed in
  `thread_keys`, `thread_keys:<guild>` and `guild_keys:<guild>`), the live
  copy that thread events keep current; `channel:` keys never hold threads.
  The guild blob's `threads` is the list from the guild's last GUILD_CREATE,
  kept for compatibility as in earlier versions: thread events do not update it.
- After every new session (a fresh identify, not a resume) Discord sends each
  guild's GUILD_CREATE again, and it lists only some members of a large guild:
  none that are offline above `LARGE_THRESHOLD` members, and only the bot and
  the members in voice channels over 75k members. This re-sync replaces what is
  cached for the guild (channels, threads, roles, emojis, presences, voice
  states) but, with `STATE_MEMBER`, keeps the cached members, still indexed in
  `guild_keys:<guild>` and `member_keys`. With `STATE_MEMBER_TTL=0` the members
  it does not list get a deadline 24 hours later in `expiry_zset`
  (`cache::MEMBER_RESYNC_GRACE_MS`), and a member that already has one keeps
  it, so another re-sync does not postpone it. Anything that writes a member
  again drops its deadline: a GUILD_MEMBERS_CHUNK (with member requests on,
  the shards request every guild's members after its GUILD_CREATE),
  GUILD_MEMBER_ADD or GUILD_MEMBER_UPDATE. So members still in the guild stay
  cached, and members who left while the bot was disconnected (whose
  GUILD_MEMBER_REMOVE was missed) are removed when the grace ends. A
  GUILD_CREATE that lists every member (as many as its
  `member_count`, as for guilds below `LARGE_THRESHOLD`) removes the members it
  does not list at once. With a member TTL the kept members keep the deadline
  they had, and one without a deadline (cached while the TTL was 0) gets the
  TTL.
  Leaving a guild (GUILD_DELETE without `unavailable`) and READY no longer
  listing it still remove all of its members at once.
- Member requests are on by default when `INTENTS` has the `GUILD_MEMBERS`
  intent (2). Without it they are off and a warning at startup says why;
  `REQUEST_MEMBERS=true` without it is a configuration error, and
  `REQUEST_MEMBERS=false` turns them off. With them on every shard requests
  the whole member list of every one of its guilds itself (gateway opcode 8,
  with `query` "", `limit` 0, no presences and a nonce `<shard>.<number>`),
  whatever the guild's size or `LARGE_THRESHOLD`, one guild at a time: the
  next request goes out only once the last chunk of the one in flight
  arrived, Discord answered it with RATE_LIMITED, or no chunk came for 30 s.
  Every start of the process requests every guild of every shard once,
  whether the shard resumes its saved session or starts a new one: the shard
  queues the guilds the cache has for it (with `STATE_ENABLED`; read before
  it connects, up to 3 times 1 s apart; a resumed session brings no READY or
  GUILD_CREATE, and without the cache, or when every read failed, such a
  shard requests a guild only at its next GUILD_CREATE); after a new session
  READY drops the cached guilds it does not list and holds the others back
  until their GUILD_CREATE. Every available GUILD_CREATE requests its guild
  (a new session's, a join's, the end of an outage's; READY alone requests
  nothing), and every guild of the shard is requested again once per
  `MEMBER_REFRESH_HOURS` (24 by default, 0 turns it off), each at its own
  offset in that period (from the guild id, in Unix time), so the refreshes
  are spread evenly and keep their times across restarts. A guild that is
  queued, held back or in flight is not queued again, so a guild queued at
  the start whose GUILD_CREATE comes while it waits is requested once; a
  GUILD_CREATE that finds its guild in flight gives that request fresh
  attempts instead, as it may have gone out while the guild could not
  answer. Discord allows one request for a guild's whole member list per
  30 s: a guild is not requested again within 30 s of its last completed
  request, and one that is rate limited anyway is requested again after
  `retry_after` plus 1 s. A request without a chunk for 30 s is retried once
  at the back of the queue, then given up until something requests the guild
  again (its next GUILD_CREATE or refresh). So a cached guild that Discord
  does not answer at the start (one in an outage the shard was not told
  about) holds the shard's requests up for 60 s in all, and N of them for N
  minutes. A guild that cannot answer (listed by READY and still without its
  GUILD_CREATE, or in an outage) is not requested: its refresh is skipped
  and a request waiting for it is dropped, and the GUILD_CREATE that brings
  it back requests it. Requests go out only while the shard is connected,
  holds no events back (a full worker queue) and has one of its 120 commands
  per 60 s to spare, so that twilight sends a request at once and its 30 s
  count from then. The queue survives reconnects (a request whose chunks stop
  with a resumed connection times out and is retried, and a new session's
  READY forgets the request in flight, which the session before it can no
  longer answer) and is dropped on shutdown.
  A shard follows READY, GUILD_CREATE and GUILD_DELETE for its guilds. The
  chunks are cached and published, and RATE_LIMITED is published, as before,
  including those answering another client's requests (another nonce), which
  the shard does not count as its own. `gateway_member_requests{result}`
  counts requests `sent`, `done`, `rate_limited`, `timeout` and `dropped`.
  Turn off any other client's requests for the bot when these are on, or
  Discord rate limits the two against each other.
- With several processes (different `SHARDS_START`/`SHARDS_END`), every
  process consumes `gateway.send`, runs commands for its own shards and
  forwards the others to the `gateway.send.shards` direct exchange (routing key:
  shard id), where each process binds an exclusive queue for the shards it
  runs. Commands for shards no running process has are dropped by the broker.
  Commands for one shard are not guaranteed to run in the order they were
  published: one that the shard's own process consumes runs at once, while an
  earlier one that another process consumed is still being forwarded.
- A delivery on `gateway.send` with `"op": 2` posts a message to a channel
  through Discord's REST API, with the bot's token (create message,
  `POST /channels/{id}/messages`; no other request can be made this way):
  `{"op": 2, "data": {"channel_id": "123456789012345678", "content": "text",
  "embeds": [{"title": "..."}], "components": [{"type": 1, "components":
  [{"type": 2, "style": 5, "label": "...", "url": "https://..."}]}]}}`. It
  is for no shard: the process that consumes it posts it, and a `shard` it
  has is ignored. `channel_id` is a snowflake (a string or a number).
  `content`, `embeds` (Discord embed objects; `type`, `provider` and `video`
  are ignored, and `timestamp` may be any RFC 3339 time) and `components`
  (rows of link buttons) may be missing or `null`, but a message needs
  embeds or content that is not blank. Any other field in `data` (`tts`,
  `flags`, ...) makes the delivery invalid. The content may be at most 2000
  characters, and there may be at most 10 embeds within Discord's limits
  (title 256 characters, description 4096, 25 fields, field name 256 and
  value 1024, footer 2048, author name 256, 6000 in all the embeds of the
  message, color at most `0xFFFFFF`), as twilight-http checks them. Buttons
  may only be link buttons (`type` 2, `style` 5, a `label` and a `url`,
  nothing else): a button of another style sends an interaction, which
  nothing here answers. There may be at most 5 rows (`type` 1) of 1 to 5
  buttons, each label 1 to 80 characters and each URL `http`, `https` or
  `discord` and at most 512 characters. Mentions
  are always suppressed (`"allowed_mentions": {"parse": []}`), so a message
  never pings `@everyone`, a role or a user. Invalid messages are dropped
  like invalid commands (a warning at most every 5 s,
  `gateway_commands{result="invalid"}`). A valid one is acknowledged, then
  posted by a task of its own (at most 8 post at once, and twilight-http
  waits for Discord's rate limits; a delivery whose acknowledgement fails is
  not posted, and comes back), and counted in
  `gateway_commands{shard="",result="posted"}` or `{result="failed"}`. A
  failure (Missing Access, Unknown Channel, a 5xx, a timeout) is logged at
  most every 5 s and never retried, so a message is never posted twice but
  can be lost, also when the process stops while it posts. Every request
  Discord refuses with 401, 403 or 429 counts towards its limit of 10,000
  invalid requests per 10 minutes, beyond which it bans the IP for a while,
  so post only to channels the bot can send messages in.
- Every second each process writes the status of its shards into
  `gateway_statuses` (a JSON array of `{"shard", "status", "latency",
  "last_ack"}`) and keeps the entries of the shards it does not run, so the
  key holds the shards of every process. An entry of a shard that no running
  process has (for example after its process stopped) keeps its last status
  until a process running that shard writes it again. A process that starts
  with a different shard total clears the list.
- Identifies take turns across processes through Redis, so every process of
  the bot must use the same Redis database. Discord allows one identify per
  5 s in each bucket `shard % max_concurrency` (Discord's `max_concurrency`,
  also when `SHARDS_CONCURRENCY` is lower), whichever process sends it. Before
  a shard identifies, its process takes the bucket's key
  `gateway_identify:<bucket>` (`SET NX PX 5500`: the 5 s plus a 500 ms margin;
  the value names the process) or waits until the holder's key expires. The
  key is never deleted, so a process that crashed holding it delays the
  bucket by no more than its own identify would have. A process also keeps
  its own identifies of a bucket 5.5 s apart and in order, counted from when
  they happen, whatever Redis does. If Redis answers with an error or not
  within 2 s, the shard identifies with that spacing only (logged once until
  Redis answers again). Each process still keeps the daily session start
  limit for its own shards.
- With `TOPGG_TOKEN` (a top.gg project token) the process that runs shard 0
  posts the bot's stats to top.gg (`PATCH
  https://top.gg/api/v1/projects/@me/metrics`, `Authorization: Bearer
  <token>`) every `TOPGG_INTERVAL_SECS` (900 by default, at least 60), the
  first time one interval after the start: `{"server_count", "shard_count"}`,
  the number of guilds in the state cache (`SCARD guild_keys`, shared by
  every process, guilds in an outage included) and the shard total. It needs
  `STATE_ENABLED` (a configuration error without it). An empty cache is not
  posted, as 0 would replace the real count. A failed post (no answer within
  30 s, or a status other than 2xx) is logged and not retried; a 429 holds
  the next post back for its `Retry-After` header or `retry-after` body field
  in seconds (an hour when it has neither, at most 6 hours), if that is
  longer than the interval.

### Tests

```bash
scripts/test.sh
```

Starts Redis and LavinMQ in Docker and runs `cargo fmt --check`, clippy,
rustdoc (warnings are errors) and all unit and integration tests. Plain
`cargo test` runs the unit tests and skips the integration tests unless
`TEST_REDIS_URL` / `TEST_AMQP_URL` are set (`REQUIRE_SERVICES=1` turns a
missing service into a failure). The broker outage tests also need
`TEST_AMQP_HTTP`, the address of LavinMQ's management API (e.g.
`127.0.0.1:15672`).

`tests/repo_files.rs` reads the repository's own files and fails on a change
no build step catches: a vendored twilight crate that is no longer the one
built (an unused `[patch.crates-io]` entry only warns), a patch hunk without
its marker or a `PATCHES.md` naming something that does not exist, a second
rustls in `Cargo.lock`, and in CI an action not pinned to a commit, a
checkout that keeps the token or a job without a timeout.

CI (`.github/workflows/docker.yml`) runs the same checks on every push and
pull request on GitHub-hosted runners, as separate jobs (format; clippy and
rustdoc; tests), with Redis and LavinMQ as service containers. A coverage job
runs the tests under `cargo llvm-cov`, adds the per-file line coverage of
`src/` to the run's summary, lists the lines no test runs in its log,
uploads `lcov.info` as an artifact and fails when the line coverage of `src/`
drops below 97%. The image is only built and published, also on a
GitHub-hosted runner, for pushes to `main` and tags, after the format, clippy
and test jobs passed. Once a push to `main` has published its image, the
deploy job POSTs the Portainer service webhook in the `DEPLOY_WEBHOOK_URL`
secret, which redeploys the swarm service onto `:latest`; tags do not deploy.
Actions are pinned to commits and kept current by
Dependabot (`.github/dependabot.yml`), which also proposes crate updates
except for the twilight crates.

### Vendored crates

Both are used through `[patch.crates-io]` in `Cargo.toml`; to upgrade twilight,
re-apply the patches each `PATCHES.md` lists.

- `vendor/twilight-model` is twilight-model 0.17.1 with a few patches (see
  [`vendor/twilight-model/PATCHES.md`](vendor/twilight-model/PATCHES.md)).
- `vendor/twilight-gateway` is twilight-gateway 0.17.1 with one patch: a
  4007/4009 close drops the session, so the shard identifies anew instead of
  resuming the dead session forever (see
  [`vendor/twilight-gateway/PATCHES.md`](vendor/twilight-gateway/PATCHES.md)).
