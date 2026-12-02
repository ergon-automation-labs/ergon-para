# bot_army_para

The PARA knowledge base (Projects / Areas / Resources / Archive) as a
NATS service. All filesystem writes go through a safety layer: prefix
allow-list, size caps, and an atomic write contract — plus a
write-token auth path and leader election so exactly one node serves
writes at a time.

## Subjects

| Subject | Direction | Purpose |
| --- | --- | --- |
| `para.fs.write` | request | safe file write (prefix allow-list, 2MB cap, schema v1.0) |
| `para.fs.read` / `.list` / `.search` | request | filesystem reads |
| `para.capture.append` | request | append a capture to inbox |
| `para.note.route` | request | route a note to its PARA bucket |
| `para.digest.generate` | request | generate a digest |
| `para.auth.get_write_token` | request | obtain a write token |
| `para.system.config` | request | service configuration |

## A request is journaled, then answered in a task

Two things happen to every request, in this order:

1. **Journaled.** It is published to the `PARA_JOURNAL` JetStream stream
   (`para.journal.req`, 30 days, file storage) with `x-para-subject`,
   `x-para-reply-to`, `x-para-node` and `x-para-at` headers. Core NATS
   request/reply loses a request completely if the bot is restarting or
   busy — the caller only sees a timeout and the write never happened
   anywhere. The journal means the intent is on disk even when the answer
   is not. Recording is **best effort**: if JetStream is unavailable the
   request is still served, because an audit trail must not become a new
   single point of failure. The entry goes to its own subject, so a stored
   request can never echo back and execute twice.

2. **Dispatched.** It is handed to a task under
   `BotArmyPara.RequestTaskSupervisor` (max 50), which runs the handler and
   publishes the reply. The consumer GenServer never touches the filesystem,
   so one slow read no longer delays every request behind it. A saturated
   supervisor answers `unavailable` immediately instead of going quiet.

## Writes are applied from the journal, twice if needed

`para.fs.write`, `para.capture.append` and `para.note.route` are journaled and
answered by `BotArmyPara.Journal.Worker` — a durable push consumer
(`para_worker`) that acknowledges an entry **after** the write landed. A bot
that dies mid-write therefore leaves the entry unacknowledged, and JetStream
hands it back on restart. Recovery is a consequence of where the ack happens,
not a separate repair job.

`BotArmyPara.Journal.Replay.policy/3` decides what a delivered entry means:

- first delivery → apply, whatever it is (that is the request);
- redelivery of an idempotent write (`mode: "write"`) or a read → apply again;
- redelivery of an append (`mode: "append"`, `para.capture.append`,
  `para.note.route`) → park on `para.journal.parked`, inside the stream, with
  the reason and the body.

Parking appends is the point: a duplicated note is a real cost. Parking every
append would be a worse bug than a duplicate, which is why the first delivery is
never judged.

**Limits, stated plainly.** A handler slower than `ack_wait` (30 s) can be
redelivered while it is still running; for an idempotent write that is harmless,
for an append it surfaces as a parked duplicate-looking notice. After
`max_deliver` (5) the server stops handing an entry out and it sits unacked —
visible as `num_pending > 0` on `$JS.API.CONSUMER.INFO.PARA_JOURNAL.para_worker`,
which is the number to watch. Nothing rewrites a file to a previous state: this
replays *requests*, it does not undo them.

Reads stay on the fast path (task, no journal at all): losing a read costs a
retry and no data, and a journaled read would be executed a second time by the
worker.

Order between two concurrent requests to the same file is **not** promised;
every current caller is synchronous request/reply, so none of them notice.
Read a journal entry back with `nats stream view PARA_JOURNAL --last 5`
(read-only; the write path is the subjects above).

## Architecture

- `para_fs` — safe writes (atomic, prefix-gated, size-capped)
- `para_notes` — note routing
- `search_worker` — filesystem search
- `nats/requests` — journal + task dispatch for every request
- `journal` — the durable request record (`PARA_JOURNAL`)
- `nats/consumer` — registrations + handlers; leader election via
  `PARA_NODE_ROLE` (standby→primary flip re-registers)
- `pulse_publisher` — `system.health` pulses
- `http_client` — outbound HTTP

## Auth contract

Auth is **env-gated and optional**:

- `PARA_FS_WRITE_TOKEN` unset → all operations are public.
  `para.auth.get_write_token` answers with `ok: true`,
  `auth_required: false`, `write_token: null` — **clients must treat a
  null `write_token` as "proceed without a token"**, not as a failure.
- `PARA_FS_WRITE_TOKEN` set to a non-empty value → every request must
  carry a matching `auth_token` field; requests without it (or with a
  wrong one) are rejected with `code: "auth_error"`.

Clients that want to be auth-ready request a token via
`para.auth.get_write_token` and echo it in `auth_token` only when one
was handed out (e.g. `bot_army_gtd` para_exporter, `bot_army_skills`
bridge_health_snapshot, `bot_army_wife_care` para_digest). Clients that
never send a token work while auth is off; if you enable
`PARA_FS_WRITE_TOKEN`, every para writer must fetch and echo the token
first.

## Development

```sh
mix deps.get
mix test
make publish-release
```

`config/runtime.exs` reads `NATS_HOST` / `NATS_PORT` at boot via
`ConfigLoader` so releases never bake in the dev broker.