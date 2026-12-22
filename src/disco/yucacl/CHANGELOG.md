# Changelog

FireYuca: Firedancer with the yucacl tile (`src/disco/yucacl/`), the leader as a client of the Yuca block builder.

Every release is a version `v<Firedancer>+fireyuca.N`, the upstream Firedancer release it is built on and the
client's release on it: its section is `## v<Firedancer>+fireyuca.N (date)`.

## v26.11.5+fireyuca.1 (2026-12-22)

The client of v26.11.4+fireyuca.3 on upstream Firedancer v26.11.5 (7494543f23). The client, its configuration and its
protocol are unchanged, and the builder needs no new version. The config needs no change, and the tiles and the huge
and gigantic pages are those of v26.11.4+fireyuca.3.

### Upstream

- Handle additional socket errors in the IP echo server and HTTP server.
- Optimize pruning of inactive stake delegations.

### Gates

- Not built for this entry: the release binaries. Not run on a validator, nor against a builder.

## v26.11.4+fireyuca.3 (2026-12-17)

v26.11.4+fireyuca.2 with the leader telling the builder more about each slot and sending it this validator's own
transactions, pack taking back a leader window the builder sends nothing for, the leader's own transactions kept
in pack instead of dropped, and pack running a later batch ahead of one that waits on a conflict. The protocol
grows only by additions a builder asks for: each new message goes only to a builder whose heartbeat announces it,
so a builder that predates this release needs no change and sees none of it. No config key is new;
`bundle_streams` defaults to 4. `README.md`, A leader slot, is the operator's side.

### Scheduling

- Pack no longer holds every batch behind one that waits for an account in use by work in flight. A later batch for the
  same slot runs ahead if it shares no account with any batch before it that either of them writes, and leaves room in
  the block for each of them; the batches that share an account keep the builder's order, so the block and every result
  are those of that order. Pack looks at the 8 batches behind the first one (while those it passes use at most 512
  accounts), once per change, not per loop iteration. As before, a batch that does not fit the block, is not ready, or
  is for a later slot holds every batch behind it. The builder needs no change: what it relies on, a batch answered
  before a later one that conflicts with it runs, still holds.
- A leader window the builder sends nothing for is no longer an empty block. When no batch for a slot the builder
  owns has come 40 ms after the slot opened, pack takes back the rest of the slot and of its leader
  window and packs them itself, as with no builder. The builder's batches for those slots, pending or late, are
  answered `OUTSIDE_LEADER_SLOT` and never run, and the yucacl tile sends no more `LeaderState` for them. The status
  word stays: the next leader window is the builder's again, from its first slot.
- The leader's own transactions (neither a bundle member nor the builder's) that arrive while the builder owns the
  block are kept in pack, unscheduled, instead of dropped: a slot pack packs itself, after a hand-back or a slot
  taken back, runs them. They cannot hold back a batch: a batch's insert evicts them for room (never the reverse),
  the bundle limit counts bundles only, and client mode schedules no transaction of them.
- Stock pack never schedules a Yuca batch: one for a later slot that waits in pack while pack packs a slot itself no
  longer sits at the head of its bundles.
- A batch for a leader slot that is not its builder's (the builder became active, or replaced the other, during it)
  is answered `OUTSIDE_LEADER_SLOT` instead of `CONTAINER_FULL`, as AgaveYuca answers it.

### Protocol

- `capabilities`, a bit mask, in `AuthProof` (field 5, what the client can send) and `BuilderHeartBeat` (field 3,
  what the builder takes): `0x1` `ForwardedTransactions`, `0x2` `ClientSlotReport`.
- `ForwardedTransactions` (`ForwardBundlesMessage` member 3): the leader's own transactions, the ones pack keeps out
  of the block while the builder owns it, read from dedup's output through the builder's leader window and sent to
  the active builder, up to 32 and 16 KiB a message, each of 1 to 4096 bytes, with its source and its age. The
  window opens 20 slots before the leader window, where a stock Agave leader starts holding its flow (replay names
  the next leader slot at most 20 slots ahead, while the builder holds the block: until that slot's first
  `LeaderState`, at most 400 ms for each slot to it and one more), or else with the first `LeaderState` of a slot
  the builder owns, and ends with the last slot of that leader window, or 400 ms past the end of a slot whose next
  one never opens; outside it nothing is read, and at its end what still waits is dropped. Best effort: dedup never
  waits, 16384 wait at most (any 16384 of up to 1232 bytes, at least 4928 of 4096 bytes) and a newer one evicts the
  oldest, simple votes are not sent. Pack keeps each of them, unscheduled.
- `ClientSlotReport` (`SchedulerMessageV0` member 8): about 1 s after each leader slot a builder owned to its end,
  what the leader counted in it, and up to 32 sampled signatures of the transactions pack kept out of the block
  (first signature byte below 4, 1 in 64). Field 2, `local_held`, counts those by source. Fields 17
  `held_outside_sampled` and 18 `held_outside_sigs` give the same sample of the Block Engine packets kept out
  between leader windows while the forward window was closed, none of them sent to the builder, in the report of
  the next leader window's first slot.
- `AtomicTxnBatchResult` fields 6 `leader_not_ready_us` and 7 `leader_head_us`: where the batch waited at the head
  of pack's queue, on the leader or on the block.
- `ForwardedBundle` fields 5 `be_rx_delay_us` and 6 `hold_us`: the bundle's age at this validator.

### Metrics

- `pack_yucacl_local_dropped` is now `pack_yucacl_local_held`: it counts the transactions kept out of the builder's
  block, no longer dropped. Its single `transaction` label is replaced by the transaction's source (`other`,
  `quic`, `udp`, `gossip`, `block_engine`, `own_send`) and when it came against this validator's leader windows, by
  replay's slot and next leader slot, as `<source>_<when>`: `before` (up to 20 slots before the next window),
  `in_window`, `after` (past the window, more than 20 slots before the next, or none known). A dashboard that reads
  the old name needs the new one and the sum over the labels.
- New: `pack_yucacl_local_lead_nanos`, for each QUIC transaction and Block Engine packet kept outside the leader
  window, its time to the next window's first slot (in 200 ms slots, at most 20).
- New: `yucacl_local_txn`, the copies for the builder by what became of them, `yucacl_txn_send_blocked`, the
  messages of them a send window or the connection held back (`stream_window`, `conn_window`, `busy`), and
  `yucacl_slot_report`, the slot reports by what became of them.
- New: `pack_yucacl_reclaim` (`no_batch`, `window`), the leader slots pack took back from a builder that sent
  nothing, and a `reclaimed` label on `yucacl_leader_state`, `yucacl_batch_rx` and `yucacl_healthy_leader_slot`.
- New: `pack_yucacl_overtake`, the searches for a batch to run ahead by what came of them. The labels of
  `pack_yucacl_head_conflict` keep their names and now say what the first search of each wait found: `next_runnable`
  counts the waits a batch ran ahead of.

### Topology

- The yucacl tile reads `dedup_resolv` and `replay_slot` (both unreliable) and a new link from pack, `yucacl_slot`,
  and its workspace grows by about 20 MiB for the transactions waiting. Run `firedancer configure init all` before the
  first start on this release, as for any release that changes the links.

### Configuration

- `[tiles.yucacl] bundle_streams` defaults to 4 (was 1), the most the builder takes by default. A config that sets
  it keeps its value; the range is still 1 to 4.

## v26.11.4+fireyuca.2 (2026-12-15)

v26.11.4+fireyuca.1 with snapshot production that does not stop the root, and the snapshots advertised on gossip.
The client, its configuration and its protocol are unchanged, and the builder needs no new version. A validator that
does not produce snapshots needs no config change. `README.md`, Serving snapshots, is the operator's side.

### Snapshot production

- In upstream v26.11.4 the root stops while a snapshot is written. Here the accounts database keeps the account
  versions a new root supersedes until the snapshot has written them, and replay releases the bank of the snapshot's
  slot once the manifest and the status cache are written. Incrementals read their delta at the snapshot's generation,
  and compaction goes on in the partitions the snapshot does not read.
- A snapshot that cannot finish is aborted end to end, file discarded, and the validator goes on: past the keep
  budgets, below the free space minimum of the snapshots filesystem, or on a write that fails for lack of space.
  Replay retries a failed full after `retry_blocks` blocks, doubled per failure up to the full interval.
- New `[snapshots]` keys: `max_keep_accounts` (4,000,000) and `max_keep_gib` (32), the versions one snapshot may keep;
  `retry_blocks` (1000, at least 1); `min_free_gib` (4).
- Metrics: `replay_is_snapshot_root_held`, `replay_snapshot_root_held_nanos` and a warning past 10 s held;
  `snapmk_snapshot_aborted` and `replay_snapshot_failed` by reason and type; `accdb_snapshot_keep_*`,
  `accdb_snapshot_sweep_*` and `accdb_compaction_held_by_snapshot`.
- From upstream Firedancer main, not in v26.11.4: the account database's asynchronous root and purge, cache and
  eviction work and the snapshot compressor's changes that the above is built on; snapsv resets the key sentinel on
  every request and refreshes its idle timeout when a request completes (#12714, #12750); snapmk renames a recycled
  snapshot before truncating it (#12749); backup checks rooted again after the map walk (#13047) and no longer counts
  HTTP received bytes twice.

### Downloading and advertising snapshots

- From upstream main: with `[snapshots.server]` enabled, gossip pushes the node's SnapshotHashes and puts its RPC port
  in its contact info, and RPC redirects a snapshot download to the snapshot server (#12764). The port is advertised
  only when RPC and the snapshot server both listen on an IPv4 address that is not loopback; upstream's RPC default,
  `127.0.0.1`, advertises nothing.
- From upstream main, on the loading side: a redirect to another port is followed (#12804), configured snapshot
  servers are never blacklisted (#12809), and failed HTTP peers leave the selector.

### Gates

- clang 21 (`MACHINE=linux_clang_zen4`): `firedancer`, `firedancer-dev` and every unit test build with no warning,
  and so does each of the release's own commits and the upstream ones whose conflicts were resolved. `make check`
  passes and the metrics generator leaves the tree unchanged.
- Full unit test suite: 339 of 378 pass, the 20 `*yucacl*` tests among them. The other 39 stop at their workspace,
  which needs more locked memory than the host allows; `test_snapin_tile` is among them, and so is
  `test_replay_tile`, outside the suite. The snapshot tests that run pass: `test_snap_keeps`, `test_snap_roundtrip`,
  `test_replay_snapshot`, the snapmk, snaprd, snapzp, snapsv, snapct and snapld tiles, `test_sshttp`, `test_keyguard`
  (the SnapshotHashes signature) and the gossip tests. The accounts database's RaceSan tests pass: 39 cases, and 6
  for the kept versions.
- Not built for this entry: the release binaries. Not run on a validator, nor against a builder.

## v26.11.4+fireyuca.1 (2026-12-14)

The client of v26.11.3+fireyuca.1 on upstream Firedancer v26.11.4 (70e9a14de). The client, its configuration and its
protocol are unchanged, and the builder needs no new version. The config needs no change, and the tiles and the huge
and gigantic pages are those of v26.11.3+fireyuca.1.

### Block size

- Upstream's one change is `[tiles.pack] max_block_size_kib`, a cap on the size of the blocks this validator produces.
  Smaller blocks reach the other validators more reliably, but hold fewer transactions.
- The default is 8000 KiB, so this release produces smaller blocks than v26.11.3+fireyuca.1 unless you change it: at
  most 5.9 MB of transactions and entry headers a block. `max_block_size_kib = 0` sets the protocol limit, 14.5 MB. A
  value from 1 to 300 stops the boot, and one above the protocol limit is lowered to it with a warning.
- The cap holds for the blocks the builder builds too. The builder is not told the cap: once the block is full, each
  further batch is answered NotCommitted with the block cost error, the batches that fitted stay in the block, and the
  slot stays the builder's to its end. `pack_yucacl_batch_dropped{yucacl_pack_drop="does_not_fit"}` counts them.

### Gates

- clang 21 (`MACHINE=linux_clang_zen4`): `firedancer`, `firedancer-dev` and every unit test build with no warning. The
  20 `*yucacl*` tests pass, and pass again under ASan and UBSan. `test_pack_tile_yucacl` covers the cap: a block
  filled to it, the batches past it answered, the next slot. Pack's schedule without the client is upstream
  v26.11.4's (`test_pack_yucacl_stock`). The client's fuzz corpus replays clean and the metrics generator leaves the
  tree unchanged.
- Full unit test suite: 335 of 374 pass. The other 39 stop at their workspace, which needs more locked memory than the
  host allows; `test_replay_tile` and `test_motor_tile` are among them.
- Not built for this entry: the release binaries. Not run on a validator, nor against a builder.

## v26.11.3+fireyuca.1 (2026-12-09)

The first release: the Yuca client on upstream Firedancer v26.11.3 (de09275da), which is full Firedancer and runs
Alpenglow only. `README.md` is the operator's guide, with every metric. The source and the releases are in
`https://github.com/yuca-gg/fireyuca`: branch `v<Firedancer>+fireyuca`, tags `v<Firedancer>+fireyuca.N`.

### Requirements

- `[tiles.yucacl] enabled = true` (off by default) needs block production (`[layout] enable_block_production =
  true`); the validator refuses to boot without it, and `firedancer mem` refuses the config.
- `[tiles.yucacl] builders` names one or two builders in order of preference, the primary and the secondary, each
  `host:port` speaking plaintext gRPC, resolved once at boot. A malformed address, https and the same builder written
  twice are refused at validation, so `mem` and `configure` report them; an address that resolves to 0.0.0.0, a
  multicast or broadcast address, or to the other builder's address is refused when the tile boots.
- `[tiles.yucacl] bundle_streams` (1 to 4, default 1): the ForwardBundles streams each session opens for the Jito
  bundles it forwards.
- The bundle tile (`[tiles.bundle]`, the Block Engine) is optional. Without it the validator boots with a warning
  (`[tiles.yucacl] without [tiles.bundle]: no Block Engine bundles and no tip crank; the builder builds from its TPU
  only`), and the builder takes the block as soon as its session is active.
- The tile is one more tile, a row of the auto layout's class table after the bundle tile. `firedancer-dev mem` on
  `default.toml` with `mainnet-jito.toml`'s gossip entrypoints and Block Engine, `[tiles.yucacl]` enabled for one
  builder and `[layout] affinity = "f200"`: 56 tiles, 136 gigantic and 3632 huge pages (without the tile 55 tiles and
  3600 huge pages).

### Sessions

- One session per builder, each with its own connection: GetAuthChallenge, a proof signed by the sign tile with the
  identity key, then the scheduler stream, live at the builder's first BuilderHeartBeat. A ValidatorHeartBeat every
  5 s, a Pong for each Ping, GetBuilderConfig every 5 s. A session reconnects after a randomized backoff (0.125 s at
  first, at most 1 s) when its connection breaks, a call goes 5 s unanswered, the stream ends, or no BuilderHeartBeat
  comes for 6 s.
- The sign tile signs one payload for the client and nothing else: sign role `FD_KEYGUARD_ROLE_YUCACL` (12), the label
  `X_OFF_CHAIN_YUCA_V1` with its NUL (20 bytes) then the 46 byte challenge, 66 bytes, raw Ed25519.
- The active session is the first healthy one whose last BuilderHeartBeat does not say standby; the primary when both
  build, none when both are standby or down. Switching between the builders needs no reconnect.
- The protocol is YucaApi v1, as the builder speaks it. Each session's `AuthProof` sets `holds_later_slot_batches`
  (below), and each result carries `leader_residence_us` and `leader_queue_us`, the batch's arrival to its result
  being encoded and to pack's first decision on it, on the leader's clock.
- In the performance scheduler mode the tile polls its builders' sockets itself; in the efficient mode it parks and
  the waker tile wakes it.

### Leader slots

- While leader, the client sends the active builder the slot pack packs (`LeaderState`: the slot, the CU left, the
  time left, at most 2 s, and the parent it builds on, slot and block id), at once on a new slot and then at most
  every 5 ms when it changes. Firedancer leads only from ParentReady, so the parent's block id is always known when
  a leader slot opens.
- The builder's batches go through verify, dedup, resolv and pack, which, while the builder owns the block, schedules
  only them, strictly in the order they came, an atomic batch whole in one microblock, and drops the validator's own
  transactions. A batch runs only in the slot it is for. With the bundle tile, the tip crank names the block builder
  the Block Engine last reported.
- A batch for a later slot at most a leader window (4 slots) ahead waits for it, past the end of the current slot,
  and holds the batches that came after it meanwhile. The client says so in its proof (`holds_later_slot_batches`),
  so a builder may send a slot's batches before its `LeaderState`.
- A batch is answered once: refused on arrival (not the active builder, a slot already over, over 5 transactions,
  one over the MTU, mixed `revert_on_error`, empty, no room among the 1024 transactions waiting), by pack (refused, a
  duplicate, evicted, its slot over), failed at execution, or committed once its entry went to shred. A batch that
  does not fit the block holds the queue while cost in flight could make room, then is answered NotCommitted with the
  cost error. The results go to the builder up to 64 a message, a COMMITTED only after every answer the leader
  decided before it. When a builder stops building (it goes away, turns standby or is replaced), what it sent that
  pack has not scheduled is dropped unanswered; what was scheduled is still answered.
- A session closes rather than leave its builder waiting for an answer: an earlier answer that does not reach the tile
  within 1 ms, or a result with no room in its session's queue of 2048 for 100 ms. A session that closes drops the
  results owed to it.
- With the bundle tile, no builder takes the block before the Block Engine has reported a block builder (warned once,
  `yucacl: no block builder from the Block Engine`); the last one reported stays in use.
- A slot belongs to the builder that owns the block when the slot opens. A builder that becomes active, or replaces
  the other, during a leader slot builds from the next one; after any change of the active session, pack packs the
  rest of the slot under way.
- While a builder is active, gossip advertises its TPU and TPU forwards as this validator's (kept 5 s through a moment
  with no active session, then this validator's own again), the shred tiles also send this validator's shreds to its
  shred receivers, and the Block Engine's bundles are teed to it. When a builder takes the block, pack deletes its
  pending Block Engine bundles; those that reach pack while the builder owns the block are kept, behind its batches,
  and go to pack's own blocks once the block is back with pack.
- Upstream's pre-rotation bundles (the 16 best tipping bundles that arrive past the end of the leader window, kept for
  the next one) stay out of the builder's block: a Yuca batch never is one, and Yuca-only scheduling never falls back
  to one.

### Identity and hot spare

- An identity switch, by set-identity or by upstream's failover (`firedancer failover promote`, `failover takeover`),
  halts the tile with the other signers and closes both sessions; once the new key is in place the tile reconnects at
  once and proves the new identity. A leader slot that opens before a session under the new identity is active is
  pack's.
- A hot spare runs the tile enabled with the same builders. Under an unstaked identity the builders list, its
  sessions stay up doing nothing until the identity moves to it; under a junk key its proofs are refused until then.

### Runtime control

- `firedancer set-yucacl [--enable|--disable] [--builder <0|1>] [--url <host:port>]` and `firedancer get-yucacl`
  (also in `firedancer-dev`), attached to the running validator as set-identity is. `--disable` closes both sessions,
  gives the block back to pack and advertises this validator's own TPU at once; `--enable` connects again; `--url`
  moves a builder, `--builder 1` adds a secondary to a client booted with one. A request is applied whole or not at
  all. The tile boots enabled; a change lasts until the next restart, and a disabled tile stays disabled through an
  identity switch.

### Observability

- The metrics group `Yucacl` (`yucacl_*`), and `pack_yucacl_*` and `motor_yucacl_*`, all with telemetry off: session
  state and role, connections and why they closed, HTTP/2 PING round trips and each connection's `TCP_INFO`,
  heartbeats, the leader states sent, the TPU advert, batches and results by outcome, the batches' arrival against
  their slot's end, pack's per batch and per slot timings, and where a batch's wait went.
- Housekeeping warns `yucacl: no builder session in the last 30 seconds` every 30 s while no session is healthy (not
  while disabled), and logs an INFO line per leader slot.
- The GUI shows the builder's transactions with source `yuca` and counts them in its waterfall.
- The release binaries' build info (`fd_log: build info` at boot) is the release tag, the machine target and the
  build date; it names nothing of the machine that built them.

### Outside the tile

- Gossip announces this validator's client id as 17, `FireYuca`, in place of upstream's 5, `Firedancer`, whether or
  not `[tiles.yucacl]` is enabled, and the keyguard signs this validator's ContactInfo only with id 17. RPC
  `getClusterNodes` names a peer's id 14 `FrankenBAM`, 17 `FireYuca` and 18 `AgaveYuca`. The GUI's frontend,
  upstream's prebuilt bundle, names ids up to 14 and none for 17 or 18.
- replay's `became_leader` names the bank the leader builds on (slot and block id).
- motor answers the builder's committed batches once their entry went to shred, and a batch of a slot motor no longer
  leads as POH_TIMEOUT.
- With `development.event.report_transactions`, the event tile skips the builder's transactions.

### Gates

- clang 21 (`MACHINE=linux_clang_zen4`): the 20 `*yucacl*` unit tests and `test_keyguard`, `test_sign_tile`,
  `test_rpc_tile`, `test_admin_tile`, `test_replay_leader_parent` and `test_grpc_client` build with no warning and
  pass. `test_replay_tile` stops at its workspace (2 GiB locked, the host allows 8 MiB). The metrics generator
  leaves the tree unchanged.
- Not built for this entry: the full unit test suite and the release binaries. Not run on a host, nor against a
  builder.
