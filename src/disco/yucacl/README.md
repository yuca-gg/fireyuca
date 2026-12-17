# yucacl

FireYuca is Firedancer with the yucacl tile. The tile runs this validator's leader slots as a client of the Yuca
block builder, over the YucaApi v1 protocol: while a builder is active it schedules the block, and this validator
executes what it sends. Product branch `v26.11.4+fireyuca`, releases `v26.11.4+fireyuca.N`, in
`https://github.com/yuca-gg/fireyuca`; what changed is in `CHANGELOG.md`.

Upstream v26.11 is full Firedancer and Alpenglow only: there is no Frankendancer build, no Tower, no poh tile and no
vote transaction, and `[consensus] alpenglow` is ignored with a warning (`ignoring deprecated config option`). Motor
ends the leader's blocks and answers the builder. Firedancer leads only from ParentReady (it has no fast leader
handover), so the parent's block id, a double merkle root, is always known when a leader slot opens. After a restart
it gives up a leader window the cluster already holds a block of (`replay_leader_window_already_produced`).

The build announces gossip client id 17, `FireYuca`, with or without the tile.

## Running it

### Prerequisites

The host is the one upstream Firedancer asks for: `book/guide/getting-started.md` gives the hardware (24 cores and
256 GB of RAM at least), the kernel (Linux 4.18 or newer) and the two users, and `book/guide/initializing.md` the
host setup. In short:

- Start `firedancer` as root, or with the capabilities the book lists. It drops to the `user` of the config, which
  should have no privilege, once it booted.
- `firedancer configure init all --config <config.toml>`, as root, reserves the huge and gigantic pages and sets the
  sysctls. Run it again after every reboot, before `firedancer run`.
- `firedancer mem --config <config.toml>` prints the tiles and the pages a config needs. The tile is one more tile:
  with it, the config the changelog measures takes 56 tiles and 3632 huge pages, against 55 and 3600 without. A fixed
  `[layout] affinity` string needs one more entry for it, or the validator refuses to boot (`only provides for N
  cores`).
- The release binaries are dynamically linked against glibc and need 2.38 or newer.

The client itself needs nothing more on the host: no key but the validator's identity, which signs the builder's
challenge through the sign tile, and no listening port.

### Install

Each release on `https://github.com/yuca-gg/fireyuca/releases` carries three builds of the `firedancer` binary and a
checksum file. Pick the build for the CPU:

| Asset | Runs on |
|---|---|
| `firedancer-linux-amd64-zen5` | AMD Zen 5 only (`-march=znver5`) |
| `firedancer-linux-amd64-zen4` | AMD Zen 4 and Zen 5 (`-march=znver4`) |
| `firedancer-linux-amd64` | any x86-64 CPU with AVX2 (`-march=haswell`) |

`lscpu` names the CPU. A build run on a CPU older than the one it is for uses instructions the CPU lacks.

```sh
gh release download 'v26.11.4+fireyuca.3' -R yuca-gg/fireyuca \
    -p firedancer-linux-amd64-zen4 -p 'fireyuca_26.11.4+fireyuca.3_checksums.txt'
sha256sum -c --ignore-missing 'fireyuca_26.11.4+fireyuca.3_checksums.txt'
install -m 0755 firedancer-linux-amd64-zen4 /usr/local/bin/firedancer
firedancer version
```

`firedancer version` prints `26.11.4` and the commit the binary was built from. To build from source instead, check
the tag out and follow the book (`./deps.sh`, then `make -j`).

### Configure

The builder's operator gives you the address of each builder, `host:port` (the builder listens on TCP 18200 unless
its `[yuca] port` says otherwise). Give them, for each validator that connects:

- its identity public key. A builder admits only the identities on its allowlist (`[yuca] validators`, at most 16)
  and answers any other `validator is not in the allowlist`;
- the IP address it connects from, for the builder's firewall, which should let in only the leaders' validators.

Then add the tile to the validator's config:

```toml
[tiles.bundle]                 # optional, the Block Engine: see below
    enabled = true
    # url, tip accounts and commission as in upstream's mainnet-jito.toml

[tiles.yucacl]
    enabled = true
    builders = ["builder-a.example.com:18200", "builder-b.example.com:18200"]
```

| Key | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Run the tile. It boots connecting to the builders. |
| `builders` | `[]` | One or two builders, `host:port`, a hostname or an IPv4 address, the primary first. Each is resolved once, at boot. |
| `bundle_streams` | `4` | ForwardBundles streams per session for the Block Engine's bundles, 1 to 4. The builder takes up to its own `[yuca] bundle_streams` (4 by default) and refuses more. |

The connection is plaintext gRPC over TCP: there is no TLS, on either side. The identity's signature of the builder's
challenge authenticates the validator when a session opens; nothing authenticates the builder or protects what the
two exchange after that, so the path between them should be a private one, or one the two firewalls restrict to each
other.

Upstream's `[tiles.pack] max_block_size_kib` (8000 by default, 0 for the protocol limit) caps the builder's blocks as
it caps pack's own. The client does not send the cap to the builder: once the block is full, each further batch is
answered with the cost error (`WOULD_EXCEED_MAX_BLOCK_COST_LIMIT`) and counted in `pack_yucacl_batch_dropped`
`does_not_fit`, and the slot stays the builder's to its end.

The validator refuses to boot, and `firedancer mem` refuses the config, with `[tiles.yucacl] enabled = true` unless:

| Requirement | Refusal |
|---|---|
| Block production: `[layout] enable_block_production = true` (the default) | `` `tiles.yucacl.enabled` needs `layout.enable_block_production` `` |
| One or two builders in `builders` | `` `tiles.yucacl.builders` names no builder `` |
| No `https://` in a builder's address | `` `tiles.yucacl.builders` `<url>`: the builder speaks plaintext gRPC, not https `` |
| Two builders that differ, by name and by resolved address | `` `tiles.yucacl.builders` names the same builder twice ``, `` [tiles.yucacl] builders `<a>` and `<b>` are the same builder <ip:port> `` |
| An address that resolves to a usable IPv4 address | ``[tiles.yucacl] builders `<url>`: cannot resolve `<host>` ``, `` ... is no builder address (0.0.0.0, multicast or broadcast) `` |
| `bundle_streams` from 1 to 4 | `` `tiles.yucacl.bundle_streams` must be in range [1,4] `` |

The first checks are in `fd_config_validate` (`src/app/shared/fd_config.c`); the tile resolves the addresses when it
boots (`fd_yucacl_tile.c`).

The bundle tile (`[tiles.bundle] enabled = true`, the Block Engine) is optional. Without it the validator boots with a
warning from `fd_topo_initialize`, once at boot (and once in each command that reads the config, such as `mem`):
`[tiles.yucacl] without [tiles.bundle]: no Block Engine bundles and no tip crank; the builder builds from its TPU
only`. The builder then takes the block as soon as its session is active, pack runs its batches with no tip crank,
and no Block Engine bundle reaches pack or the builder: the builder's transactions come only through its own TPU,
which gossip advertises as this validator's (`yucacl_bundle_tile` 0).

### Network

The tile opens what it needs itself; this validator listens on nothing new.

| Direction | Protocol | Peer | What |
|---|---|---|---|
| out | TCP | each builder's `host:port` (18200 by default) | The session: one connection per builder, kept at all times |
| out | UDP | the active builder's shred receivers | This validator's shreds, in addition to what it sends the cluster, while a builder is active |

The builder's side lets this validator's IP in on its YucaApi port. The other ports are upstream's (`default.toml`).
While a builder is active, gossip advertises the builder's TPU and TPU forwards as this validator's, so the cluster
sends this validator's transactions to the builder, and pack keeps out of the builder's block what still arrives
here that is neither a bundle member nor the builder's: on this validator's own TPU, over gossip, from the Block
Engine outside a bundle, or sent by this validator itself (`pack_yucacl_local_held`, by source and when). Pack holds
them for a slot it packs itself, and a builder that takes them gets a copy of each (The leader's own transactions,
below).


### Check that it works

`firedancer get-yucacl` on the validator's host prints the client's state, one `key=value` a line:

```
enabled=true
url0=builder-a.example.com:18200
addr0=203.0.113.10:18200
state0=healthy
standby0=false
url1=builder-b.example.com:18200
addr1=203.0.113.11:18200
state1=healthy
standby1=true
active=0
tpu_advert=builder
tpu=203.0.113.10:9001
tpu_fwd=203.0.113.10:9001
```

A session is `disconnected`, `connecting`, `authenticating`, `live` (the builder accepted the proof) or `healthy`
(live, and its config arrived). `active` is the builder that builds, `none` if no builder does. `tpu_advert` is `own`,
`pending` (a builder's, gossip has not taken it yet) or `builder`. `tpu` and `tpu_fwd` are the base ports the builder
gave: gossip advertises the QUIC ports, 6 above.

In the log (`[log] path`; stderr shows NOTICE and above, the file INFO too), a boot that works has these lines:

```
yucacl: session with the primary builder 203.0.113.10:18200 live, active
yucacl: the Block Engine reported a block builder
yucacl: building with the primary builder 203.0.113.10:18200, from the next leader slot
yucacl: advertising the builder's TPU 203.0.113.10:9001, forwards 203.0.113.10:9001
yucacl: sending this validator's shreds to 1 builder shred receivers
yucacl: the builder 0 builds the block, from the next leader slot pack opens
```

The Block Engine line comes only with the bundle tile, whenever its first report arrives. Each leader slot then
logs one INFO line, with the transactions the builder sent for it and when the first arrived against the slot's end
(negative is before it): `yucacl: slot <slot>: <n> builder transactions, the first <t> us from its end`, or
`yucacl: slot <slot>: no builder transaction`.

On the metrics endpoint (`curl -s http://127.0.0.1:7999/metrics | grep yucacl`, `[tiles.metric]`), with a builder
active:

| Metric | Healthy |
|---|---|
| `yucacl_state{yucacl_session="primary"}` | 4 (healthy) |
| `yucacl_role{yucacl_session="primary"}` | 1 (active); a builder in standby is 2 |
| `yucacl_healthy`, `yucacl_block_owned` | 1 |
| `yucacl_block_builder_reported` | 1 with the bundle tile |
| `yucacl_tpu_advert` | 2 |
| `yucacl_shred_receivers` | above 0 |

And through each leader slot the builder owns:

| Metric | In a healthy slot |
|---|---|
| `yucacl_leader_state{yucacl_leader_state="sent"}` | grows: the slot's state reached the builder |
| `yucacl_healthy_leader_slot{yucacl_healthy_slot="fresh_work"}` | grows by one; `no_fresh_work` is a slot the builder owned and sent nothing for by its end |
| `pack_yucacl_batch{yucacl_batch_stage="landed"}` | grows: batches executed, every transaction landed |
| `yucacl_result_sent{yucacl_result="committed"}`, `motor_yucacl_result_published` | grow: their results went back |
| `yucacl_slot_last_ingress_lead_nanos` | how long before the slot's end its last batch came |

From outside, RPC `getClusterNodes` shows the node's `clientId` as `FireYuca` (17) on a node that names the id
(this build, and AgaveYuca's); others show `Unknown(17)`. While a builder is active, the node's `tpuQuic`
and `tpuForwardsQuic` there are the builder's.

### When the builder is down or late

The validator always produces its block; the cases below differ in who fills it.

- No active builder when a leader slot opens (the builder down or in standby, the session not healthy, the tile
  disabled, or, with the bundle tile, no block builder reported yet): pack packs the slot from this validator's own
  transactions and Block Engine bundles, as upstream does.
- The builder goes away during a leader slot. The session closes on a broken connection, a call unanswered for
  5 s, 6 s without a builder heartbeat (the builder sends one every 2 s), a refused proof, the builder ending the
  stream, or a result this validator could not deliver. The block goes back to pack at once: what the builder sent
  that pack has not scheduled is dropped, and pack packs the rest of the slot. The session reconnects after a
  randomized backoff, 0.125 s at first and at most 1 s.
- The TPU follows after 5 s. Gossip keeps advertising the last active builder's TPU for 5 s with no active
  session, so a short disconnect does not move it, then goes back to this validator's own (`yucacl: no active builder
  for 5.0 s; advertising this validator's own TPU`, `yucacl_tpu_grace_expired`). Through those 5 s the cluster still
  sends this validator's transactions to the builder.
- The builder is active but sends nothing. When no batch for a slot the builder owns has come
  40 ms after the slot opened, pack takes back the rest of that slot and of its leader window and packs them itself,
  from this validator's own transactions and Block Engine bundles (`yucacl: no builder batch for slot <slot> 40 ms
  after it opened`, `pack_yucacl_reclaim`, `yucacl_healthy_leader_slot` `reclaimed`). The builder's batches for
  those slots, pending or late, are answered `OUTSIDE_LEADER_SLOT` and never run (`yucacl_batch_rx` `reclaimed`),
  and it gets no more `LeaderState` for them. The next leader window is the builder's again.
- The builder is active but late. A slot with batches still holds only what the builder sent in time, and one whose
  batches all come after its end counts in `yucacl_healthy_leader_slot` `no_fresh_work`; a batch that arrives after
  its slot is answered `OUTSIDE_LEADER_SLOT` (`pack_yucacl_batch_dropped` `outside_slot`).
- A second builder. With two builders, the one whose heartbeat does not say standby builds, the primary if both
  do. When the active one goes away and the other is healthy and not in standby, the other builds from the next
  leader slot (`yucacl_active_switch`). A builder in standby does not take over by itself: its operator activates it.

To take the builder out by hand, `firedancer set-yucacl --disable` (Runtime control, below) gives the block and the
TPU back to this validator at once, with no grace.

## A leader slot

1. Replay's `became_leader` names the slot, its end and its parent (slot and double merkle root). Pack opens the slot
   and publishes a leader state on `pack_yucacl` at once, then at most every 5 ms when it changes.
2. The yucacl tile sends it as a `LeaderState` (tick 0, `slot_remaining_ns` at most 2 s) to the session the slot
   belongs to (below).
3. The builder's batches go yucacl → `yucacl_verify` → verify:0 → dedup → resolv:0 → pack, which in client mode
   schedules only them, in the builder's order among the batches that share an account (below), an atomic batch
   whole in one microblock, after its tip crank (with the bundle tile) → execle → motor.
4. Each batch is answered once: by the yucacl tile (refused on arrival), pack (refused, evicted, slot over, or it does
   not fit the block with nothing in flight to make room: the cost error), execle (failed) or motor (committed, once
   its entry went to shred, on `poh_yucacl`). Motor reports each Yuca transaction on `executed_txn` so pack retires the
   batch. The yucacl tile sends the results to the builder once it read every result ready, up to 64 a message, each
   with two times on the leader's clock: `leader_residence_us`, from the batch's arrival to its result being encoded,
   and `leader_queue_us`, from its arrival to pack's first decision on it (scheduled, or answered without running; 0
   for the yucacl tile's own refusals). Two more say where the batch waited once it was first in pack's queue:
   `leader_not_ready_us`, on the leader (the answers before it not published yet, its slot not open, the tip crank
   pending, or no execle idle), and `leader_head_us`, on the block (a conflict with work in flight, or it did not
   fit yet). Each is 0 for a batch that never waited there, and none of the three passes 65,535. Pack runs no batch
   before every batch that came before it ran or was answered, its answer published: one that does not fit holds
   the queue meanwhile. The one exception: while the first batch waits for an account that work in flight uses, a later
   batch for the same slot runs ahead if it shares no account with any batch before it that either of them writes (two
   that only read an account do not conflict). The block is then the same as in the builder's order, and so is each
   result: the batches that share an account keep their order, and the batch that ran ahead leaves room in the block
   for every batch it passed. Pack looks at the 8 batches behind the first, fewer once those it passes, the first
   included, use more than 512 accounts, and never past a batch for a later slot. A batch that ran ahead never waited
   as first in the queue, so its `leader_not_ready_us` and `leader_head_us` are 0; the batch it passed goes on counting
   its wait in `leader_head_us`. `pack_yucacl_overtake` counts the searches, `pack_yucacl_head_conflict` what the first
   one of each wait found.
   A batch for a later slot at most a leader window (4 slots) ahead waits for it, past the end of the current one, and
   holds the batches that came after it meanwhile; the client says so in each session's `AuthProof`
   (`holds_later_slot_batches`), so the builder may send a slot's batches before its `LeaderState`.
   Pack numbers every answer it decides; the yucacl tile sends a COMMITTED only after every answer decided before it,
   and closes the session if one of those never comes.

While a builder is active, gossip advertises its TPU as this validator's, the shred tiles also send this validator's
shreds to its shred receivers, and the Block Engine's bundles, with the bundle tile, are teed to it.

### Capabilities

Each side says what it takes beyond the base protocol in a bit mask, `capabilities`: the client in the `AuthProof`
that opens each stream, the builder in every `BuilderHeartBeat`. The client sends a message a bit names only to a
session whose last heartbeat had that bit, so a builder that predates a message never sees it and needs no change.
A new connection starts with none until its first heartbeat.

| Bit | Message | What |
|---|---|---|
| `0x1` | `ForwardedTransactions`, on the ForwardBundles streams | The leader's own transactions, below |
| `0x2` | `ClientSlotReport`, on the scheduler stream | The slot report, below |

### The leader's own transactions

While a builder owns the block, pack schedules no transaction that is neither a bundle member nor the builder's.
It keeps them, counted in `pack_yucacl_local_held` (between the windows too), as stock pack would: they run in
a slot pack packs itself (after a hand-back, a slot taken back, or with no active builder), and one the builder
lands leaves pack as it executes. They never cost the builder's batches their place: a batch makes room by evicting
them, they never evict a batch, and pack's bundle limit counts bundles only.
Through the builder's leader window, the yucacl tile reads the same transactions from dedup's output, after
signature verification and deduplication, and sends the active builder a copy of each: up to 32 a
`ForwardedTransactions` message and at most 16 KiB, each with its source (`TxnSource`) and its age since this
validator received it, on the ForwardBundles streams, after the bundles.

The window opens 20 slots before the leader window, where a stock Agave leader starts holding transactions for its
leader slots: replay's message naming this validator's next leader slot at most 20 slots ahead, while the active
builder holds the block, opens it until that slot's first `LeaderState`, at most 400 ms for each slot to it and one
more, and each such message keeps it open. It also opens as pack opens a leader slot the builder owns (its first
`LeaderState`), and ends with the last slot of that leader window, or 400 ms after the end of a slot whose next one
never opens. A slot pack opens with the block its own, or takes back, ends it at once. Outside it nothing is read:
no block of this leader can take a copy then. At its end the copies still waiting are dropped, counted as
`window_ended`.


The copy is best effort and never slows the validator: dedup does not wait for the yucacl tile, up to 16384
transactions wait while no stream takes a message (any 16384 of up to 1232 bytes, at least 4928 of 4096 bytes),
and a newer one evicts the oldest past that: in the window the newest are the ones the builder can still use.
`yucacl_local_txn` counts each transaction once, by what became of its copy, and `yucacl_txn_send_blocked` what held
a message back. Simple votes and transactions over 4096 bytes are never sent. With a builder that does not announce
the bit nothing is sent, and the transactions wait in pack as above.

### The slot report

About 1 s after each leader slot a builder owned to its end, the client sends that builder a `ClientSlotReport` with
what the leader counted in the slot: the transactions pack kept out of the block by source, the Block Engine's bundles
and packets received, the bundles and transactions forwarded or not, the batches by stage reached, where their time
went, and the leader's time to the first batch scheduled. It also lists up to 32 signatures of the transactions pack
kept out of the slot, a 1 in 64 sample: those whose first signature's first byte is below 4, the same ones at every
validator. Of the Block Engine packets outside a bundle that pack kept between leader windows while the forward
window was closed (outside the leader window, with the next leader slot unknown or more than 20 slots ahead: the
`block_engine_after` of `pack_yucacl_local_held`), none of which reached the builder, the report of the next leader
window's first slot gives the same sample, counted in `held_outside_sampled` and up to 32 listed in
`held_outside_sigs`. A slot pack packs with the block its own does not take them, and they are not sent if the slot
that takes them gets no report. `yucacl_slot_report` counts the slots by what became of their report.

The local transactions kept and the tile's own counts are those of the slot, from pack opening it to its end. The
batches' counts and times are those since the leader slot before, as a slot's batches arrive before it opens. The
Block Engine's counts and the execle tiles' busy time are read from those tiles' metrics, so they lag by up to one
metrics write of theirs.

### Bundle age

Each `ForwardedBundle` carries two times of the bundle at this validator: `be_rx_delay_us`, the Block Engine's
timestamp of the message that carried it to this validator receiving it (the sample of
`bundle_message_rx_delay_nanos`; it includes the offset between the two clocks), and `hold_us`, from this validator
receiving it to the message being written for the builder. 0 is not measured.

Upstream's pre-rotation bundles (pack keeps the 16 best tipping bundles that arrive past the end of this validator's
leader window for its next one, and runs them when no other bundle is ready) stay out of the builder's block: a Yuca
batch never is one (a batch at its slot's tail is one like the others), a Block Engine bundle that comes while a
builder owns the block is kept behind its batches instead, the takeover deletes those pending with the other Block
Engine bundles (`pack_yucacl_block_engine_bundle` `deleted_at_takeover`), and pack's Yuca-only scheduling never falls
back to one.

## Who builds a slot

- With the bundle tile, no builder builds before the Block Engine reports a block builder. Pack runs no batch of a slot
  before its tip crank, which names the block builder the Block Engine reports. Until the bundle tile has a report no
  session is active (warned once, `yucacl: no block builder from the Block Engine: ...`;
  `yucacl_block_builder_reported` 0), and the block, the TPU and the shred receivers stay this validator's. Once
  reported, the last block builder stays in use. Without the bundle tile there is no crank and nothing to wait for: a
  session is active as soon as it is healthy (`yucacl_bundle_tile` 0).
- A slot belongs to the builder that owns the block when the slot opens. The active session is the first healthy
  one whose last heartbeat does not say standby (the primary when both build). A builder that becomes active, or
  replaces the other, during a leader slot builds from the next one: a takeover while pack packs a slot of its own
  waits for its end (`pack_yucacl_takeover_deferred`); a hand-back takes effect at once. After any change of the
  active session the rest of the slot under way goes to no builder: no `LeaderState` (`yucacl_leader_state` with
  `not_owned`), its batches answered OUTSIDE_LEADER_SLOT (`yucacl_batch_rx` with `not_owned`), and pack packs it.

Logs: `yucacl: building with the primary builder <ip:port>, from the next leader slot`, `yucacl: the builder <n>
builds the block, from the next leader slot pack opens`, `yucacl: the ... no longer builds: ...`, `yucacl: the block
is back with pack`, `yucacl: no active builder`.

## Runtime control

```
firedancer set-yucacl [--enable|--disable] [--builder <0|1>] [--url <host:port>] [--name <name>]
firedancer get-yucacl [--name <name>]
```

Both attach to the running validator, as set-identity does; `--name` picks one when several run on the host.

- `--disable` closes both sessions and connects none until `--enable`: the block goes back to pack and gossip
  advertises this validator's own TPU at once, with no grace. `--enable` connects both again at once.
- `--url <host:port>` moves a builder to a new address, resolved to IPv4 by the command: `--builder 0` the primary
  (the default), `--builder 1` the secondary. Its session closes and connects to the new address at once. With one
  builder configured, `--builder 1` adds the secondary. The other builder's address is refused, and so is `https://`.
  The same address again reconnects.
- On success `set-yucacl` prints `yucacl runtime configuration updated (enabled=..., url0=..., url1=...)` and exits
  0; a refusal prints `Failed to update the yucacl configuration: <why>`.

The tile boots enabled. A change lasts until the next restart, which takes `[tiles.yucacl]` again. A disabled tile
stays disabled through an identity switch.

## Hot spare and moving the identity

A spare runs the tile enabled, with the same `builders`, as any other validator with the tile does. Nothing is run by
hand on the tile: an identity switch, by failover or set-identity, halts the tile with the other signers and closes
both sessions (`yucacl: identity switching to <identity>, halted`); once the new key is in place the tile connects
again at once and proves the new identity (`yucacl: identity switched to <identity>, reconnecting`). A leader slot
that opens before a session under the new identity is active is packed by pack, as any slot no builder owns. A tile
disabled by `set-yucacl --disable` stays disabled through the switch.

Set these up with the builder before the spare is needed:

- The staked identity is on its allowlist already. The spare proves that same identity after the switch, so the
  allowlist needs no change; the builder keeps one session per identity, and the spare's replaces the old one.
- The spare's IP is let in by the builder's firewall.
- A spare that waits under a keypair file of its own (`[paths] identity_key` an unstaked key) can have that key on the
  allowlist too: its sessions then stay up and do nothing, as it never leads under that key, and a wrong address or a
  closed firewall shows before the switch. A spare that waits under a junk key generated in memory
  (`[failover] boot_to_standby = true`, or a validator that gave its identity up through failover) has a new key at
  every start, which no allowlist holds: the builder refuses its proof (`validator is not in the allowlist`), the tile
  logs the refusal and tries again within a second, and its sessions come up only once it holds the identity.
  `yucacl_connect` growing on such a spare shows the builder is reachable.

Between two Firedancer validators, move the identity with upstream's failover (`book/guide/failover.md`):
`firedancer failover promote` on the spare has the validator running the identity hand it over (it switches to a junk
key and sends its vote history), `failover takeover` when that one is down. Each side switches every tile's identity
the way set-identity does, the yucacl tile among them.

From or to an Agave validator, or without failover, move it as the book's "Manual failover" says (`book/api/cli.md`):
the validator giving it up switches to its own unstaked key (a Firedancer one leaves
`vote_history-<identity>.bin.bak` in its `[paths] vote_history`); copy that file here, outside this validator's
`[paths] vote_history`, then `firedancer set-identity <identity.json> --vote-history-file <path>`. The vote history
keeps the two machines from voting or leading the same window.

After the switch, check `firedancer get-yucacl` on the validator that took the identity: a session turns `healthy`
once the builder accepted the new proof and sent its config. With the bundle tile, `active` stays `none` until the
Block Engine has reported a block builder to this validator (`yucacl_block_builder_reported` 1), and `tpu_advert`
turns `builder` after that.

## Serving snapshots

The validator can make snapshots and serve them to other validators, with or without the tile. Off by default:

```toml
[layout]
    enable_snapshot_production = true   # snapmk and the snapzp tiles write the snapshots
[snapshots]
    full_snapshot_interval_blocks = 100000
    incremental_snapshot_interval_blocks = 200
    [snapshots.server]
        enabled = true                  # the snapsv tiles serve them, needs Linux 6.7 or newer
        http_listen_port = 8902
[tiles.rpc]
    rpc_listen_address = "0.0.0.0"     # needed for the advertisement on gossip, below
[gossip]
    host = "<public IPv4>"             # where peers are redirected; left empty, the boot fails
```

A snapshot in production does not stop the root. The accounts database keeps the account versions a new root
supersedes until the snapshot has written them, and the bank of the snapshot's slot is released once the manifest
and the status cache are written. `replay_is_snapshot_root_held` is 1 while it is held; `replay_snapshot_root_held_nanos`
adds up the time, and a hold past 10 s logs a warning.

A snapshot that cannot finish is aborted, and the validator goes on: past `[snapshots] max_keep_accounts`
(4,000,000) or `max_keep_gib` (32) of kept versions, below `min_free_gib` (4) free on the snapshots filesystem, or on
a write that fails for lack of space. The file is discarded and replay retries the full `retry_blocks` (1000) blocks
later, the wait doubled per failure up to the full interval. `snapmk_snapshot_aborted` and `replay_snapshot_failed`
count them by reason and type, and `accdb_snapshot_keep_used` is the versions kept for the snapshot in progress.

### Advertisement on gossip

Other validators learn of the snapshots over gossip: the node pushes its SnapshotHashes and puts
its RPC port in its contact info, and a peer's download on the RPC port is redirected to the snapshot server at
`[gossip] host`. Set it to the validator's public IPv4 address: the RPC tile resolves it at boot, and with it empty,
the default, the boot fails with `failed to resolve [gossip.host]`.
The RPC port is advertised only when `[tiles.rpc]` is enabled and both it and the snapshot server
listen on an IPv4 address that is not loopback (or on `::`); upstream's default RPC address is `127.0.0.1`, and with
it the node advertises nothing and logs nothing about it. The firewall lets peers in on both ports, 8899 and 8902 by
default. Upstream advises against exposing RPC to the internet; a firewall that admits only the validators meant to
download keeps the advertisement and limits who can use it.

## Upgrading and rolling back

An upgrade is a restart on the new binary: stop the validator, install the release as above, run `firedancer
configure init all` if the config or the release changed the tiles or the pages, and start it. The builder needs no
change for a client upgrade unless the changelog says the protocol changed. A change made with `set-yucacl` does not
survive the restart, which takes `[tiles.yucacl]` again. While the validator is down a hot spare can hold the
identity (Hot spare and moving the identity, above).

To roll back, stop the validator, install the previous release's binary and start it on the config that release ran
with. Whether the previous upstream release reads the state this one left on disk is upstream's matter and has not
been checked.

## Troubleshooting

| What you see | What it means | What to do |
|---|---|---|
| The validator refuses to boot with a `tiles.yucacl` message | The config fails one of the checks under Configure | Fix the key the message names |
| `get-yucacl` or `set-yucacl` fails with `the running validator has no yucacl tile` | `[tiles.yucacl] enabled` is false in the running validator's config | Enable it and restart; the tile cannot be added to a running validator |
| `state0=disconnected` or `connecting`; `yucacl: disconnected from the primary builder <ip:port>: the TCP connect failed; reconnecting in ...`; `yucacl_disconnect_reason` `connect_fail` grows | Nothing answers at the builder's address | Check the address and port, the builder's firewall (does it let this validator's IP in?) and that the builder runs |
| `yucacl: the primary builder <ip:port> refused the proof (...): validator is not in the allowlist`; `yucacl_auth` `fail` and `yucacl_disconnect_reason` `auth_fail` grow | The builder does not list this validator's current identity | Have the builder's operator add the identity `firedancer get-identity` prints. A validator on a junk key (`boot_to_standby`, or after it gave its identity up) is refused until it takes a listed identity |
| `yucacl: disconnected from ...: no BuilderHeartBeat for 6 s` or `a call got no answer in 5 s` (`silence`, `timeout`) | The builder stopped answering on an open connection | Check the path to the builder (`yucacl_tcp_retransmit_count`, `yucacl_rtt_smoothed_nanos`) and ask its operator |
| `yucacl: no builder session in the last 30 seconds`, every 30 s | No session is healthy | Read the disconnect lines before it for the cause |
| `state0=healthy`, `standby0=true`, `active=none`; `yucacl: no active builder`; `yucacl_role` 2 | The builder is in standby: it holds the session and does not build | Its operator activates it. With two builders, one should be active |
| `state0=healthy`, `standby0=false`, `active=none`; `yucacl: no block builder from the Block Engine: the tip crank cannot run, so no builder takes the block`; `yucacl_block_builder_reported` 0 | With the bundle tile, the Block Engine has not reported a block builder since boot | Check the bundle tile's connection to the Block Engine (`[tiles.bundle] url`, its log lines and `bundle_*` metrics) |
| `yucacl: both builders say they build; building with the primary`; `yucacl_both_active` grows | Both builders are active at once | Tell the builders' operator; the primary builds meanwhile |
| `pack_yucacl_reclaim` grows, or `yucacl: no builder batch for slot <slot> 40 ms after it opened` | The builder owned the slot and sent nothing for it in time: pack packed the rest of the leader window itself | As below |
| `yucacl_healthy_leader_slot` `no_fresh_work` grows, or `yucacl: slot <slot>: no builder transaction` | The builder owned the slot and sent nothing by its end | Compare `yucacl_leader_state_delay_nanos` and the RTT gauges with the builder's own metrics; ask its operator |
| `yucacl_slot_ingress` `first_after_end` or `pack_yucacl_batch_dropped` `outside_slot` grow | The builder's batches arrive after the slot ended | The same as above |
| `yucacl_leader_state` `not_owned` grows | Leader slots opened while no builder owned the block, or the active builder changed during them | Expected around a reconnect or a switch; steady growth means the session keeps dropping |
| `yucacl: disconnected from ...: a result owed to the builder was dropped`; `yucacl_result_dropped` `queue_full` | The builder is not reading its stream, and 2048 results wait | The session reconnects by itself; ask the builder's operator |
| `yucacl_tpu_grace_expired` grows; `yucacl: no active builder for 5.0 s; advertising this validator's own TPU` | No builder was active for 5 s | The cause is whichever line above explains the missing builder |
| `yucacl_bundle_dropped` or `yucacl_bundle_stream_full` grow | Block Engine bundles did not reach the builder: no session, 256 waiting already, or the builder not reading its ForwardBundles streams | More `bundle_streams` help only if the builder allows them |
| `yucacl_local_txn` `no_capability` grows and `forwarded` stays 0 | The active builder does not take this validator's own transactions | Expected with a builder that predates them; pack's drop is all that happens |
| `yucacl_local_txn` `queue_full` grows | The builder is not reading its ForwardBundles streams fast enough for the copies | The validator is not slowed; ask the builder's operator. The bundles share those streams (`yucacl_bundle_stream_full`). `yucacl_txn_send_blocked` says which window held them: `stream_window` the stream's own, `conn_window` the connection's |
| `yucacl_local_txn` `window_ended` grows | Copies were still waiting as the leader window ended | As for `queue_full` |

## Metrics

All `telemetry="false"`. `yucacl_*` are the yucacl tile's, `pack_*` pack's, `motor_*` motor's, `replay_*` replay's, `shred_*` shred's (`metrics.xml`).

| Metric | Kind | Labels | Meaning |
|---|---|---|---|
| `yucacl_enabled` | gauge |  | 1 while the client runs, 0 while set-yucacl --disable holds it off (no session, the block and the TPU this validator's own) |
| `yucacl_state` | gauge | primary, secondary | State of each session: 0 disconnected (backing off), 1 connecting (TCP and HTTP/2), 2 authenticating, 3 live (the builder accepted the proof), 4 healthy (live, and its config came on this connection) |
| `yucacl_role` | gauge | primary, secondary | Role of each session, a YucaclRole value: 0 down, 1 active, 2 standby, 3 idle |
| `yucacl_active_switch` | counter |  | Times the active session became the other one |
| `yucacl_both_active` | counter |  | Times both builders started saying they build at once; the primary is the active one |
| `yucacl_connect` | counter | primary, secondary | TCP connections established to each builder |
| `yucacl_disconnect` | counter | primary, secondary | Connections to each builder closed |
| `yucacl_disconnect_reason` | counter | connect_fail, io, silence, timeout, auth_fail, stream_end, keyswitch, control, result_dropped, result_gap | Connections to either builder closed, by why |
| `yucacl_auth` | counter | ok, fail | Authentications, by outcome |
| `yucacl_heartbeat_tx` | counter | ok, fail | ValidatorHeartBeat messages: Ok written to the scheduler stream, Fail not taken by it (the next one 5 s later) |
| `yucacl_heartbeat_rx` | counter |  | BuilderHeartBeat messages decoded, from either builder |
| `yucacl_heartbeat_arrival_delta_primary_nanos` | histogram |  | The primary builder's BuilderHeartBeat time_sent_microseconds to its arrival, in nanoseconds; includes the clock offset between the builder and this validator, for trends only |
| `yucacl_heartbeat_arrival_delta_secondary_nanos` | histogram |  | As HeartbeatArrivalDeltaPrimaryNanos, for the secondary builder |
| `yucacl_pong_tx` | counter | ok, fail | Pong messages answering the builders' Pings: Ok written to the scheduler stream, Fail not taken by it (dropped) |
| `yucacl_pong_delay_nanos` | histogram |  | A Ping's arrival to its Pong written to the scheduler stream, in nanoseconds: local turnaround, not the network's |
| `yucacl_ping_acked` | counter | primary, secondary | HTTP/2 PINGs each builder acknowledged (one in flight per connection, sent every [2.5,5) s, for the RTT only) |
| `yucacl_rtt_sample_nanos` | gauge | primary, secondary | The last HTTP/2 PING round trip of each builder's connection, in nanoseconds (0 before the first) |
| `yucacl_rtt_smoothed_nanos` | gauge | primary, secondary | The smoothed HTTP/2 PING round trip of each builder's connection (RFC 9002), in nanoseconds |
| `yucacl_rtt_deviation_nanos` | gauge | primary, secondary | The smoothed deviation of the HTTP/2 PING round trip of each builder's connection (RFC 9002 rttvar), in nanoseconds |
| `yucacl_rtt_valid` | gauge | primary, secondary | 1 once a PING round trip of the builder's current connection was measured, else 0 (the Rtt gauges are then stale or 0) |
| `yucacl_tcp_min_rtt_nanos` | gauge | primary, secondary | The kernel's minimum round trip of each builder's TCP connection (TCP_INFO tcpi_min_rtt), in nanoseconds, read every housekeeping, 0 while disconnected |
| `yucacl_tcp_rtt_nanos` | gauge | primary, secondary | The kernel's smoothed round trip of each builder's TCP connection (TCP_INFO tcpi_rtt), in nanoseconds, 0 while disconnected |
| `yucacl_tcp_retransmit_count` | gauge | primary, secondary | Segments the kernel retransmitted on each builder's current TCP connection (TCP_INFO tcpi_total_retrans), 0 while disconnected |
| `yucacl_tcp_cwnd_count` | gauge | primary, secondary | The congestion window of each builder's TCP connection (TCP_INFO tcpi_snd_cwnd), in segments, 0 while disconnected |
| `yucacl_healthy` | gauge |  | 1 while a session is active (healthy, its builder not a standby): the leader builds with a builder; else 0 |
| `yucacl_healthy_transition` | counter | up, down | Times a session became active with none active before (Up), and the last active session went away with none to take over (Down) |
| `yucacl_stream_transition` | counter | up, down | Scheduler streams that went live (the builder accepted the proof, Up) and live ones that closed (Down), on either session |
| `yucacl_config_poll` | counter | ok, fail | GetBuilderConfig calls answered, by outcome |
| `yucacl_config_age_nanos` | gauge | primary, secondary | Time since each builder's last config arrived, in nanoseconds (0 before the first) |
| `yucacl_msg_malformed` | counter |  | Messages from the builders that did not decode, dropped |
| `yucacl_leader_state` | counter | sent, replaced, not_leader, expired, no_stream, blocked, not_owned, reclaimed | Leader states from pack, by what became of them or of an attempt to send one to the active builder |
| `yucacl_leader_state_slot` | gauge |  | The slot of the leader state from pack the tile keeps (the latest, kept past its slot until a send finds it expired), 0 if none |
| `yucacl_leader_state_slot_end_nanos` | gauge |  | The slot end of the leader state from pack the tile keeps, wallclock nanoseconds, 0 if none |
| `yucacl_leader_state_delay_nanos` | histogram |  | Pack publishing a leader slot's first leader state to the tile writing it to the active builder's scheduler stream (its socket write follows in the same step), for the slots a builder owns |
| `yucacl_tpu_advert` | gauge |  | The TPU gossip advertises: 0 this validator's own, 1 a builder's, not yet taken by gossip, 2 a builder's, taken by gossip |
| `yucacl_tpu_grace_nanos` | gauge |  | Time gossip has kept the last active builder's TPU with no session active, in nanoseconds; 0 while one is active or the advert is this validator's own (at 5 s it goes back to its own) |
| `yucacl_tpu_grace_expired` | counter |  | Times gossip went back to this validator's own TPU, 5 s after the last active session went away with none active since |
| `yucacl_shred_receivers` | gauge |  | The active builder's shred receivers the shred tiles send this validator's shreds to, 0 while no session is active |
| `yucacl_bundle_stream_opened` | counter | stream0, stream1, stream2, stream3 | ForwardBundles streams opened, on either session, by stream ([tiles.yucacl] bundle_streams per session) |
| `yucacl_bundle_stream_ended` | counter | stream0, stream1, stream2, stream3 | ForwardBundles streams a builder ended, or that failed, while its session went on; each opens again 1 s later |
| `yucacl_bundle_sent` | counter | stream0, stream1, stream2, stream3 | Jito bundles written to the active builder, by the ForwardBundles stream that carried them |
| `yucacl_bundle_stream_full` | counter | stream0, stream1, stream2, stream3 | Bundles a ForwardBundles stream of the active builder could not take because its own HTTP/2 send window was too small (the builder is not reading it); counted once per bundle and stream, the bundle tries the next stream |
| `yucacl_bundle_dropped` | counter | no_session, queue_full, malformed | Jito bundles from the bundle tile not forwarded, by why |
| `yucacl_local_txn` | counter | forwarded, no_session, no_capability, queue_full, oversize, vote, window_ended | Transactions of this validator's own (neither a bundle member nor the builder's) that dedup passed in a leader window of the active builder, by what became of the copy for the builder; pack keeps each of them unscheduled (`pack_yucacl_local_held`, which also counts those outside the window). `no_capability` is counted before the transaction is read, simple votes included |
| `yucacl_txn_send_blocked` | counter | stream_window, conn_window, busy | Attempts to write a ForwardedTransactions message that a send window or the connection held back: `stream_window` the stream's own HTTP/2 window (per stream tried), `conn_window` the connection's, less the 32 KiB kept for the session's other messages, `busy` another message still being written |
| `yucacl_slot_report` | counter | sent, not_owned, no_session, no_capability, queue_full | Leader slots pack closed, by what became of their ClientSlotReport |
| `yucacl_bundle_stream_active` | gauge | stream0, stream1, stream2, stream3 | 1 while the active session's ForwardBundles stream is open, else 0 (all 0 with no session active) |
| `yucacl_batch_rx` | counter | published, not_active, stale, malformed, empty, not_atomic, no_room, retired, not_owned, reclaimed | AtomicTxnBatch from the builders, by what became of it |
| `yucacl_batch_message_rx` | counter |  | MultipleAtomicTxnBatch messages from the builders, malformed ones included |
| `yucacl_txn_published` | counter |  | Transactions of the builders' batches handed to verify |
| `yucacl_atomic_batch_published` | counter |  | Batches with revert_on_error (atomic) handed to verify |
| `yucacl_txn_pending` | gauge |  | Transactions of the builders' batches queued for verify |
| `yucacl_slot_ingress` | counter | no_ingress, first_before_end, first_after_end, unknown_slot_end | Leader slots and slots batches came for, by when the first batch handed on for verify came, counted 1 s after the slot ended |
| `yucacl_slot_ingress_txn` | counter | before_end, after_end, unknown | Transactions of the batches queued for verify, by when they came against the end of the slot they are for |
| `yucacl_healthy_leader_slot` | counter | fresh_work, no_fresh_work, reclaimed | Leader slots a builder owned when they opened, by whether a batch for the slot came by its end, or pack took the slot back |
| `yucacl_slot_last_ingress_lead_nanos` | histogram |  | The last batch for a leader slot whose message arrived by the slot's end, to the slot's end, for the slots a builder owned to their end with such a batch |
| `yucacl_current_slot_ingress` | gauge | no_ingress, slot_end_unknown, before_end, after_end | One-hot: when the first batch for the current leader slot came, against its end |
| `yucacl_result_sent` | counter | committed, transaction_error, scheduling_error, deserialization, generic | Batch results sent to the builders, by kind |
| `yucacl_result_reordered` | counter |  | COMMITTED results held in their link until the tile read every answer the leader decided before them, each counted once |
| `yucacl_result_skipped` | counter |  | Answer numbers passed over because their answer never reached the tile |
| `yucacl_result_gap_detected` | counter | caught_up, timed_out | COMMITTED results released with an earlier answer missing, by how the gap was found |
| `yucacl_pack_result_lag_nanos` | histogram |  | Pack publishing a result to the tile reading it |
| `yucacl_execle_result_lag_nanos` | histogram |  | Execle publishing a result to the tile reading it |
| `yucacl_motor_result_lag_nanos` | histogram |  | Motor publishing a result to the tile reading it |
| `yucacl_result_backpressured` | counter |  | Result frags left in their link because their session's queue of results was full, each counted once |
| `yucacl_result_queue_peak_per_slot` | histogram |  | Most results a session's queue held during one leader slot |
| `yucacl_result_dropped` | counter | stale, queue_full, session_closed | Batch results dropped before they were sent, by why |
| `yucacl_result_message` | counter | ok, fail | MultipleAtomicTxnBatchResult messages: Ok sent, Fail not sent because the stream could not take it whole now (kept, tried again) |
| `yucacl_result_queue_delay_nanos` | histogram |  | A result read from its link to its results message written to the scheduler stream: the wait for the rest of its burst, then for the stream |
| `yucacl_stepped` | counter | waker, poll, due | Steps of the builders' sessions, by what started it: a poll step drives only the sessions whose socket is ready |
| `yucacl_result_queued` | gauge | primary, secondary | Batch results waiting to be sent to each builder |
| `yucacl_block_owned` | gauge |  | 1 while the block is the active builder's (pack schedules only its batches, from the next leader slot it opens), else 0 |
| `yucacl_bundle_tile` | gauge |  | 1 with the bundle tile: no builder takes the block before the Block Engine reports a block builder, and the builder's slots get a tip crank. 0 without: the builder takes the block at once and builds from its TPU only, with no tip crank and no Block Engine bundles |
| `yucacl_block_builder_reported` | gauge |  | 1 once the Block Engine reported a block builder, which the tip crank names, else 0: with the bundle tile, no builder takes the block before (always 0 without it) |
| `yucacl_takeover` | counter |  | Times a builder took the block from pack (pack packs for it from the next leader slot it opens) |
| `yucacl_release` | counter |  | Times the block went back to pack: the active builder went away, turned standby or was replaced |
| `yucacl_grpc_bytes_tx` | counter |  | Bytes written to either builder's connection (every HTTP/2 frame) |
| `yucacl_grpc_bytes_rx` | counter |  | Bytes read from either builder's connection (every HTTP/2 frame) |
| `yucacl_grpc_chunk_rx` | counter |  | Pieces of gRPC messages read from HTTP/2 DATA frames, from either builder (a DATA frame is one piece per message it carries part of) |
| `yucacl_grpc_request_sent` | counter |  | gRPC calls opened to either builder (unary calls and streams) |
| `yucacl_grpc_stream_active` | gauge |  | HTTP/2 streams open to either builder |
| `yucacl_rx_wake_delay_nanos` | histogram |  | The kernel receive timestamp of the newest data a read of a builder's socket took, to the start of the step that read it: the wakeup and the wait in the socket |
| `yucacl_batch_kernel_rx_delay_nanos` | histogram |  | The kernel receive timestamp of the read that completed a MultipleAtomicTxnBatch message, to the tile handling the message |
| `pack_yucacl_batch` | counter | received, accepted, scheduled, landed, unlanded, kept_past_slot_end | The Yuca builder's batches, by stage reached |
| `pack_yucacl_batch_dropped` | counter | outside_slot, insert_refused, duplicate, no_room, preprocess_failed, abandoned, evicted_by_pack, unscheduled, handback, already_processed, retired, does_not_fit | The Yuca builder's batches dropped, by why |
| `pack_yucacl_pending_batches` | gauge |  | The Yuca builder's batches pending in pack |
| `pack_yucacl_result_dropped` | counter |  | Batch results pack dropped because its queue to the yucacl tile was full |
| `pack_yucacl_local_held` | counter | `<source>_before`, `<source>_in_window`, `<source>_after`, for each source other, quic, udp, gossip, block_engine, own_send | Transactions that are neither a bundle member nor the Yuca builder's, kept out of the block because the builder builds it, by where they came from and when: `before` up to 20 slots before this validator's next leader window, `in_window` in it, `after` past it, more than 20 slots before the next or with none known (by replay's slot and next leader slot). Pack holds them unscheduled, for a slot it packs itself |
| `pack_yucacl_local_lead_nanos` | histogram |  | For each QUIC transaction and Block Engine packet of `pack_yucacl_local_held` outside the leader window, the time from its arrival to the next leader window's first slot, from replay's next leader slot in 200 ms slots, at most 20 slots; none while no next leader slot is known |
| `pack_yucacl_block_engine_bundle` | counter | kept, scheduled_after_handback, deleted_at_takeover, evicted_for_batch | Block Engine bundles around the Yuca builder's ownership of the block, by what became of them |
| `pack_yucacl_crank_builder` | counter | block_engine, block_engine_stale, unavailable | Tip crank checks run for the Yuca builder's batches, by the block builder named |
| `pack_yucacl_reclaim` | counter | no_batch, window | Leader slots pack packed itself while the Yuca builder held the block, no batch for the window having come 40 ms into its slot: `no_batch` the slot taken back, `window` a later slot of its leader window |
| `pack_yucacl_takeover_deferred` | counter |  | Leader slots a takeover waited for: the yucacl tile gave the block to a builder while pack packed the slot, which stays pack's to its end |
| `pack_yucacl_batch_abandoned` | counter | new_batch, slot_end | The Yuca builder's batches given up while pack assembled them, by why |
| `pack_yucacl_head_blocked` | counter | nothing_in_flight, grace_expired, fit_in_grace | The Yuca builder's batches that blocked the queue because they did not fit the block, by how that ended |
| `pack_yucacl_rx_to_first_outcome_nanos` | histogram |  | The arrival of a Yuca batch's message at the yucacl tile to its first outcome in pack (scheduled, or dropped for any reason), in nanoseconds |
| `pack_yucacl_batch_wait_duration_nanos` | counter | pipeline, queued, conflict, execle_busy, does_not_fit, not_ready | The time of YucaclRxToFirstOutcomeNanos, summed over the batches, by where it went; the parts add up to its sum |
| `pack_yucacl_head_conflict` | counter | next_runnable, next_blocked, no_next | Times the Yuca batch at the head started waiting on a conflict with work in flight, by what the first search for a batch to run ahead of it found: one ran, there were batches for this slot behind it and none could, or there was none |
| `pack_yucacl_overtake` | counter | ran, none, refused | Searches for a later Yuca batch to run ahead of a head that waits on a conflict with work in flight, by what came of them: a batch ran ahead, none could, or pack refused the one found (never expected) |
| `pack_yucacl_slot_first_insert` | counter | none, before_end, after_end | Leader slots, counted as pack closes them with the yucacl tile, by when pack first took a whole Yuca batch in the slot |
| `pack_yucacl_slot_first_schedule` | counter | none, before_end, after_end | Leader slots, counted as pack closes them with the yucacl tile, by when pack first scheduled a Yuca batch in the slot |
| `pack_yucacl_first_schedule_delay_nanos` | histogram |  | Pack opening a leader slot to scheduling its first Yuca batch, for the slots that schedule one, in nanoseconds |
| `pack_yucacl_window_first_schedule_delay_nanos` | histogram |  | As YucaclFirstScheduleDelayNanos, only for the slots 2 to 4 of a leader window, which build on our previous slot of the window |
| `motor_yucacl_result_published` | counter |  | Yuca batches answered committed: their result published on poh_yucacl once their entry went to shred |
| `motor_yucacl_stale_answered` | counter |  | Yuca batches whose committed result reached motor with nothing of it in the block (its slot already over, or no entry), answered POH_TIMEOUT |
