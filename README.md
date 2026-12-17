# FireYuca

FireYuca is Firedancer with the Yuca leader client. This is how to run
it. In your leader slots a Yuca builder builds the block, and your
validator executes and shreds it. When the builder is not active (its
session dropped, or it sent no heartbeat for 6 s), your validator goes
back to its own block production at once.

Your validator keeps a session with the builder, authenticated with its
identity key. While the builder is active, gossip advertises the
builder's TPU as yours.

The current release, `v26.11.4+fireyuca.3`, is Firedancer v26.11.4 with
the client tile, `yucacl`. Firedancer v26.11 is full Firedancer and runs
Alpenglow only: it has no Frankendancer build and no Tower. The release
announces gossip client id 17, `FireYuca`, with the client on or off.

The source of a release is its tag in this repository, on branch
`v26.11.4+fireyuca`: Firedancer's tag `v26.11.4` plus the client's and
the snapshot production's commits. That
branch has the client's own reference (`src/disco/yucacl/README.md`,
every metric included) and its changelog.

- [`setup.md`](setup.md): first boot, step by step, with the example
  config and systemd unit
- [`releases.md`](releases.md): download and verify the binary
- [`config.example.toml`](config.example.toml): a complete config for a
  validator moving from Agave, each key with the Agave flag it replaces

Running Agave? See [AgaveYuca](https://github.com/yuca-gg/agaveyuca).

Questions, or a problem only the builder side can fix: write to
[contact@yuca.gg](mailto:contact@yuca.gg).

## Requirements

Everything a normal Firedancer validator needs (see the
[Firedancer docs](https://docs.firedancer.io/guide/getting-started.html)),
plus:

- Block production on: `[layout] enable_block_production = true` (the
  default).
- An x86-64 CPU with AVX2 (Intel Haswell, AMD Zen 1 or newer). AMD
  Zen 5 and Zen 4 have their own binaries, see
  [`releases.md`](releases.md).
- glibc 2.38 or newer (Ubuntu 24.04 or newer). Check with
  `ldd --version`.
- Network: outbound TCP 18200 to the builder (plaintext gRPC), and
  outbound UDP to the builder's shred receivers, which the builder
  sends. The client listens on nothing. Firedancer's own inbound ports
  are in [`setup.md`](setup.md#4-open-the-network).
- Access: any validator can connect, with nothing to sign up for. The
  builder admits validators by itself and refreshes who it admits about
  every minute. Its firewall accepts TCP 18200 only from the IPv4
  address each admitted validator advertises in gossip, so the client
  must connect from your validator's gossip address. A connection from
  any other address, or over IPv6, gets no answer.
- Sessions: the builder holds at most 64 at once. When all are taken it
  refuses your validator with `RESOURCE_EXHAUSTED` (`every session slot
  is taken`), and the client tries again within a second until a
  session ends. Your validator builds its own blocks until then.
- One more tile: one CPU core and 32 more 2 MiB huge pages (64 MiB);
  gigantic pages do not change. Run `firedancer mem` for your own
  config.

`[tiles.bundle]` (the Jito Block Engine) is optional. Without it the
builder builds from its own TPU only, with no Block Engine bundles and
no tips.

## Config

The config additions are in
[`setup.md`](setup.md#3-add-the-client-to-the-config): `enabled` and
`builders`. The third key, `bundle_streams` (1 to 4, default 4), is the
ForwardBundles streams the session opens for the Block Engine bundles
forwarded to the active builder; leave it out. The builder:

```toml
builders = [ "104.204.141.147:18200" ]
```

That is the builder in Frankfurt. The builder accepts a connection only
from your validator's IPv4 gossip address.
`firedancer mem` does not resolve it: a name that does not resolve
stops only the boot (`cannot resolve`).

With `[tiles.bundle]`, the builder does not take the block until your
Block Engine connection reports a block builder. Without it, the
validator boots with this warning, and the builder takes the block as
soon as its session is up:

```
[tiles.yucacl] without [tiles.bundle]: no Block Engine bundles and no tip crank; the builder builds from its TPU only
```

The connection to a builder is plaintext gRPC over TCP, with no TLS.
Your identity's signature of the builder's challenge authenticates your
validator when a session opens. Nothing authenticates the builder, so
let that traffic out only to the builder's address.

If you set `[layout] affinity` by hand, the string needs one entry per
tile, in the order `firedancer mem` lists the tiles. The `yucacl` tile
comes right after `bundle`. A string with too few entries refuses to
boot (`only provides for N cores`).

## Check it

```bash
sudo ./firedancer-linux-amd64 get-yucacl --config /path/to/config.toml
```

A working client prints:

```
enabled=true
url0=203.0.113.10:18200
addr0=203.0.113.10:18200
state0=healthy
standby0=false
url1=(unset)
active=0
tpu_advert=builder
tpu=<builder TPU ip:port>
tpu_fwd=<builder TPU forward ip:port>
```

| Field | Meaning |
| --- | --- |
| `enabled` | `false` while `set-yucacl --disable` holds the client off |
| `url0`, `addr0` | The builder as configured and as resolved. `url1` is always `(unset)`; ignore it |
| `state0` | `disconnected`, `connecting`, `authenticating`, `live` (identity accepted) or `healthy` (live, builder config received). It should be `healthy` |
| `standby0` | `true` when the builder's last heartbeat said standby |
| `active` | `0` while the builder is active and builds your leader slots, `none` otherwise |
| `tpu_advert` | The TPU gossip advertises: `builder`, `pending` (handed to gossip, not taken yet) or `own` |
| `tpu`, `tpu_fwd` | The base ports the builder gave, or `own`. Gossip advertises the QUIC ports, 6 above |

With `[tiles.bundle]`, `active=none` with `state0=healthy` and
`standby0=false` means the Block Engine has not reported a block builder
yet.

These log lines mean it works (the second only with `[tiles.bundle]`):

```
yucacl: session with the primary builder 203.0.113.10:18200 live, active
yucacl: the Block Engine reported a block builder
yucacl: building with the primary builder 203.0.113.10:18200, from the next leader slot
yucacl: advertising the builder's TPU <ip:port>, forwards <ip:port>
yucacl: the builder 0 builds the block, from the next leader slot pack opens
```

The log file (`[log] path`) then holds one INFO line per leader slot:

```
yucacl: slot <slot>: <n> builder transactions, the first <t> us from its end
```

`<t>` is negative when the first transaction came before the slot's end.
A slot the builder sent nothing for logs
`yucacl: slot <slot>: no builder transaction`.

From outside, RPC `getClusterNodes` shows your node's `clientId` as
`FireYuca` on a node that knows the id, and `Unknown(17)` on others.

## When the builder is down or late

Your validator always produces its block. Who fills it depends on the
builder:

- The builder is not active when a leader slot opens: your validator
  packs the slot from its own transactions and Block Engine bundles, as
  Firedancer does without the client.
- The builder goes away during a leader slot: the block goes back to
  your validator at once, and it packs the rest of the slot. The
  session reconnects after a backoff of at most 1 s.
- Gossip keeps the builder's TPU for 5 s after it goes away, so a
  short disconnect does not move it, then advertises your own again
  (`yucacl: no active builder for 5.0 s; advertising this validator's own TPU`).
- The builder is active but sends nothing: when no batch for a slot it
  owns has come 40 ms after the slot opened, your validator takes back
  the rest of that slot and of its 4-slot leader window, and packs them
  itself, its own transactions included (`yucacl: no builder batch for
  slot <slot> 40 ms after it opened`). The next window is the builder's
  again.
- The builder is active but late: a slot with batches holds only what
  the builder sent in time. Your own transactions wait in your
  validator for a slot it packs itself.

## Hot spare

The builder keeps one session per identity and ends the older one, so
two machines running the same identity knock each other off. The
machine giving up the identity always leaves it first.

The spare runs the client enabled, with the same `builders`. While it
stands by it runs an identity of its own: a keypair file
(`[paths] identity_key` an unstaked key), or a junk key made in memory
at each start (`[failover] boot_to_standby = true`, which the
Firedancer docs recommend, or a validator that gave its identity up
through failover). The builder admits neither, so its firewall drops
the spare's connection. Until the spare takes your identity, `state0`
never gets past `connecting`, and the log shows this every 6 to 7 s:

```
yucacl: disconnected from the primary builder <ip>:18200: no BuilderHeartBeat for 6 s; reconnecting in <t> s
```

Leave the spare out of the session alerts in [Health](#health). It
cannot test its path to the builder before the switch: check instead
that its outbound firewall lets TCP 18200 out, and that it connects
from the address it will advertise in gossip.

An identity switch closes the session and reconnects under the new
identity at once (`yucacl: identity switched to <pubkey>, reconnecting`).
The builder lets the spare in once it sees your identity at the spare's
gossip address, about one to two minutes after the switch. A leader
slot that opens before then is built by your validator. To have the
builder build your next leader slot, switch a few minutes before it.

### Between two Firedancer validators

Use Firedancer's failover. Each validator listens for the other on TCP
8010 (`[failover] listen_port`, on by default), so that port must be
open between the two machines. On the spare:

```bash
sudo ./firedancer-linux-amd64 failover promote /path/to/identity.json
```

The machine running the identity finishes a leader slot under way,
switches to a junk key and hands its vote history over, and the spare
takes the identity. With `boot_to_standby`, leave the keypair out: the
spare takes the one in `[paths] identity_key`.

When the other machine is down, `failover takeover` takes the identity
without it. A takeover that cannot reach the other machine starts from
an empty vote history and skips every check on it. If that machine can
still sign, both vote and produce blocks as the identity. Take over only
once the other machine is stopped, never on both machines at once, and
read the [failover guide](https://docs.firedancer.io/guide/failover.html)
first.

Before you restart a machine that gave the identity up, set
`[failover] boot_to_standby = true` on it, or point its
`[paths] identity_key` at its own unstaked key. If it boots under the
identity while the other machine runs it, the duplicate instance check
stops the other machine. After a `failover takeover`, do this on the
machine that was down before it starts again.

### From or to an Agave validator

Move the identity by hand, outside your leader slots:

```bash
# 1. On the machine giving up the identity: switch to its own unstaked
#    identity. Firedancer leaves the identity's vote history as a .bak
#    in its [paths] vote_history ([paths] base when empty).
sudo ./firedancer-linux-amd64 set-identity --config /path/to/config.toml /path/to/own-identity.json
scp /path/to/vote_history/vote_history-<identity pubkey>.bin.bak spare:/tmp/vote_history-<identity pubkey>.bin

# 2. On a Firedancer spare: take the identity with that vote history.
sudo ./firedancer-linux-amd64 set-identity --config /path/to/config.toml \
    /path/to/identity.json --vote-history-file /tmp/vote_history-<identity pubkey>.bin
```

To an Agave spare: copy the `.bak` file into the spare's ledger
directory as `vote_history-<identity pubkey>.bin`, then run
`agave-validator --ledger /path/to/ledger set-identity /path/to/identity.json`
there. From an Agave validator: run `set-identity` to its own unstaked
key there, copy `/path/to/ledger/vote_history-<identity pubkey>.bin`
to the spare, then run step 2 above.

Always pass the vote history file, from a path outside the spare's
`[paths] vote_history`: it keeps the two machines from voting or leading
the same window. The Firedancer docs have the details under
[Manual failover](https://docs.firedancer.io/api/cli.html#manual-failover).

After the switch, run `get-yucacl` on the machine that took the
identity. With `[tiles.bundle]`, `active` stays `none` until its Block
Engine connection reports a block builder.

## Turn it off

At runtime, with no restart:

```bash
# close the session, take the block back and advertise your own TPU at once
sudo ./firedancer-linux-amd64 set-yucacl --config /path/to/config.toml --disable

# connect again
sudo ./firedancer-linux-amd64 set-yucacl --config /path/to/config.toml --enable
```

The change lasts until the next restart, which reads the config again.
A client turned off this way stays off through an identity switch. To
turn the client off for good, set `[tiles.yucacl] enabled = false` and
restart outside your leader slots.

## Upgrade

An upgrade is a restart on the new binary, outside your leader slots.
The release's changelog (`src/disco/yucacl/CHANGELOG.md` on the release
branch) says what changed, and whether the builder must change with
it.

```bash
sudo systemctl stop firedancer
# install the new binary
./firedancer-linux-amd64 mem --config /path/to/config.toml
sudo systemctl start firedancer
sudo ./firedancer-linux-amd64 get-yucacl --config /path/to/config.toml
```

Run `configure init all` again before the start if the release or your
config changed the tiles or the pages (`mem` prints them). The systemd
unit in [`setup.md`](setup.md) does it at each start. If you set
`[layout] affinity` by hand, check the string against `mem` too.

While the validator is down, a hot spare can hold the identity. Before
you start this machine again, make sure it will not boot under the
identity the spare now runs ([Hot spare](#hot-spare)).

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| Boot stops: `` `tiles.yucacl.enabled` needs `layout.enable_block_production` `` | Set `[layout] enable_block_production = true` |
| Boot stops on another `tiles.yucacl` message | List the builder as `host:port`, without `https://`, and keep `bundle_streams` from 1 to 4 |
| Boot or `mem` stops: `auto layout cannot set affinity for tile ... because all the CPUs are already assigned` | The host has fewer CPUs than `affinity = "auto"` needs for this config. A host with 24 CPUs is refused, with the client or without it |
| Boot stops: `Config file contains unrecognized key`, then `Failed to parse config file` | This release does not have the key it names. Remove it |
| Boot warns `ignoring deprecated config option` | The key it names does nothing in this release. Remove it |
| `state0` never gets past `connecting`; log `disconnected from the ... builder ...: no BuilderHeartBeat for 6 s` (`silence`) | The builder's firewall drops your connection, or TCP 18200 does not get out. The firewall drops a connection from any address other than your validator's gossip address, and from a validator the builder does not admit. Check that the client connects from your gossip address, and your outbound firewall. Expected on a spare until it takes your identity, and for a minute or two after the switch ([Hot spare](#hot-spare)). If all of that checks out, the builder may be down: write to contact@yuca.gg |
| `state0` never gets past `connecting`; log `disconnected from the ... builder ...: the TCP connect failed` (`connect_fail`) | Something refused the connection: your own outbound firewall, or the builder's host with nothing listening on 18200. Check the address in `builders` and your firewall. If both are right, write to contact@yuca.gg |
| Log `refused the proof (...): signature does not verify`, then `the authentication failed` (`auth_fail`) | The builder does not verify the proof this release signs. Write to contact@yuca.gg to ask which release the builder accepts |
| Log `refused the proof (... gRPC status 8-resource exhausted): every session slot is taken`, then `the authentication failed` (`auth_fail`) | The builder holds its 64 sessions. The client tries again within a second and gets in once a session ends. Your validator builds its own blocks until then |
| Log `refused the proof (... gRPC status 7-permission denied): validator is not in the allowlist`, then `the authentication failed` (`auth_fail`) | This machine connects from an address the builder lets in, under an identity the builder does not admit. Expected on a machine that just gave up your identity: gossip still shows your identity at its address until the builder's next refresh, within a minute or two, and its connection is dropped after that. If your validator is newly admitted, this clears within a minute or two |
| Log `ended the session (... gRPC status 7-permission denied): removed from the allowlist`, then `the builder ended the session` (`stream_end`) | The builder no longer admits your identity. The firewall drops your reconnects after that |
| Log `ended the session (... gRPC status 10-aborted): replaced by a newer session of this validator`, then `the builder ended the session` (`stream_end`) | Another machine connected with your identity. Run it on one machine only, see [Hot spare](#hot-spare) |
| Log `yucacl: no block builder from the Block Engine: the tip crank cannot run, so no builder takes the block` | With `[tiles.bundle]`, your Block Engine connection has not reported a block builder yet. Check `[tiles.bundle]` and its log. Your validator builds its own blocks until it does |
| Log `yucacl: no builder session in the last 30 seconds`, every 30 s | The session is not healthy. The disconnect lines before it say why |
| `state0=healthy`, `standby0=true`, `active=none`; log `yucacl: no active builder` | The builder is on standby. Write to contact@yuca.gg |
| `get-yucacl` or `set-yucacl` fails: `the running validator has no yucacl tile` | The validator started without the client. Set `[tiles.yucacl] enabled = true` and restart |

## Health

Prometheus serves the metrics at `http://127.0.0.1:7999/metrics` by
default. Each series carries the tile that owns it:
`kind="yucacl",kind_id="0"` for `yucacl_*`, `kind="pack"` for
`pack_yucacl_*` and `kind="motor"` for `motor_yucacl_*`. Counters end
in `_total`. The `yucacl_session` label is `primary`, the session with
the builder.

| Metric | Healthy | Alert when |
| --- | --- | --- |
| `yucacl_enabled` | `1` | `0` and you did not run `set-yucacl --disable` |
| `yucacl_healthy` | `1`: the builder is active | `0` for more than a minute while `yucacl_enabled` is `1` |
| `yucacl_state{yucacl_session="primary"}` | `4` (healthy) | Below `4` for more than a minute |
| `yucacl_block_builder_reported` | `1` with `[tiles.bundle]` | `0` for more than a minute while `yucacl_bundle_tile` is `1` |
| `yucacl_disconnect_reason_total{yucacl_disconnect="auth_fail"}` | Flat | Any increase |
| `yucacl_disconnect_reason_total{yucacl_disconnect="stream_end"}` | Flat | Any increase |
| `yucacl_healthy_leader_slot_total{yucacl_healthy_slot="no_fresh_work"}` | Flat | It keeps growing: the builder owned slots and sent nothing for them |
