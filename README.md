# FireYuca

FireYuca is Firedancer with the Yuca leader client. This is how to run
it. In your leader slots a Yuca builder builds the block, and your
validator executes and shreds it. When no builder is active (its session
dropped, or it sent no heartbeat for 6 s), your validator goes back to
its own block production at once.

Your validator keeps a session with two builders, a primary and a
secondary, authenticated with its identity key. While a builder is active,
gossip advertises the builder's TPU as yours.

The current release, `v26.11.3+fireyuca.1`, is Firedancer v26.11.3 with
the client tile, `yucacl`. Firedancer v26.11 is full Firedancer and runs
Alpenglow only: it has no Frankendancer build and no Tower. The release
announces gossip client id 17, `FireYuca`, with the client on or off.

The source of a release is its tag in this repository, on branch
`v26.11.3+fireyuca`: Firedancer's tag `v26.11.3` plus one commit. That
branch has the client's own reference (`src/disco/yucacl/README.md`,
every metric included) and its changelog.

- [`setup.md`](setup.md): first boot, step by step, with the example
  config and systemd unit
- [`releases.md`](releases.md): download and verify the binary
- [`config.example.toml`](config.example.toml): a complete config for a
  validator moving from Agave, each key with the Agave flag it replaces

Running Agave? See [AgaveYuca](https://github.com/yuca-gg/agaveyuca).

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
- Network: outbound TCP 18200 to both builders (plaintext gRPC), and
  outbound UDP to the active builder's shred receivers, which the
  builder sends. The client listens on nothing. Firedancer's own
  inbound ports are in [`setup.md`](setup.md#4-open-the-network).
- Allowlisting: the builders accept only the identities on their
  list, and open TCP 18200 only to the IPs on it. Before the first boot,
  send the team:
  - your validator identity pubkey;
  - the identity each hot spare runs while it stands by, if it boots
    from a keypair file of its own ([Hot spare](#hot-spare));
  - the public IPv4 address of every machine that will run the client,
    spares included.
- One more tile: one CPU core and 32 more 2 MiB huge pages (64 MiB);
  gigantic pages do not change. Run `firedancer mem` for your own
  config.

`[tiles.bundle]` (the Jito Block Engine) is optional. Without it the
builder builds from its own TPU only, with no Block Engine bundles and
no tips.

## Config

The config additions, every key with its default, are in
[`setup.md`](setup.md#3-add-the-client-to-the-config). The builders,
primary first, at the addresses the team sends you:

```toml
builders = [ "<primary builder>:18200", "<secondary builder>:18200" ]
```

With `[tiles.bundle]`, no builder takes the block until your Block
Engine connection reports a block builder. Without it, the validator
boots with this warning, and a builder takes the block as soon as its
session is up:

```
[tiles.yucacl] without [tiles.bundle]: no Block Engine bundles and no tip crank; the builder builds from its TPU only
```

The connection to a builder is plaintext gRPC over TCP, with no TLS.
Your identity's signature of the builder's challenge authenticates your
validator when a session opens. Nothing authenticates the builder, so
let that traffic out only to the builders' addresses.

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
url1=203.0.113.11:18200
addr1=203.0.113.11:18200
state1=healthy
standby1=true
active=0
tpu_advert=builder
tpu=<builder TPU ip:port>
tpu_fwd=<builder TPU forward ip:port>
```

| Field | Meaning |
| --- | --- |
| `enabled` | `false` while `set-yucacl --disable` holds the client off |
| `url<i>`, `addr<i>` | Builder `i` as configured and as resolved. `0` is the primary, `1` the secondary |
| `state<i>` | `disconnected`, `connecting`, `authenticating`, `live` (identity accepted) or `healthy` (live, builder config received). Both should be `healthy` |
| `standby<i>` | `true` when the builder's last heartbeat said standby |
| `active` | The builder that builds your leader slots, or `none` |
| `tpu_advert` | The TPU gossip advertises: `builder`, `pending` (handed to gossip, not taken yet) or `own` |
| `tpu`, `tpu_fwd` | The base ports the builder gave, or `own`. Gossip advertises the QUIC ports, 6 above |

With `[tiles.bundle]`, `active=none` with both sessions `healthy` and
neither on standby means the Block Engine has not reported a block builder yet.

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

- No builder is active when a leader slot opens: your validator packs
  the slot from its own transactions and Block Engine bundles, as
  Firedancer does without the client.
- The builder goes away during a leader slot: the block goes back to
  your validator at once, and it packs the rest of the slot. The
  session reconnects after a backoff of at most 1 s.
- Gossip keeps the builder's TPU for 5 s with no active builder, so a
  short disconnect does not move it, then advertises your own again
  (`yucacl: no active builder for 5.0 s; advertising this validator's own TPU`).
- The builder is active but late: a slot the builder owns holds only
  what the builder sent in time. Your validator does not fill it from
  its own transactions.
- With two builders, the one whose heartbeat does not say standby
  builds, the primary if both do. When it goes away and the other is
  healthy and not on standby, the other builds from the next leader
  slot. A builder on standby does not take over by itself.

## Hot spare

A builder keeps one session per identity and ends the older one, so two
machines running the same identity knock each other off. The machine
giving up the identity always leaves it first.

The spare runs the client enabled, with the same `builders`, and its
public IP is on the builders' list. What it stands by under decides the
rest:

- A keypair file of its own (`[paths] identity_key` an unstaked key):
  send that pubkey to the team too. Its sessions then come up under
  that identity and stay up doing nothing, so a wrong address or a
  closed firewall shows before the switch.
- A junk key made in memory at each start (`[failover] boot_to_standby
  = true`, which the Firedancer docs recommend, or a validator that
  gave its identity up through failover): no list can hold that key.
  The builders refuse it (`validator is not in the allowlist`), the
  client tries again within a second, and the sessions come up once the
  machine holds your identity.

An identity switch closes both sessions and reconnects under the new
identity at once (`yucacl: identity switched to <pubkey>, reconnecting`).
A leader slot that opens before the new sessions are up is built by
your validator.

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
spare takes the one in `[paths] identity_key`. When the other machine is
down, `failover takeover` takes the identity without it. Read the
[failover guide](https://docs.firedancer.io/guide/failover.html) before
using it: a takeover can start from an empty vote history.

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

Always pass the vote history file, from a path outside the spare's
`[paths] vote_history`: it keeps the two machines from voting or leading
the same window. An Agave validator keeps the file in its ledger
directory as `vote_history-<identity pubkey>.bin`. The Firedancer docs
have the details under
[Manual failover](https://docs.firedancer.io/api/cli.html#manual-failover).

After the switch, run `get-yucacl` on the machine that took the
identity. With `[tiles.bundle]`, `active` stays `none` until its Block
Engine connection reports a block builder.

## Turn it off

At runtime, with no restart:

```bash
# close both sessions, take the block back and advertise your own TPU at once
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
branch) says what changed, and whether the builders must change with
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

While the validator is down, a hot spare can hold the identity.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| Boot stops: `` `tiles.yucacl.enabled` needs `layout.enable_block_production` `` | Set `[layout] enable_block_production = true` |
| Boot stops on another `tiles.yucacl` message | List one or two different builders as `host:port`, without `https://`, and keep `bundle_streams` from 1 to 4 |
| Boot or `mem` stops: `auto layout cannot set affinity for tile ... because all the CPUs are already assigned` | The host has fewer CPUs than `affinity = "auto"` needs for this config. A host with 24 CPUs is refused, with the client or without it |
| Boot stops: `Config file contains unrecognized key`, then `Failed to parse config file` | This release does not have the key it names. Remove it |
| Boot warns `ignoring deprecated config option` | The key it names does nothing in this release. Remove it |
| `state` stuck at `connecting`; log `disconnected from the ... builder ...: no BuilderHeartBeat for 6 s` or `the TCP connect failed` | TCP 18200 does not get through. Check your outbound firewall and that the team has this machine's IP |
| Log `refused the proof (...): signature does not verify`, then `the authentication failed` (`auth_fail`) | The builder does not verify the proof this release signs. Ask the team which release the builders take |
| Log `refused the proof (... gRPC status 7-permission denied): validator is not in the allowlist`, then `the authentication failed` (`auth_fail`) | The identity this machine runs is not on the list. Send it to the team. On a spare with a keypair file, it is the spare's own identity. On a spare under a junk key it is expected until the spare takes your identity |
| Log `ended the session (... gRPC status 10-aborted): replaced by a newer session of this validator`, then `the builder ended the session` (`stream_end`) | Another machine connected with your identity. Run it on one machine only, see [Hot spare](#hot-spare). With `removed from the allowlist` instead, ask the team |
| Log `yucacl: no block builder from the Block Engine: the tip crank cannot run, so no builder takes the block` | With `[tiles.bundle]`, your Block Engine connection has not reported a block builder yet. Check `[tiles.bundle]` and its log. Your validator builds its own blocks until it does |
| Log `yucacl: no builder session in the last 30 seconds`, every 30 s | No session is healthy. The disconnect lines before it say why |
| `state0=healthy`, `standby0=true`, `active=none`; log `yucacl: no active builder` | The builders are on standby. Tell the team |
| `get-yucacl` or `set-yucacl` fails: `the running validator has no yucacl tile` | The validator started without the client. Set `[tiles.yucacl] enabled = true` and restart |

## Health

Prometheus serves the metrics at `http://127.0.0.1:7999/metrics` by
default. Each series carries `kind="yucacl",kind_id="0"`, and counters
end in `_total`.

| Metric | Healthy | Alert when |
| --- | --- | --- |
| `yucacl_enabled` | `1` | `0` and you did not run `set-yucacl --disable` |
| `yucacl_healthy` | `1`: a builder is active | `0` for more than a minute while `yucacl_enabled` is `1` |
| `yucacl_state{yucacl_session="primary"}`, `{yucacl_session="secondary"}` | `4` (healthy) | Below `4` for more than a minute |
| `yucacl_block_builder_reported` | `1` with `[tiles.bundle]` | `0` for more than a minute while `yucacl_bundle_tile` is `1` |
| `yucacl_disconnect_reason_total{yucacl_disconnect="auth_fail"}` | Flat | Any increase |
| `yucacl_disconnect_reason_total{yucacl_disconnect="stream_end"}` | Flat | Any increase |
| `yucacl_healthy_leader_slot_total{yucacl_healthy_slot="no_fresh_work"}` | Flat | It keeps growing: the builder owned slots and sent nothing for them |
