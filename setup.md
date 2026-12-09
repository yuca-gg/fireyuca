# Bring up the validator

Follow these steps in order. [`README.md`](README.md) is the reference
for each piece.

## 1. Send the team your identities and IPs

Send the team:

- your validator identity pubkey;
- the unstaked identity pubkey of each machine that stands by under a
  keypair file of its own ([Hot spare](README.md#hot-spare));
- the public IPv4 address of every machine that will run the client.

Then wait for the go-ahead, which comes with the builders' addresses.
Until then the sessions fail with
`auth_fail` (identity not listed) or never get past `connecting` (IP not
listed).

## 2. Download the binary

Download the current release and check its checksum, as in
[`releases.md`](releases.md). Put it on the host that runs Firedancer
today, next to the binary you run now, and keep that one to go back to.

## 3. Add the client to the config

Moving from Agave: start from [`config.example.toml`](config.example.toml)
instead. It already holds everything below, and each key names the Agave
flag it replaces. Then go to [step 4](#4-open-the-network).

Add this to the config you run Firedancer with today. If your config
already sets one of these keys, change it there instead: boot refuses a
key set twice (`duplicate key`).

```toml
[layout]
    # Run the tiles involved in block production. Default true. The client needs it.
    enable_block_production = true

[tiles.yucacl]
    # Run the yucacl tile. Default false.
    enabled = true

    # The builders, at most two, primary first: host:port, plaintext gRPC,
    # resolved once at boot. Default [].
    builders = [ "<primary builder>:18200", "<secondary builder>:18200" ]

    # ForwardBundles streams each session opens for the Jito bundles
    # forwarded to the active builder, 1 to 4. Default 1.
    bundle_streams = 1

# Optional: the Jito Block Engine. Keep your [tiles.bundle] as you run
# it today. Without it the builder builds from its own TPU only, with no
# Block Engine bundles and no tips. The keys it takes:
#
# [tiles.bundle]
#     # Receive bundles from a remote block engine. Default false.
#     enabled = true
#     # The URL of the block engine. Default "".
#     url = "https://<region>.mainnet.block-engine.jito.wtf"
#     # The tip distribution program, Jito's on mainnet. Default "".
#     tip_distribution_program_addr = "4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7"
#     # The tip payment program, Jito's on mainnet. Default "".
#     tip_payment_program_addr = "T1pyyaTNZsKv2WcRAB8oVnk93mLJw2XzjtVYqCsaHqt"
#     # The authority that decides the tip distribution, base58. Default "".
#     tip_distribution_authority = "<your tip distribution authority>"
#     # Your share of the tips, in basis points. Default 0.
#     commission_bps = 0
```

If your config still sets `[consensus] alpenglow`, remove it: this
release runs Alpenglow only and ignores the key with a warning.

If you set `[layout] affinity` by hand, add one CPU for the `yucacl`
tile ([Config](README.md#config)).

Check the memory the config needs, the client included:

```bash
./firedancer-linux-amd64 mem --config /path/to/config.toml
```

## 4. Open the network

Open outbound TCP 18200 to both builders, and outbound UDP to the
builder's shred receivers.

Moving from Agave: Firedancer does not use `--dynamic-port-range`. Open
inbound the ports in [`config.example.toml`](config.example.toml): UDP
gossip (8001, also TCP), TPU (9001, 9007), shreds (8003), repair (8701,
8702) and votes (8004).

With a Firedancer hot spare, open TCP 8010 between the two machines:
failover uses it to hand the identity over
([Hot spare](README.md#hot-spare)).

## 5. Start the validator

Run this identity on one machine only. If a spare already runs with it,
move the spare to its own identity first ([Hot spare](README.md#hot-spare)).

Moving from Agave, outside your leader slots: stop Agave, then copy its
vote history into `[paths] vote_history`, owned by `[user]`. Firedancer
reads the same file. Without it Firedancer boots as if the identity
never voted (`vote history file ... does not exist, creating it`), and
can vote again on slots Agave already voted on.

```bash
sudo systemctl stop agave-validator
cp /path/to/ledger/vote_history-<identity pubkey>.bin /path/to/vote_history/
chown sol: /path/to/vote_history/vote_history-<identity pubkey>.bin
```

```bash
sudo ./firedancer-linux-amd64 configure init all --config /path/to/config.toml
sudo ./firedancer-linux-amd64 run --config /path/to/config.toml
```

`configure init all` reserves the huge and gigantic pages and sets the
sysctls. Run it again after every reboot, and after a change of release
or config that changes the pages. Or run Firedancer as a systemd unit,
which does it before each start:

```ini
# /etc/systemd/system/firedancer.service
[Unit]
Description=FireYuca (Firedancer with the Yuca leader client)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=root
ExecStartPre=/path/to/firedancer-linux-amd64 configure init all --config /path/to/config.toml
ExecStart=/path/to/firedancer-linux-amd64 run --config /path/to/config.toml
LimitNOFILE=1024000
LimitMEMLOCK=infinity
TimeoutStopSec=120

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl start firedancer
```

If boot stops, the message says why ([Troubleshooting](README.md#troubleshooting)).

## 6. Check the sessions

```bash
sudo ./firedancer-linux-amd64 get-yucacl --config /path/to/config.toml
```

Both `state0` and `state1` should be `healthy`, `active=0` and
`tpu_advert=builder`. The full output and the log lines to expect are in
[Check it](README.md#check-it).
