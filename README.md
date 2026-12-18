![ztreamer by Zcash Labs](./banner.png)

# ztreamer [![GitHub Actions][gha-badge]][gha] [![X][x-badge]][x]

[gha]: https://github.com/zcashlabs/ztreamer/actions/workflows/ci.yml
[gha-badge]: https://github.com/zcashlabs/ztreamer/actions/workflows/ci.yml/badge.svg?branch=master
[x]: https://x.com/zcashlabs
[x-badge]: https://img.shields.io/twitter/follow/zcashlabs

A high-performance [Zcash](https://z.cash) indexer and light-wallet server, built by [Zcash Labs](https://zcashlabs.com). ztreamerd reads the chain from a [zakura](https://github.com/zakura-core/zakura) node, writes a compact index, and serves `lightwallet-protocol` from that index.

## Install

Install [Protocol Buffers](https://protobuf.dev/installation/), then:

```console
cargo install --locked --git https://github.com/zcashlabs/ztreamer ztreamerd
```

Add `--features otlp` for the trace export over OTLP/gRPC (`--otlp-endpoint`). The default build has no trace export.

Add `--features epk-shift` to store and serve `[2^64] * epk` for each Orchard and Ironwood action (field 5 of `CompactOrchardAction`). A wallet can use it to do trial decryption with 64 doublings instead of 128. The feature changes the index format. A build with it cannot open, replicate or restore an index of a build without it, so build the index again when you change it.

### Docker

Prebuilt multi-arch images (`linux/amd64` and `linux/arm64`) are published to GitHub Container Registry at `ghcr.io/zcashlabs/ztreamer`:

- `ghcr.io/zcashlabs/ztreamer:latest` and `:<version>` (for example `:0.2.0`) on release tags
- `ghcr.io/zcashlabs/ztreamer:master` and `:sha-<commit>` on pushes to `master`

The image runs `ztreamerd` as a non-root user with no shell. `/var/lib/ztreamer` stores the index and, in embedded mode, the Zakura node state.

```console
docker run -d --name ztreamer -v ztreamer:/var/lib/ztreamer -p 9067:9067 -p 8233:8233 \
  ghcr.io/zcashlabs/ztreamer:latest
```

To build locally instead:

```console
docker build -t ztreamer .
docker run -d --name ztreamer -v ztreamer:/var/lib/ztreamer -p 9067:9067 -p 8233:8233 ztreamer
```

Passing arguments to `docker run` replaces the default `CMD`. Keep the listen flags, otherwise `ztreamerd` binds to loopback and is unreachable outside the container:

```console
docker run -d --name ztreamer -v ztreamer:/var/lib/ztreamer -p 9067:9067 \
  ghcr.io/zcashlabs/ztreamer:latest \
  --grpc-listen 0.0.0.0:9067 --metrics-listen 0.0.0.0:9999 \
  --remote-rpc https://user:password@host:8232
```

To give the embedded node a zakura configuration, mount the file and add `--zakura-config FILE`. The build runs on all x86-64 and aarch64 CPUs. The build arguments are `PROFILE` (default `maxperf`), `RUSTFLAGS` and `FEATURES` (Cargo features, for example `epk-shift`). To make a build for the CPU type of the build host only, add `--build-arg RUSTFLAGS="-C target-cpu=native"`.

## Modes

ztreamerd has two modes. Both modes write the same index and serve the same gRPC API.

| Mode | Command | Chain source |
| --- | --- | --- |
| Embedded | `ztreamerd --zakura-config zakura.toml` | A zakura node in the ztreamerd process |
| Remote | `ztreamerd --remote-rpc URL` | Sealed ranges from snapshots or peers, then a remote zakura node over JSON-RPC |

### Embedded

This is the default mode. The zakura configuration file is optional. The embedded node also serves:

- `CompactTxStreamer` over v2 P2P, for peer-to-peer light wallets;
- the zakura JSON-RPC requests, when the zakura configuration sets `[rpc] listen_addr`.

### Remote

ztreamerd starts no node. `--remote-rpc` selects this mode, and `--replicate-from` and `--snapshot-key` need it. This mode does not serve P2P or JSON-RPC.

On mainnet, ztreamerd serves consensus branch IDs from the activation heights it was built with. It refuses to start when the remote node reports a different NU8 activation height, so upgrade ztreamerd together with the node.

First, ztreamerd imports sealed ranges from the one `--replicate-from` source. On mainnet, the default source is `https://snapshot.ztreamer.sh/mainnet`. On other networks without `--replicate-from`, ztreamerd skips the import and catches up directly from the remote node over JSON-RPC. The remote node verifies the import. Then ztreamerd reads the blocks above the import from the remote node, and follows its head. For each range that it seals above the import, ztreamerd writes the snapshot metadata from the remote node. Thus the Replicator and `export-snapshot` of a replica serve each sealed range. A source is:

- the `http://` or `https://` base URL of a snapshot; or
- the `host:port` of a ztreamerd peer. The peer serves the Replicator service on its gRPC listener, without TLS.

The import refuses a manifest that the built-in snapshot key did not sign. To import a snapshot of `export-snapshot`, give its 32-byte Ed25519 verification key as hex: `--snapshot-key HEX`. The import also refuses a manifest of a different network or genesis block.

When the index has sealed ranges and the source is out of reach, ztreamerd logs a warning and reads the blocks above the index from the remote node.

The remote node sets the network (mainnet, testnet, or regtest). The index must be of the same network. To give the node credentials, use one of these:

- HTTP basic auth in the URL: `https://user:password@host:8232`;
- a cookie file: `--remote-rpc-cookie FILE`.

With no credentials and a loopback URL, ztreamerd uses the default zakura cookie file, if it exists. It does not send this cookie to other hosts.

## Listeners

| Listener | Flag | Default | Serves |
| --- | --- | --- | --- |
| gRPC | `--grpc-listen` | `127.0.0.1:9067` | `CompactTxStreamer` and Replicator |
| Prometheus | `--metrics-listen` | `127.0.0.1:9999` | Metrics |

The gRPC listener uses plaintext. For TLS, give a PEM certificate chain and its PEM private key:

```console
ztreamerd --zakura-config zakura.toml \
  --grpc-listen 0.0.0.0:9067 \
  --tls-cert /etc/letsencrypt/live/ztreamer.example/fullchain.pem \
  --tls-key /etc/letsencrypt/live/ztreamer.example/privkey.pem
```

Restart ztreamerd after a certificate change. The Prometheus listener has no TLS. Keep it private, or put it behind a reverse proxy.

## Logs and traces

| Flag | Environment | Default | Effect |
| --- | --- | --- | --- |
| `--log-filter` | `RUST_LOG` | `info` | Log filter, in `RUST_LOG` syntax. A directive that is not valid stops ztreamerd. |
| `--log-format` | | `text` | `text` or `json`. A JSON event has the list of its spans. |
| `--otlp-endpoint` | `OTEL_EXPORTER_OTLP_ENDPOINT` | | OTLP/gRPC collector, for example `http://localhost:4317`. ztreamerd sends its spans there. Needs a build with the `otlp` feature. |
| `--otlp-filter` | | the log filter | Filter of the spans that ztreamerd sends to the collector. |

The span resource has `service.name = ztreamerd` and `service.version`. With a subcommand, give these flags after the subcommand name.

ztreamerd sets the tracing and the metrics of the embedded Zakura node. It refuses a Zakura configuration with a `[tracing]` or a `[metrics]` section.

## Snapshot export

```console
ztreamerd export-snapshot --index-dir ztreamer-index --out snapshot --signing-key key.seed
```

This command writes the sealed ranges of an index as a snapshot. The remote mode can import this snapshot. The signing key is a raw 32-byte Ed25519 seed. An export into the same directory writes only the new ranges. Give `--index-dir` and `--index-map-size` after the subcommand name.

## Index size

`--index-map-size` sets the maximum LMDB map size. The default is 64 GiB. On 2026-10-27, the mainnet index at height 3,532,489 was 17.3 GiB.

## Protocol compatibility

ztreamerd implements all `lightwallet-protocol` methods, with these differences:

- `GetBlock` overlays legacy transparent data (`vin`/`vout`) on demand from the node without storing it in the compact index, so each indexed `GetBlock` call performs one full-block node read. With `--pq-compact-support`, `GetBlock` (from NU8 onward), `GetBlockRange`, and `GetMempoolTx` also serve post-quantum transparent data (`pqVin`/`pqVout`) on demand from the node, and `GetLightdInfo` reports `pqCompactSupport = true`. Use `GetBlockRange` with shielded `poolTypes` for index-only reads.
- `GetBlockRange` accepts transparent and (with `--pq-compact-support`) post-quantum transparent filters, but these requests do not use the index. Do not use ztreamerd for transparent scans.
- `GetTaddressBalanceStream` accepts up to 10,000 messages per request.
  Repeated addresses count toward the limit. Each address contributes to the balance once.

In the embedded mode, ztreamerd serves 24 of the 27 JSON-RPC requests of Zaino direct mode. It does not serve `getblockdeltas`, `getspentinfo` and `gettxoutsetinfo`.

### PQ address history

`pqTransparentSupport` requires a Zakura transparent index with Bonsai support. It is independent of `--pq-compact-support`. Both `GetTaddressTransactions` and `GetTaddressTxids` require a start height for PQ addresses. The end is inclusive. An omitted or zero end selects the node's best tip once. A start above that default gives an empty range. A reversed explicit range is invalid, and an unavailable end fails the request.

Zakura indexes receipts and spends with the finalized blocks and merges the best non-finalized chain's changes on reads. A spend can match even when its funding transaction predates the range. ztreamerd pins the end hash, reads transactions directly from the same node, and checks coverage at the end of the stream, even for zero matches. If the tip changes during a read, it checks the pinned end and retries that read at the original bounds. Wait for final `OK` before using any rows for discovery. Balances and UTXOs describe live mined state, not a snapshot at the history end.

Use one trusted Zakura node for `--remote-rpc`. Its `getaddresstxids` returns IDs without an independent index height or snapshot token. Coverage relies on Zakura's synchronous index and a stable node identity. Tip checks cannot detect a proxy mixing nodes, a silently incomplete third-party index, or an administrative rollback and restoration of the identical tip between checks.

## Benchmarks

### Historical indexing

| Metric                  |          Result |
| ----------------------- | --------------: |
| Genesis to serving      |            92 s |
| Index rate              | 37,848 blocks/s |
| Index size              |          16 GiB |
| Peak Physical Footprint |        3.66 GiB |
| Total CPU seconds       |             493 |

This benchmark indexed mainnet from genesis to height 3,459,912. It used an M3 Ultra with 512 GiB RAM and a warm cache.

### Serving

`scripts/benchmark-serving.sh` measures a running server: RPC latency, range-size scaling, concurrent requests and compact-block wallet sync. It writes the request samples and the summaries as CSV and JSON. [The benchmark guide](benchmarks/README.md) gives the workloads, the fixtures, and how to compare HEAD with a release.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
