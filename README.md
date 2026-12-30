# mqtt_xdp_bench

A Linux MQTT benchmark for mostly idle connections, small publishes, and subscribers. Each client uses FlowSDK’s sans-I/O MQTT state machine. smoltcp handles Ethernet, ARP, IPv4 and TCP. xsk-rs supplies the AF_XDP RX/TX queues. The default workload connects every client to a broker and maintains its MQTT session with keep-alives.

## Build

Install stable Rust with Cargo. On Ubuntu or Debian, build the release binary with the following commands.

```sh
sudo apt-get install build-essential clang llvm libclang-dev libelf-dev zlib1g-dev pkg-config m4
cargo build --release --locked
target/release/mqtt_xdp_bench --help
```

Use a Linux kernel with BPF and AF_XDP enabled. The build embeds the XDP program in the binary. Running it requires permission to load BPF, attach XDP, open AF_XDP sockets and lock UMEM. The examples use sudo.

## Releases

Push a tag matching `v` plus the package version in `Cargo.toml` (for example, `v0.2.1` for version `0.2.1`). CI builds and tests both architectures and publishes the archives to GitHub Releases. A version with a prerelease identifier, such as `0.2.1-rc.1`, produces a GitHub prerelease. Pull requests run the same build and tests.

Ubuntu 24.04 is the CI build and runtime test baseline for x86-64 and Arm64. The binaries use glibc, libelf and zlib. On an older distribution or one with an older glibc, build from source using the instructions above. Each archive includes dependency licenses and notices under `third-party/`.

Download the archive and its `.sha256` file for your architecture. This example runs on Ubuntu 24.04 on Arm64, including AWS Graviton.

```sh
package=mqtt_xdp_bench-aarch64-unknown-linux-gnu
sha256sum --check "$package.tar.gz.sha256" &&
  tar -xzf "$package.tar.gz" &&
  "./$package/mqtt_xdp_bench" --help
```

## Run

Choose a reachable broker and **source IPv4 addresses reserved for the benchmark**. Peers must be able to route or ARP for those addresses on the selected Ethernet interface. smoltcp answers ARP for them. Keep host management and other applications on separate addresses. On EC2, assign the client addresses or a private IPv4 prefix to the ENI through AWS. [EC2 prefix delegation](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-prefix-eni.html)

When sizing an EC2 instance for tracked flows, check its remaining connection allowance as well as RAM. The ENA metric `conntrack_allowance_available` reports how many more tracked connections the instance can establish. [EC2 connection tracking allowances](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/security-group-connection-tracking.html#connection-tracking-throttling)

This example uses four client addresses and 250,000 connections. The broker and source addresses are illustrative. The hold starts when every attempt has received CONNACK or failed.

```sh
sudo target/release/mqtt_xdp_bench --interface ens5 \
  --ifaddr 10.10.0.10-13 --prefix-len 24 --host 10.10.0.100 \
  --clients 250000 --connect-rate 2000 --keep-alive 60 --duration 180
```

For one million clients to the same broker IP and port, supply at least 16 source addresses, for example `--ifaddr 10.10.0.10-25 --clients 1000000`. Each address provides 62,500 source ports beginning at 1024. Source addresses can also be comma-separated. Supply `--gateway` for an off-subnet broker. For `--duration 0`, idle sessions stay open until interrupted. The first Ctrl-C requests an MQTT disconnect and TCP close. A second requests immediate termination.

For idle runs, `--close-rate N` paces graceful shutdown after the hold or first Ctrl-C. The rate is an average target in clients per second for this process. The first group of up to 64 clients starts closing immediately. Each later group waits at least 64/N seconds from the previous release. Delayed polls do not trigger catch-up bursts. A second Ctrl-C still exits immediately. Omitting the flag keeps the original shutdown behavior.

Publish a 32-byte payload at QoS 1. Each publisher appends its zero-based client index to the topic, as in the reference benchmark.

```sh
sudo target/release/mqtt_xdp_bench --interface ens5 --ifaddr 10.10.0.10 \
  --host 10.10.0.100 --action pub --clients 100 --messages 10 \
  --topic bench/events --payload-size 32 --qos 1 --mqtt-version 5
```

To keep a fixed share of clients publishing during an idle hold, set `--publisher-ratio` to a fraction or percentage. For example, `1%` and `0.01` both select 10,000 publishers and 990,000 idle clients from a total of one million.

```sh
sudo target/release/mqtt_xdp_bench --interface ens5 --ifaddr 10.10.0.10-25 \
  --host 10.10.0.100 --clients 1000000 --connect-rate 12000 --duration 180 \
  --publisher-ratio 1% --interval 1000 --topic bench/events --qos 1
```

The default action is `idle`. With `--publisher-ratio`, each process rounds the publisher count down and assigns the lowest client IDs to publish on their own topics. A positive ratio must select at least one client. Use `0%` for all idle or `100%` for all publishing. The startup output shows both counts.

Publishing starts once all clients are online. The benchmark staggers sends across each interval (default 1,000 ms), leaving 2% at each end, capped at 20 ms per side. It skips missed turns and keeps both roles connected until the hold ends or you interrupt it. A client error ends the mixed run. Use `--duration` for this workload. The separate `--action pub` workload uses `--messages` and starts publishing as each client connects. The final publish rate includes ramp-up and shutdown.

Subscribe until interrupted. The filter is literal unless it contains `{client}`, which expands to the client's index. Use another publisher to supply the messages.

```sh
sudo target/release/mqtt_xdp_bench --interface ens5 --ifaddr 10.10.0.11 \
  --host 10.10.0.100 --action sub --clients 100 --messages 0 \
  --topic 'bench/events/{client}' --qos 1
```

All modes use clean sessions. MQTT protocol levels 3, 4 and 5 correspond to MQTT 3.1, 3.1.1 and 5. Publish and subscribe support QoS 0, 1 and 2. A publisher allows one unacknowledged QoS 1/2 message per connection. QoS 0 counts sends accepted by the TCP stack. `--interval` is in milliseconds. `--timeout` bounds connection setup, stalled writes, MQTT acknowledgement waits and TCP shutdown. A missing PINGRESP expires after the negotiated keep-alive interval.

## Transport and memory

Use `--xdp-stats` to print Linux socket counters for each RX queue at shutdown. They cover the entire run, including ramp and shutdown. An empty fill ring, a full RX ring and invalid descriptors are separate diagnostics. Their sum cannot measure packet loss. If a counter query fails the benchmark reports it on stderr and keeps the MQTT result.

One event-loop thread services every RX queue on the selected interface. The XDP filter matches the broker, client IPv4 addresses, and ARP targets. Other traffic passes to Linux. The filter operates on untagged Ethernet and unfragmented IPv4. MQTT traffic is plaintext TCP. A managed BPF attachment detaches when the process exits.

Each queue shares 512 transmit and 512 receive frames of 4 KiB by default (4 MiB total). Use `--rx-frames` with a power of two to tune the receive pool per queue. The receive and fill rings grow to accommodate larger pools. For example, `--rx-frames 4096` reserves 18 MiB per queue. Account for all queues when sizing locked memory.

By default the program attaches native XDP and lets the AF_XDP bind negotiate copy or zero-copy. The startup line reports how many queues negotiated zero-copy. Select `--xdp-mode zero-copy` to require it, `copy` to force copying with native XDP, or `generic` for generic XDP with copying. The link MTU exposed to smoltcp is 1500 bytes. On a veth test link, disable TX checksum offload on the peer so the wire checksums are present. [Linux AF_XDP documentation](https://docs.kernel.org/networking/af_xdp.html)

Clients use sets of 64 TCP sockets. The receive path maps destination IPv4 and port directly to the owning set. Only sets with incoming traffic, connection ramp-up or expired deadlines are serviced. TCP buffers come from one arena with 128 bytes per direction per connection by default. MQTT packets can span multiple TCP windows. The benchmark feeds received fragments and timer expirations to one FlowSDK `SharedMqttEngine<Timestamp>` per connection and keeps unsent engine output until TCP accepts it.

The benchmark builds [FlowSDK 0.8.6](https://crates.io/crates/flowsdk/0.8.6) with `alloc` and `strict-protocol-compliance`. Each run creates one `Arc<MqttClientOptions>` and passes it to [`MqttEngine::try_new_shared_at`](https://github.com/emqx/flowsdk/blob/v0.8.6/src/mqtt_client/engine/config.rs) for every client. Each client retains its own ID, protocol state, timers and parser.

Each parser starts with an 8-byte buffer. Use `--parser-buffer` to tune its initial capacity independently of `--tcp-buffer`. The parser grows and reuses its allocation as larger packets arrive. `--max-packet` bounds the incoming MQTT body. The benchmark disables reconnect and session recovery, allows one outgoing QoS publication in flight per client and uses the engine’s next timer deadline to schedule work. An idle client requests a PINGREQ 250 ms before its negotiated keep-alive deadline. For MQTT 3.1 the benchmark uses FlowSDK’s packet encoder to emit the historical `MQIsdp` CONNECT header. FlowSDK drives the subsequent exchanges.

An x86-64 release probe retained one MQTT 5 engine per client after CONNECT and an in-memory CONNACK. The probe stored its engines in a contiguous vector. The live allocation column includes the engine object and its outstanding heap allocations. The final column is the median process RSS increase per client over three fresh processes. RSS depends on allocator rounding and which pages were touched.

| FlowSDK revision | Build and clock | Initial parser | Engine object | Live allocation/client | RSS increase/client |
| --- | --- | ---: | ---: | ---: | ---: |
| 0.8.2 | `std`, `Instant`, sessionless, 10k clients | 64 B | 1,584 B | 1,776 B | 1,868 B |
| 0.8.2 | `std`, `Timestamp`, benchmark options, 20k | 8 B | 1,560 B | 1,682 B | 1,750 B |
| 0.8.2 | `alloc`, `Timestamp`, benchmark options, 20k | 8 B | 1,328 B | 1,450 B | 1,513 B |
| `b763d1c` | `alloc`, `Timestamp`, benchmark options, 20k | 8 B | 1,160 B | 1,282 B | 1,346 B |
| 0.8.4 | `alloc`, `Timestamp`, benchmark options, 20k | 8 B | 1,160 B | 1,282 B | 1,347 B |
| 0.8.5 | `alloc`, `Timestamp`, benchmark options, 20k | 8 B | 1,160 B | 1,314 B | 1,379 B |
| 0.8.6 | `alloc`, `Timestamp`, owned options, 20k | 8 B | 1,160 B | 1,314 B | 1,381 B |
| 0.8.6 | `alloc`, `Timestamp`, shared options, 20k | 8 B | 840 B | 994 B | 1,059 B |

Sharing the options saved 320 live bytes per idle engine. A separate allocation trace of one shared engine found 840 bytes in the engine object, 128 bytes for the outgoing queue, 18 bytes for the client ID and 8 bytes for the parser. The total stayed at 994 bytes after two keep-alive exchanges. A QoS 0 subscription raised it to 1,386 bytes after SUBACK. The [full benchmark](#one-million-idle-clients) also includes TCP state, buffers, packet pools and scheduling.

With FlowSDK 0.8.2, `alloc` and the SDK's default 16 KiB initial parser capacity, live allocations were 17,840 bytes per engine in this probe. Starting the tuned engine with a one-byte buffer still yielded 1,450 bytes after CONNACK. Reducing the queue limits alone saved zero allocated bytes in the idle case because those queues allocate on demand. Enabling `shared-payloads` also yielded 1,450 allocated bytes with the benchmark options. [FlowSDK engine](https://github.com/emqx/flowsdk/blob/v0.8.2/src/mqtt_client/engine.rs)

To isolate the FlowSDK 0.8.2 parser setting on real connections, three fresh runs each connected 10,000 idle clients to Mosquitto with a one-second keep-alive. At full count the load generator used 35.6 MiB RSS with an 8-byte parser, 36.1 MiB with a 64-byte parser and 75.5 MiB with a 16 KiB parser. All three runs received every ping reply and closed with zero errors.

Live output shows online clients, CONNACKs, subscriptions, publishes, acknowledgements, deliveries, pings, errors and process RSS. When all requested clients are first online, the benchmark samples client process RSS. The final summary reports this sample in KiB and in bytes per connection (KiB × 1024 ÷ clients), plus peak RSS. Fixed costs such as packet pools contribute more bytes per connection at smaller client counts.

Connection latency starts on the event-loop iteration that initiates TCP connect and ends on the iteration that processes a successful MQTT CONNACK. This includes TCP setup, MQTT negotiation and local scheduling. Failed attempts contribute to the error count only.

The mean ping time is the sum of elapsed times divided by the number of PINGRESPs received. Each sample starts on the event-loop iteration that finishes copying PINGREQ into the client's TCP send buffer and ends on the iteration that parses the matching PINGRESP. It includes event-loop scheduling, transport and broker time. Publish latency starts when the client prepares a PUBLISH and ends at PUBACK for QoS 1 or PUBCOMP for QoS 2. P95 is the upper edge of a power-of-two histogram bucket.

## Verify

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --release --locked
sudo apt-get install mosquitto mosquitto-clients iproute2 ethtool
sudo env BENCH_BIN=target/release/mqtt_xdp_bench ./scripts/test-broker.sh
```

The integration script runs a private Mosquitto broker and a two-queue veth pair in isolated Linux namespaces. It checks all nine MQTT version/QoS combinations for both publishing and subscribing, messages larger than a TCP buffer, idle keep-alives, Ctrl-C, and a refused connection. Set `DENSITY_CLIENTS=10000` to increase the idle test to 10,000 clients.

## One million idle clients

To reproduce the density test, run the release binary in the same private fixture. The broker needs a file descriptor for each accepted TCP connection. The example raises its inherited file descriptor limit for this invocation. Allow memory for Mosquitto, the broker-side kernel TCP sockets and the load generator on the same host.

```sh
sudo prlimit --nofile=1000200:1000200 -- env BENCH_BIN=target/release/mqtt_xdp_bench \
  ./scripts/test-broker.sh --density --clients 1000000 --connect-rate 12000 \
  --keep-alive 60 --duration 10 --timeout 60
```

The release build with FlowSDK 0.8.6 used **1,905.4 bytes per idle connection** at one million simultaneous MQTT 5 connections to Mosquitto 2.0.22 on x86-64 Linux. Compared with the earlier 0.8.5 run at the same settings, the client saved 304.7 MiB (14.4%). Client RSS includes shared packet pools and excludes broker and kernel memory.

| Idle clients | 0.8.5 RSS/connection | 0.8.6 RSS/connection | 0.8.6 RSS at full count | 0.8.6 PINGREQ / PINGRESP |
| ---: | ---: | ---: | ---: | ---: |
| 100,000 | 2,349.7 B | 2,030.2 B | 198,260 KiB | 245,187 / 245,187 |
| 1,000,000 | 2,224.8 B | 1,905.4 B | 1,860,712 KiB | 531,122 / 531,122 |

Both versions used 16 source IPv4 addresses, generic AF_XDP copy mode on a two-queue veth pair, 128-byte TCP buffers in each direction and an 8-byte initial parser. Both 0.8.6 runs reached the requested count and finished with zero errors. The 10-second hold at one million clients covered only part of the 60-second keep-alive interval. To repeat the smaller run, use `--clients 100000 --connect-rate 8000 --keep-alive 5 --duration 7 --timeout 30`.

### Original client comparison

The original client at commit `928acc1` used the benchmark’s own MQTT state machine. These measurements used a ramp of 8,000 connections/s, a 60-second keep-alive and a 75-second hold with Mosquitto 2.0.22 on a four-core Intel Core i5-4590 with Linux 7.0.0-43-generic. A separate 130-client test exercised native XDP copy mode through an IPv4 router.

| Measurement | Original client (928acc1) |
| --- | ---: |
| Connections attempted / acknowledged / peak online | 1,000,000 / 1,000,000 / 1,000,000 |
| Client RSS at full count | 843,728 KiB (824 MiB) |
| Client RSS divided by online clients | 864 bytes/client |
| Client CPU during a 30-second sample at full count | 42.2% of one logical CPU |
| PINGREQ sent / PINGRESP received over the entire run | 1,914,420 / 1,914,420 |
| Mean ping round trip / p95 upper bound | 2.48 ms / 8.191 ms |
| Errors through graceful shutdown | 0 |
| Total time including ramp and shutdown | 213.4 s |

The RSS includes the client's packet pools and shared state. Broker memory and kernel allocations are additional. The latency summary includes ramp-up, hold and shutdown. This run used two virtual Ethernet queues. Physical NIC zero-copy performance and EC2 instance capacity require measurements on the target host.

### MQTTBenchServer comparison

The original client and the tuned FlowSDK client each connected one million MQTT 5 clients to the same broker revision on this host. Both runs used generic AF_XDP on the two-queue veth pair, an 8,000 connections/s ramp, a 60-second keep-alive and a 75-second hold. MQTTBenchServer confirmed one million simultaneous connections in each run. [MQTTBenchServer revision tested](https://github.com/qzhuyan/MQTTBenchServer/tree/c3d2cd76bda07645af83f51630e2f6c73f6f00bb)

| Measurement | Original client (928acc1) | Tuned FlowSDK 0.8.2 client |
| --- | ---: | ---: |
| Client process RSS at full count | 843,848 KiB (824.1 MiB) | 2,313,700 KiB (2.21 GiB) |
| Client RSS per connection | 864 B | 2,369 B |
| Client CPU over 60 seconds at full count | 32.0% of one core | 32.8% of one core |
| Mean ping round trip | 1.434 ms | 1.504 ms |
| p95 upper bound | 4.095 ms | 4.095 ms |
| PINGREQ sent / PINGRESP received | 1,880,708 / 1,880,708 | 1,886,758 / 1,886,758 |
| Client errors through shutdown | 0 | 0 |

The FlowSDK run used 1,505 additional bytes per connection at this density. For host sizing, allow additional memory for the OS and any colocated broker. The QoS publish check also sent 10,000 32-byte messages per QoS level. MQTTBenchServer counted all 30,000, and the client completed every QoS 1 and QoS 2 acknowledgement.
