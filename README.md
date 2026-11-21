# mqtt_xdp_bench

A Linux MQTT benchmark for mostly idle connections, small publishes, and subscribers. The client uses smoltcp for Ethernet, ARP, IPv4 and TCP. xsk-rs supplies the AF_XDP RX/TX queues. The default workload connects every client to a broker and maintains its MQTT session with keep-alives.

## Build

Install stable Rust with Cargo. On Ubuntu or Debian, build the release binary with the following commands.

```sh
sudo apt-get install build-essential clang llvm libclang-dev libelf-dev zlib1g-dev pkg-config m4
cargo build --release --locked
target/release/mqtt_xdp_bench --help
```

Use a Linux kernel with BPF and AF_XDP enabled. The build embeds the XDP program in the binary. Running it requires permission to load BPF, attach XDP, open AF_XDP sockets and lock UMEM. The examples use sudo.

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

Publish a 32-byte payload at QoS 1. Each publisher appends its zero-based client index to the topic, as in the reference benchmark.

```sh
sudo target/release/mqtt_xdp_bench --interface ens5 --ifaddr 10.10.0.10 \
  --host 10.10.0.100 --action pub --clients 100 --messages 10 \
  --topic bench/events --payload-size 32 --qos 1 --mqtt-version 5
```

Subscribe until interrupted. The filter is literal unless it contains `{client}`, which expands to the client's index. Use another publisher to supply the messages.

```sh
sudo target/release/mqtt_xdp_bench --interface ens5 --ifaddr 10.10.0.11 \
  --host 10.10.0.100 --action sub --clients 100 --messages 0 \
  --topic 'bench/events/{client}' --qos 1
```

All modes use clean sessions. MQTT protocol levels 3, 4 and 5 correspond to MQTT 3.1, 3.1.1 and 5. Publish and subscribe support QoS 0, 1 and 2. A publisher allows one unacknowledged QoS 1/2 message per connection. QoS 0 counts sends accepted by the TCP stack. `--interval` is in milliseconds. `--timeout` bounds connection setup, stalled writes, MQTT acknowledgement waits and TCP shutdown. A missing PINGRESP expires after the negotiated keep-alive interval.

## Transport and memory

One event-loop thread services every RX queue on the selected interface. The XDP filter matches the broker, client IPv4 addresses, and ARP targets. Other traffic passes to Linux. The filter operates on untagged Ethernet and unfragmented IPv4. MQTT traffic is plaintext TCP. A managed BPF attachment detaches when the process exits.

Each queue has 1,024 UMEM frames of 4 KiB shared across clients. By default the program attaches native XDP and lets the AF_XDP bind negotiate copy or zero-copy. The startup line reports how many queues negotiated zero-copy. Select `--xdp-mode zero-copy` to require it, `copy` to force copying with native XDP, or `generic` for generic XDP with copying. The link MTU exposed to smoltcp is 1500 bytes. On a veth test link, disable TX checksum offload on the peer so the wire checksums are present. [Linux AF_XDP documentation](https://docs.kernel.org/networking/af_xdp.html)

Clients use sets of 64 TCP sockets. The receive path maps destination IPv4 and port directly to the owning set. Only sets with incoming traffic, connection ramp-up or expired deadlines are serviced. TCP buffers come from one arena with 128 bytes per direction per connection by default. MQTT packets can span multiple TCP windows. Partial input and unsent output use temporary storage. The parser releases empty input buffers. `--max-packet` bounds an incoming MQTT body.

Live output shows online clients, CONNACKs, subscriptions, publishes, acknowledgements, deliveries, pings, errors and process RSS. The final summary includes RSS when all clients were first online and peak process RSS.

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
  ./scripts/test-broker.sh --density --clients 1000000 --connect-rate 8000 \
  --keep-alive 60 --duration 75 --timeout 60
```

The workload uses MQTT 5, 16 source IPv4 addresses, a 60-second keep-alive and a 75-second hold at full connection count. The fixture uses generic AF_XDP copy mode. A separate 130-client test exercised native XDP copy mode through an IPv4 router.

The load generator and Mosquitto 2.0.22 ran on a four-core Intel Core i5-4590 with Linux 7.0.0-43-generic.

| Measurement | Release run |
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

The MQTTBenchServer benchmark repeated this workload against a stateless acknowledgement endpoint and measured live ping latency and process memory from 10,000 to one million clients.
