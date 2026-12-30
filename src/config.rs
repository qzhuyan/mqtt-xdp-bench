use anyhow::{Context, Result, bail, ensure};
use clap::{Parser, ValueEnum};
use flowsdk::mqtt_client::{MqttClientOptions, OperationTimeouts};
use std::{
    collections::HashMap,
    net::{Ipv4Addr, ToSocketAddrs},
    sync::Arc,
    time::Duration,
};

pub const FIRST_PORT: u16 = 1024;
pub const PORTS: usize = 62_500;
pub const SET_SIZE: usize = 64;

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum Action {
    Idle,
    Pub,
    Sub,
}
#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum Mode {
    Native,
    Copy,
    ZeroCopy,
    Generic,
}
#[derive(Parser, Debug)]
#[command(
    version,
    about = "MQTT connection density benchmark over smoltcp and AF_XDP (IPv4 Ethernet)"
)]
pub struct Args {
    /// Ethernet interface with a path to the broker. All its RX queues are serviced.
    #[arg(long)]
    pub interface: String,
    /// Reserved client IPv4 addresses, e.g. 10.0.1.10-25 or 10.0.1.10,10.0.1.11.
    #[arg(long)]
    pub ifaddr: String,
    #[arg(long, default_value_t=24, value_parser=clap::value_parser!(u8).range(0..=32))]
    pub prefix_len: u8,
    /// IPv4 next hop for a broker outside the client subnet.
    #[arg(long)]
    pub gateway: Option<Ipv4Addr>,
    #[arg(long)]
    pub host: String,
    #[arg(long, default_value_t=1883, value_parser=clap::value_parser!(u16).range(1..))]
    pub port: u16,
    #[arg(long, value_enum, default_value = "native")]
    pub xdp_mode: Mode,
    /// Print Linux AF_XDP socket counters per hardware queue at shutdown.
    #[arg(long)]
    pub xdp_stats: bool,
    #[arg(long, value_enum, default_value = "idle")]
    pub action: Action,
    #[arg(long, default_value_t = 1000)]
    pub clients: usize,
    #[arg(long, default_value_t = 1000)]
    pub connect_rate: usize,
    /// Pace idle shutdown in groups of 64, in clients/s for this process.
    #[arg(long)]
    pub close_rate: Option<std::num::NonZeroU32>,
    #[arg(long, default_value = "mqtt_xdp_")]
    pub client_prefix: String,
    #[arg(long, default_value_t=5, value_parser=clap::value_parser!(u8).range(3..=5))]
    pub mqtt_version: u8,
    #[arg(long, default_value_t = 60)]
    pub keep_alive: u16,
    /// Seconds to hold after ramp-up. Zero runs until completion or Ctrl-C.
    #[arg(long, default_value_t = 0)]
    pub duration: u32,
    /// Share of idle-mode clients that publish during the hold (0..1 or 0%..100%).
    #[arg(long, value_name = "RATIO", conflicts_with = "messages")]
    pub publisher_ratio: Option<String>,
    #[arg(long, default_value_t = 1000)]
    pub messages: u64,
    #[arg(long, default_value_t=0, value_parser=clap::value_parser!(u8).range(0..=2))]
    pub qos: u8,
    #[arg(long, default_value = "bench/test")]
    pub topic: String,
    #[arg(long, default_value_t = 32)]
    pub payload_size: usize,
    /// Milliseconds between publishes per client. Defaults to 1000 with --publisher-ratio, otherwise 0.
    #[arg(
        long,
        default_value_t = 0,
        hide_default_value = true,
        default_value_if("publisher_ratio", clap::builder::ArgPredicate::IsPresent, "1000")
    )]
    pub interval: u32,
    /// AF_XDP receive frames per queue (power of two). TX keeps 512 frames.
    #[arg(long, default_value_t = 512)]
    pub rx_frames: u32,
    /// Bytes reserved per direction per smoltcp socket.
    #[arg(long, default_value_t = 128)]
    pub tcp_buffer: usize,
    /// Initial FlowSDK receive buffer per client. It grows for larger packets.
    #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u32).range(1..=268435460))]
    pub parser_buffer: u32,
    /// Maximum incoming MQTT packet body size in bytes.
    #[arg(long, default_value_t = 65536)]
    pub max_packet: usize,
    /// Deadline in seconds for connection setup and protocol acknowledgements.
    #[arg(long, default_value_t=15, value_parser=clap::value_parser!(u32).range(1..))]
    pub timeout: u32,
}

fn publisher_count(input: &str, clients: usize) -> Result<usize> {
    // Decimal arithmetic keeps exact boundaries such as 0.29 * 100 at 29.
    let (value, scale) = match input.strip_suffix('%') {
        Some(percent) => (percent, 100_u128),
        None => (input, 1_u128),
    };
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    let digits = format!("{whole}{fraction}");
    ensure!(
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()),
        "expected --publisher-ratio as a decimal or percentage, e.g. 0.01 or 1%"
    );
    let numerator: u64 = digits.parse().context("invalid --publisher-ratio")?;
    let denominator = 10_u128
        .checked_pow(fraction.len() as u32)
        .and_then(|v| v.checked_mul(scale))
        .context("too many decimal places in --publisher-ratio")?;
    ensure!(
        u128::from(numerator) <= denominator,
        "--publisher-ratio must be between 0 and 1 or 0% and 100%"
    );
    let count = (u128::from(numerator) * clients as u128 / denominator) as usize;
    ensure!(
        count > 0 || numerator == 0,
        "--publisher-ratio selects fewer than one publisher for {clients} clients"
    );
    Ok(count)
}

impl Args {
    fn mqtt_options(&self) -> MqttClientOptions {
        let timeout = Some(Duration::from_secs(self.timeout.into()));
        let mut options = MqttClientOptions::builder()
            .peer("") // smoltcp owns the peer address, and reconnect is disabled.
            .mqtt_version(self.mqtt_version)
            .keep_alive(self.keep_alive)
            .ping_timeout_multiplier(1)
            .clean_start(true)
            .sessionless(true)
            .reconnect(false)
            .auto_ack(true)
            .parser_buffer_size(self.parser_buffer as usize)
            .receive_maximum(1)
            .max_event_count(8)
            .max_outgoing_packet_count(8)
            .max_incoming_buffer_bytes(self.max_packet + 5)
            .operation_timeouts(OperationTimeouts {
                // The benchmark grants a fresh timeout for each QoS 2 acknowledgement.
                publish: timeout.filter(|_| self.qos != 2),
                subscribe: timeout,
                ..OperationTimeouts::default()
            })
            .build();
        options.retransmit_on_timer = false; // TCP supplies ordered, reliable delivery.
        options
    }
}

pub struct Config {
    pub args: Args,
    pub mixed_publishers: usize,
    pub mqtt_options: Arc<MqttClientOptions>,
    pub broker: Ipv4Addr,
    pub ips: Vec<Ipv4Addr>,
    by_ip: HashMap<Ipv4Addr, usize>,
}
impl Config {
    pub fn new(args: Args) -> Result<Self> {
        ensure!(
            args.rx_frames.is_power_of_two(),
            "--rx-frames must be a positive power of two"
        );
        let mut ips = Vec::new();
        for item in args.ifaddr.split(',') {
            let (first, last) = item
                .trim()
                .split_once('-')
                .map_or((item.trim(), None), |(a, b)| (a, Some(b)));
            let ip: Ipv4Addr = first.parse().context("invalid --ifaddr")?;
            let [a, b, c, start] = ip.octets();
            let end = last.map(str::parse::<u8>).transpose()?.unwrap_or(start);
            ensure!(end >= start, "reversed source IP range");
            for d in start..=end {
                let ip = Ipv4Addr::new(a, b, c, d);
                ensure!(
                    !ip.is_unspecified()
                        && !ip.is_broadcast()
                        && !ip.is_multicast()
                        && !ips.contains(&ip),
                    "invalid or duplicate source IP {ip}"
                );
                ips.push(ip);
            }
        }
        ensure!(
            !ips.is_empty() && ips.len() <= 1024,
            "specify 1 to 1024 source IPv4 addresses"
        );
        ensure!(
            args.clients > 0 && args.clients <= ips.len() * PORTS,
            "requested {} clients exceed the valid range 1..={} for these source IPs",
            args.clients,
            ips.len() * PORTS
        );
        ensure!(
            args.connect_rate > 0 && args.tcp_buffer > 0 && args.tcp_buffer <= 1 << 24,
            "connect-rate and TCP buffer must be positive; maximum TCP buffer is 16 MiB"
        );
        ensure!(
            (1..=268435455).contains(&args.max_packet) && args.payload_size <= 268435455 - 65544,
            "invalid MQTT packet or payload size"
        );
        ensure!(
            args.tcp_buffer
                .checked_mul(2)
                .and_then(|v| v.checked_mul(args.clients))
                .is_some(),
            "TCP arena size overflow"
        );
        ensure!(
            !args.interface.contains('/') && !args.interface.is_empty(),
            "invalid network interface"
        );
        let broker = (args.host.as_str(), args.port)
            .to_socket_addrs()?
            .find_map(|s| match s.ip() {
                std::net::IpAddr::V4(ip) => Some(ip),
                _ => None,
            })
            .context("broker has no IPv4 address")?;
        ensure!(
            !broker.is_unspecified()
                && !broker.is_multicast()
                && !broker.is_broadcast()
                && !ips.contains(&broker),
            "invalid or overlapping broker address"
        );
        let mask = u32::MAX
            .checked_shl(32 - args.prefix_len as u32)
            .unwrap_or(0);
        let subnet = u32::from(ips[0]) & mask;
        ensure!(
            ips.iter().all(|ip| u32::from(*ip) & mask == subnet),
            "source IPs must share the configured subnet"
        );
        if let Some(gw) = args.gateway {
            ensure!(
                (u32::from(gw) & mask) == subnet && !ips.contains(&gw),
                "gateway must be reachable on the client subnet"
            );
        }
        if u32::from(broker) & mask != subnet && args.gateway.is_none() {
            bail!("off-subnet broker requires --gateway");
        }
        ensure!(
            args.close_rate.is_none() || args.action == Action::Idle,
            "--close-rate requires --action idle"
        );
        let suffix = (args.clients - 1).to_string().len();
        ensure!(
            !args.client_prefix.contains('\0')
                && args.client_prefix.len() + suffix
                    <= if args.mqtt_version == 3 { 23 } else { 65535 },
            "invalid client ID length or content"
        );
        ensure!(
            !args.topic.is_empty() && !args.topic.contains('\0'),
            "invalid topic"
        );
        let mixed_publishers = if let Some(ratio) = &args.publisher_ratio {
            ensure!(
                args.action == Action::Idle,
                "--publisher-ratio requires --action idle"
            );
            let count = publisher_count(ratio, args.clients)?;
            ensure!(
                count == 0 || args.interval > 0,
                "--publisher-ratio requires a positive --interval"
            );
            count
        } else {
            0
        };
        if args.action == Action::Pub || mixed_publishers > 0 {
            ensure!(
                !args.topic.contains(['+', '#']) && args.topic.len() + 1 + suffix <= 65535,
                "invalid publish topic"
            );
        }
        if args.action == Action::Sub {
            let filter = args
                .topic
                .replace("{client}", &(args.clients - 1).to_string());
            ensure!(
                flowsdk::mqtt_serde::validate_topic_filter(&filter).is_ok(),
                "invalid subscription filter"
            );
        }
        let by_ip = ips
            .iter()
            .copied()
            .enumerate()
            .map(|(i, ip)| (ip, i))
            .collect();
        Ok(Self {
            mixed_publishers,
            mqtt_options: Arc::new(args.mqtt_options()),
            args,
            broker,
            ips,
            by_ip,
        })
    }
    pub fn endpoint(&self, id: usize) -> (Ipv4Addr, u16) {
        (
            self.ips[id % self.ips.len()],
            FIRST_PORT + (id / self.ips.len()) as u16,
        )
    }
    pub fn client_id(&self, ip: Ipv4Addr, port: u16) -> Option<usize> {
        let ordinal = usize::from(port.checked_sub(FIRST_PORT)?);
        let id = ordinal * self.ips.len() + self.by_ip.get(&ip)?;
        (ordinal < PORTS && id < self.args.clients).then_some(id)
    }
    pub fn topic(&self, id: usize) -> String {
        if self.args.action == Action::Sub {
            self.args.topic.replace("{client}", &id.to_string())
        } else {
            format!("{}/{id}", self.args.topic)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn config(ips: &str, count: &str) -> Result<Config> {
        Config::new(Args::parse_from([
            "test",
            "--interface",
            "bench0",
            "--host",
            "10.0.0.1",
            "--ifaddr",
            ips,
            "--clients",
            count,
        ]))
    }
    #[test]
    fn routes_one_million_unique_endpoints_back_to_their_clients() {
        let cfg = config("10.0.0.10-25", "1000000").unwrap();
        for id in 0..cfg.args.clients {
            let (ip, port) = cfg.endpoint(id);
            assert_eq!(cfg.client_id(ip, port), Some(id));
        }
        assert_eq!(cfg.client_id(cfg.ips[0], 65535), None);
        assert_eq!(cfg.client_id(cfg.ips[0], 1023), None);
        assert_eq!(cfg.client_id(cfg.broker, FIRST_PORT), None);
    }
    #[test]
    fn rejects_invalid_rx_frame_counts_before_opening_xdp() {
        for frames in [0, 511, 513] {
            let mut args = config("10.0.0.2", "1").unwrap().args;
            args.rx_frames = frames;
            assert!(Config::new(args).is_err());
        }
    }

    #[test]
    fn rejects_insufficient_or_duplicate_ips() {
        assert!(config("10.0.0.10-24", "1000000").is_err());
        assert!(config("10.0.0.2,10.0.0.2", "1").is_err());
    }

    #[test]
    fn validates_the_subscription_filter_after_client_expansion() {
        let mut args = config("10.0.0.2", "1").unwrap().args;
        args.action = Action::Sub;
        args.topic = format!("{}{{client}}", "a".repeat(65534));
        assert_eq!(Config::new(args).unwrap().topic(0).len(), 65535);
    }

    #[test]
    fn publisher_ratio_counts_fixed_clients_exactly() {
        for (ratio, clients, expected) in [
            ("0", 10, 0),
            ("0%", 10, 0),
            ("1", 10, 10),
            ("100%", 10, 10),
            ("1%", 1_000_000, 10_000),
            ("0.01", 1_000_000, 10_000),
            ("0.125%", 1_000_000, 1_250),
            ("0.29", 100, 29),
            ("25%", 10, 2),
        ] {
            assert_eq!(
                publisher_count(ratio, clients).unwrap(),
                expected,
                "{ratio}"
            );
        }
        for invalid in [
            "", "%", ".", "1.1", "101%", "-1%", "1%%", "1.2.3", "NaN", "inf", "0.1%",
        ] {
            assert!(publisher_count(invalid, 100).is_err(), "{invalid}");
        }
    }

    #[test]
    fn validates_the_mixed_workload_before_opening_xdp() {
        let parse = |extra: &[&str]| {
            let args = Args::try_parse_from(
                [
                    "test",
                    "--interface",
                    "bench0",
                    "--host",
                    "10.0.0.1",
                    "--ifaddr",
                    "10.0.0.2",
                    "--publisher-ratio",
                    "1%",
                ]
                .into_iter()
                .chain(extra.iter().copied()),
            )?;
            Config::new(args)
        };
        let cfg = parse(&[]).unwrap();
        assert_eq!((cfg.mixed_publishers, cfg.args.interval), (10, 1000));
        assert_eq!(parse(&["--interval", "250"]).unwrap().args.interval, 250);
        assert_eq!(config("10.0.0.2", "10").unwrap().args.interval, 0);
        assert!(parse(&["--interval", "0"]).is_err());
        assert!(parse(&["--topic", "test/#"]).is_err());
        assert!(parse(&["--messages", "5"]).is_err());
        for action in ["pub", "sub"] {
            assert!(parse(&["--action", action]).is_err());
        }
    }
}
