use std::time::Duration;

pub struct Latency {
    count: u64,
    us: u128,
    max: u64,
    bins: [u64; 64],
}
impl Default for Latency {
    fn default() -> Self {
        Self {
            count: 0,
            us: 0,
            max: 0,
            bins: [0; 64],
        }
    }
}
impl Latency {
    pub fn add(&mut self, d: Duration) {
        let n = d.as_micros().min(u64::MAX as u128) as u64;
        self.count += 1;
        self.us += n as u128;
        self.max = self.max.max(n);
        self.bins[n.max(1).ilog2() as usize] += 1;
    }
    fn show(&self, label: &str) {
        if self.count == 0 {
            return;
        }
        let mut seen = 0;
        let mut upper = 0;
        for (i, b) in self.bins.iter().enumerate() {
            seen += b;
            if seen >= self.count - self.count / 20 {
                upper = u64::MAX.checked_shr(63 - i as u32).unwrap_or(u64::MAX);
                break;
            }
        }
        println!(
            "{label}: mean {:.1} us | p95 <= {upper} us | max {} us ({} samples)",
            self.us as f64 / self.count as f64,
            self.max,
            self.count
        );
    }
}
#[derive(Default)]
pub struct Stats {
    pub opened: usize,
    pub connected: usize,
    pub online: usize,
    pub peak: usize,
    pub subscribed: usize,
    pub sent: u64,
    pub acked: u64,
    pub no_match: u64,
    full_rss: Option<usize>,
    pub received: u64,
    pub pings: u64,
    pub pongs: u64,
    pub done: usize,
    pub errors: usize,
    pub connect_latency: Latency,
    pub ping_latency: Latency,
    pub publish_latency: Latency,
}
impl Stats {
    pub fn sample_full_rss(&mut self, total: usize) {
        if self.online == total && self.full_rss.is_none() {
            self.full_rss = Some(rss("VmRSS:"));
        }
    }
    pub fn live(&self, total: usize) {
        println!(
            "Online: {}/{} | CONNACK: {} | Subscribed: {}/{} | Sent: {} | Acked: {} | Received: {} | PINGRESP: {}/{} | Errors: {} | RSS: {} KiB",
            self.online,
            total,
            self.connected,
            self.subscribed,
            total,
            self.sent,
            self.acked,
            self.received,
            self.pongs,
            self.pings,
            self.errors,
            rss("VmRSS:")
        );
    }
    pub fn summary(&self, elapsed: Duration) {
        println!(
            "Duration: {:.3} s\nConnections attempted: {}\nTotal CONNACK: {}\nPeak online: {}\nTotal Sent: {}\nTotal Acked: {}\nTotal Received: {}\nPINGREQ: {}\nPINGRESP: {}\nErrors: {}\nPeak RSS: {} KiB",
            elapsed.as_secs_f64(),
            self.opened,
            self.connected,
            self.peak,
            self.sent,
            self.acked,
            self.received,
            self.pings,
            self.pongs,
            self.errors,
            rss("VmHWM:")
        );
        if let Some(kib) = self.full_rss {
            println!("RSS at full connection count: {kib} KiB");
            let bytes_per_connection = kib as f64 * 1024.0 / self.peak as f64;
            println!("RSS per connection at full count: {bytes_per_connection:.1} B");
        }
        println!("PubAckNoMatch: {}", self.no_match);
        println!(
            "Publish rate: {:.1} msg/s | Receive rate: {:.1} msg/s",
            self.sent as f64 / elapsed.as_secs_f64(),
            self.received as f64 / elapsed.as_secs_f64()
        );
        self.connect_latency.show("Connection start to CONNACK");
        self.ping_latency.show("PINGREQ to PINGRESP");
        self.publish_latency.show("PUBLISH to MQTT acknowledgement");
    }
}
fn rss(field: &str) -> usize {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with(field))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|n| n.parse().ok())
        })
        .unwrap_or(0)
}
