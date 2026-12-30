use crate::{
    config::{Config, SET_SIZE},
    scheduler::{ConnectPacer, Scheduler},
    session::{NEVER, Session},
    stats::Stats,
    xdp::Network,
};
use anyhow::{Context, Result};
use smoltcp::{
    iface::{Config as IfConfig, Interface, SocketSet},
    socket::tcp::{Socket, SocketBuffer},
    time::Instant as TcpTime,
    wire::{HardwareAddress, IpCidr},
};
use std::{
    net::Ipv4Addr,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

const DRAIN_GROUPS: usize = 8;

struct Group<'a> {
    sockets: SocketSet<'a>,
    sessions: Vec<Session>,
    closing: bool,
}
impl Group<'_> {
    fn new() -> Self {
        Self {
            sockets: SocketSet::new(Vec::new()),
            sessions: Vec::new(),
            closing: false,
        }
    }
}
fn group_for(cfg: &Config, frame: &[u8], opened: usize) -> Option<usize> {
    match frame.get(12..14)? {
        [8, 6] => Some(0), // XDP already matched the ARP target to an owned address.
        [8, 0] => {
            let dst = frame.get(30..34)?;
            let ihl = usize::from(*frame.get(14)? & 15) * 4;
            let p = frame.get(14 + ihl + 2..14 + ihl + 4)?;
            let id = cfg.client_id(
                Ipv4Addr::new(dst[0], dst[1], dst[2], dst[3]),
                u16::from_be_bytes([p[0], p[1]]),
            )?;
            (id < opened).then_some(id / SET_SIZE)
        }
        _ => None,
    }
}
fn tick(start: Instant, now: Instant) -> u64 {
    now.duration_since(start).as_micros() as u64
}

fn publisher_offset(id: usize, publishers: usize, interval_ms: u32) -> u64 {
    let period = u128::from(interval_ms) * 1000;
    // Leave time for the event loop to wake up before the hold ends. At high
    // density the last slot would otherwise be less than one poll away.
    let margin = (period / 50).min(20_000);
    (margin + (period - 2 * margin) * id as u128 / publishers as u128) as u64
}

fn start_publishers(cfg: &Config, groups: &mut [Group<'_>], schedule: &mut Scheduler, now: u64) {
    for id in 0..cfg.mixed_publishers {
        let offset = publisher_offset(id, cfg.mixed_publishers, cfg.args.interval);
        groups[id / SET_SIZE].sessions[id % SET_SIZE].schedule_publish(now + offset);
    }
    for group in 0..cfg.mixed_publishers.div_ceil(SET_SIZE) {
        schedule.mark_ready(group);
    }
}

pub fn run(cfg: &Config, signals: &AtomicUsize) -> Result<(Stats, bool)> {
    let mut net = Network::open(cfg)?;
    let mut if_cfg = IfConfig::new(HardwareAddress::Ethernet(net.mac));
    let mut seed = [0u8; 8];
    std::io::Read::read_exact(&mut std::fs::File::open("/dev/urandom")?, &mut seed)?;
    if_cfg.random_seed = u64::from_ne_bytes(seed);
    let mut iface = Interface::new(if_cfg, &mut net.queues[0], TcpTime::ZERO);
    iface.update_ip_addrs(|ips| {
        ips.push(IpCidr::new(cfg.ips[0].into(), cfg.args.prefix_len))
            .unwrap()
    });
    // XDP checks every ingress destination against CLIENT_IPS. Explicit source
    // endpoints allow smoltcp to use every alias without a fixed-size IP list.
    iface.set_any_ip(true);
    if let Some(gw) = cfg.args.gateway {
        iface.routes_mut().add_default_ipv4_route(gw)?;
    }
    let size = 2 * cfg.args.tcp_buffer;
    let mut arena = Vec::<u8>::new();
    arena
        .try_reserve_exact(cfg.args.clients * size)
        .context("reserve TCP buffer arena")?;
    arena.resize(cfg.args.clients * size, 0);
    let mut buffers = arena.chunks_exact_mut(size);
    let group_count = cfg.args.clients.div_ceil(SET_SIZE);
    let mut groups: Vec<_> = (0..group_count).map(|_| Group::new()).collect();
    let mut schedule = Scheduler::new(group_count);
    let mut stats = Stats::default();
    let mut failed_connects = 0;
    let start = Instant::now();
    let mut pacer = ConnectPacer::new(cfg.args.connect_rate, 1, start);
    let mut next_report = start + Duration::from_secs(1);
    let mut end_at = None;
    let mut stopping = false;
    let mut next_to_close = 0;
    let mut next_close_at = start;
    let close_interval = cfg.args.close_rate.map(|rate| {
        let group_us = SET_SIZE as u64 * 1_000_000;
        Duration::from_micros(group_us.div_ceil(u64::from(rate.get())))
    });
    let mut closing_groups = 0;
    println!(
        "Broker: {}:{} | Action: {:?} | Clients: {} | Socket set: {SET_SIZE} | RX queues: {} ({} zero-copy) | UMEM: {} MiB | TCP RX/TX: {}/{} B | FlowSDK parser: {} B",
        cfg.broker,
        cfg.args.port,
        cfg.args.action,
        cfg.args.clients,
        net.queues.len(),
        net.zero_copy_queues,
        net.umem_bytes as f64 / (1024.0 * 1024.0),
        cfg.args.tcp_buffer,
        cfg.args.tcp_buffer,
        cfg.args.parser_buffer
    );

    let mut ramping = true;
    if cfg.args.publisher_ratio.is_some() {
        println!(
            "Fixed publishers: {}\nIdle clients: {}\nPublisher interval: {} ms",
            cfg.mixed_publishers,
            cfg.args.clients - cfg.mixed_publishers,
            cfg.args.interval
        );
    }

    loop {
        let now = Instant::now();
        let us = tick(start, now);
        let stamp = TcpTime::from_micros(us as i64);
        let interrupts = signals.load(Ordering::Relaxed);
        if interrupts > 1 {
            break;
        }
        stopping |= interrupts > 0 || end_at.is_some_and(|at| now >= at);
        // Limit outstanding disconnects so the steady-state RX/TX frame pools
        // can also carry the FIN/ACK exchange during a large shutdown.
        if stopping && now >= next_close_at {
            while closing_groups < DRAIN_GROUPS && next_to_close < stats.opened.div_ceil(SET_SIZE) {
                let group = &mut groups[next_to_close];
                if group.sessions.iter().any(|s| !s.finished()) {
                    group.closing = true;
                    closing_groups += 1;
                    schedule.mark_ready(next_to_close);
                }
                next_to_close += 1;
                if group.closing
                    && let Some(interval) = close_interval
                {
                    // Start each interval at release so a delayed poll cannot
                    // release several groups to catch up.
                    next_close_at = now + interval;
                    break;
                }
            }
        }
        if !stopping {
            let count = pacer.take(now, cfg.args.clients - stats.opened);
            for _ in 0..count {
                let id = stats.opened;
                let (rx, tx) = buffers.next().unwrap().split_at_mut(cfg.args.tcp_buffer);
                let mut tcp = Socket::new(SocketBuffer::new(rx), SocketBuffer::new(tx));
                tcp.set_nagle_enabled(false);
                // An unresponsive peer must not leave a session indefinitely in SYN-SENT.
                tcp.set_timeout(Some(smoltcp::time::Duration::from_secs(
                    cfg.args.timeout as u64,
                )));
                tcp.connect(
                    iface.context(),
                    (cfg.broker, cfg.args.port),
                    cfg.endpoint(id),
                )?;
                let group = &mut groups[id / SET_SIZE];
                group.sockets.add(tcp);
                group.sessions.push(Session::new(cfg, id, us)?);
                schedule.mark_ready(id / SET_SIZE);
                stats.opened += 1;
            }
        }
        iface.poll_maintenance(stamp);
        for queue in &mut net.queues {
            queue.service()?;
            for _ in 0..64 {
                if queue.stalled() {
                    break;
                }
                let Some(frame) = queue.front() else {
                    break;
                };
                let Some(g) = group_for(cfg, frame, stats.opened) else {
                    queue.discard();
                    continue;
                };
                iface.poll_ingress_single(stamp, queue, &mut groups[g].sockets);
                schedule.mark_ready(g);
            }
        }
        schedule.wake_due(now);
        for _ in 0..schedule.ready_len().min(256) {
            let g = schedule.pop_ready().unwrap();
            let group = &mut groups[g];
            let mut next = NEVER;
            for (i, ((_, socket), session)) in group
                .sockets
                .iter_mut()
                .zip(&mut group.sessions)
                .enumerate()
            {
                let smoltcp::socket::Socket::Tcp(tcp) = socket;
                let id = g * SET_SIZE + i;
                // Other groups can still be waiting for their turn to disconnect.
                if stopping && id < cfg.mixed_publishers {
                    session.schedule_publish(NEVER);
                }
                match session.drive(tcp, cfg, id, us, group.closing, &mut stats) {
                    Ok(deadline) => next = next.min(deadline),
                    Err(e) => {
                        if stats.errors < 5 {
                            eprintln!("Client {id}: {e}");
                        }
                        stats.errors += 1;
                        if !session.online {
                            failed_connects += 1;
                        }
                        tcp.abort();
                        session.finish(&mut stats);
                    }
                }
            }
            if group.closing && group.sessions.iter().all(Session::finished) {
                group.closing = false;
                closing_groups -= 1;
            }
            let q = g % net.queues.len();
            iface.poll_egress(stamp, &mut net.queues[q], &mut group.sockets);
            if let Some(at) = iface.poll_at(stamp, &group.sockets) {
                next = next.min(at.total_micros().max(0) as u64);
            }
            schedule.schedule(
                g,
                (next != NEVER).then(|| start + Duration::from_micros(next)),
            );
        }
        for q in &mut net.queues {
            q.service()?;
        }
        stats.sample_full_rss(cfg.args.clients);
        if now >= next_report {
            stats.live(cfg.args.clients);
            next_report = now + Duration::from_secs(1);
        }
        if cfg.mixed_publishers > 0 && stats.errors != 0 {
            // A partial population cannot provide the requested mix.
            stopping = true;
        }
        if ramping && !stopping && stats.connected + failed_connects == cfg.args.clients {
            ramping = false;
            if cfg.mixed_publishers > 0 {
                start_publishers(cfg, &mut groups, &mut schedule, us);
            }
            if cfg.args.duration > 0 {
                end_at = Some(now + Duration::from_secs(cfg.args.duration.into()));
            }
        }
        if (stopping || stats.opened == cfg.args.clients) && stats.done == stats.opened {
            break;
        }
        let close_deadline = (stopping
            && closing_groups < DRAIN_GROUPS
            && next_to_close < stats.opened.div_ceil(SET_SIZE))
        .then_some(next_close_at);
        let ramp = (!stopping && stats.opened < cfg.args.clients).then(|| pacer.next_at());
        let deadline = ramp
            .into_iter()
            .chain(end_at.filter(|_| !stopping))
            .chain(close_deadline)
            .fold(next_report, Instant::min);
        let wait = schedule
            .wait_duration(Instant::now(), Some(deadline))
            .min(Duration::from_millis(200));
        if !wait.is_zero() {
            net.wait(wait)?;
        }
    }
    stats.summary(start.elapsed());
    if cfg.args.xdp_stats {
        net.report_stats();
    }
    Ok((stats, signals.load(Ordering::Relaxed) > 0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staggers_publishers_within_the_hold_boundaries() {
        assert_eq!(publisher_offset(0, 10_000, 1000), 20_000);
        assert_eq!(publisher_offset(5_000, 10_000, 1000), 500_000);
        assert!(publisher_offset(9_999, 10_000, 1000) < 980_000);
        assert_eq!(publisher_offset(0, 1, 1), 20);
        assert_eq!(publisher_offset(1, 2, 1), 500);
        assert!(publisher_offset(999_999, 1_000_000, u32::MAX) < u64::from(u32::MAX) * 1000);
    }
}
