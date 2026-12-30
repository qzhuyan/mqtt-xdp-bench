use crate::config::{Config, Mode};
use anyhow::{Context, Result, ensure};
use aya::{
    Ebpf, EbpfLoader,
    maps::{HashMap, XskMap},
    programs::{Xdp, XdpFlags},
};
use smoltcp::{
    phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken},
    time::Instant,
    wire::EthernetAddress,
};
use std::{fs, io, os::fd::AsRawFd, time::Duration};
use xsk_rs::{
    CompQueue, FillQueue, FrameDesc, RxQueue, Socket, TxQueue, Umem,
    config::{BindFlags, LibxdpFlags, SocketConfig, UmemConfig},
};

const TX_FRAMES: u32 = 512;

fn queue_configs(mode: Mode, rx_frames: u32) -> Result<(UmemConfig, SocketConfig)> {
    // Preserve xsk-rs's default ring sizes unless the larger pool needs more slots.
    let mut umem = UmemConfig::builder();
    let mut socket = SocketConfig::builder();
    if rx_frames > UmemConfig::default().fill_queue_size().get() {
        umem.fill_queue_size(rx_frames.try_into()?);
    }
    if rx_frames > SocketConfig::default().rx_queue_size().get() {
        socket.rx_queue_size(rx_frames.try_into()?);
    }
    let flags = match mode {
        Mode::Native => BindFlags::empty(),
        Mode::Copy | Mode::Generic => BindFlags::XDP_COPY,
        Mode::ZeroCopy => BindFlags::XDP_ZEROCOPY,
    };
    socket
        .libxdp_flags(LibxdpFlags::XSK_LIBXDP_FLAGS_INHIBIT_PROG_LOAD)
        .bind_flags(flags | BindFlags::XDP_USE_NEED_WAKEUP);
    Ok((umem.build()?, socket.build()))
}

// Retaining the Ebpf owns the attachment and maps for the lifetime of the sockets.
pub struct Network {
    pub queues: Vec<Queue>,
    pub mac: EthernetAddress,
    pub zero_copy_queues: usize,
    pub umem_bytes: u64,
    _program: Ebpf,
    polls: Vec<libc::pollfd>,
}
impl Network {
    pub fn open(cfg: &Config) -> Result<Self> {
        let name = &cfg.args.interface;
        let path = std::path::Path::new("/sys/class/net").join(name);
        let mac_bytes = fs::read_to_string(path.join("address"))?
            .trim()
            .split(':')
            .map(|b| u8::from_str_radix(b, 16))
            .collect::<Result<Vec<_>, _>>()?;
        let mac = EthernetAddress(
            mac_bytes
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid MAC"))?,
        );
        ensure!(
            mac.is_unicast() && mac.0 != [0; 6],
            "interface needs an Ethernet MAC"
        );
        let mut indices = Vec::new();
        for entry in fs::read_dir(path.join("queues"))? {
            let name = entry?.file_name();
            if let Some(q) = name.to_str().and_then(|v| v.strip_prefix("rx-")) {
                indices.push(q.parse::<u32>()?);
            }
        }
        indices.sort_unstable();
        ensure!(
            !indices.is_empty() && indices.last() < Some(&256),
            "unsupported NIC queue count"
        );
        let mut bpf = EbpfLoader::new()
            .btf(None)
            .load(aya::include_bytes_aligned!(concat!(
                env!("OUT_DIR"),
                "/ingress.o"
            )))
            .context("load XDP maps (requires BPF privileges and locked memory)")?;
        {
            let mut ips = HashMap::<_, [u8; 4], u8>::try_from(bpf.map_mut("CLIENT_IPS").unwrap())?;
            for ip in &cfg.ips {
                ips.insert(ip.octets(), 1, 0)?;
            }
            let mut peer = [0_u8; 8];
            peer[..4].copy_from_slice(&cfg.broker.octets());
            peer[4..6].copy_from_slice(&cfg.args.port.to_be_bytes());
            HashMap::<_, [u8; 8], u8>::try_from(bpf.map_mut("BROKER").unwrap())?
                .insert(peer, 1, 0)?;
        }
        let prog: &mut Xdp = bpf.program_mut("mqtt_ingress").unwrap().try_into()?;
        prog.load()?;
        let flags = if cfg.args.xdp_mode == Mode::Generic {
            XdpFlags::SKB_MODE
        } else {
            XdpFlags::DRV_MODE
        };
        // Modern kernels use an exclusive BPF link. The legacy netlink attach
        // needs an explicit no-replace flag to leave an existing program intact.
        let version = aya::util::KernelVersion::current().map_err(|e| anyhow::anyhow!("{e}"))?;
        let flags = if version < aya::util::KernelVersion::new(5, 9, 0) {
            flags | XdpFlags::UPDATE_IF_NOEXIST
        } else {
            flags
        };
        prog.attach(name, flags)
            .context("attach XDP filter; use --xdp-mode generic for generic XDP")?;
        let mut map = XskMap::try_from(bpf.map_mut("SOCKETS").unwrap())?;
        let mut queues = Vec::new();
        let mut polls = Vec::new();
        let mut zero_copy_queues = 0;
        let (umem, socket) = queue_configs(cfg.args.xdp_mode, cfg.args.rx_frames)?;
        let frames = TX_FRAMES + cfg.args.rx_frames;
        let umem_bytes =
            u64::from(frames) * u64::from(umem.frame_size().get()) * indices.len() as u64;
        for id in indices {
            let q = Queue::open(name, id, umem, socket, frames)
                .with_context(|| format!("open AF_XDP on {name} queue {id}"))?;
            let fd = q.rx.fd().as_raw_fd();
            let mut opts = libc::xdp_options { flags: 0 };
            let mut len = std::mem::size_of_val(&opts) as libc::socklen_t;
            // The XSK owns fd and the output buffer matches the Linux UAPI.
            if unsafe {
                libc::getsockopt(
                    fd,
                    libc::SOL_XDP,
                    libc::XDP_OPTIONS,
                    (&raw mut opts).cast(),
                    &mut len,
                )
            } < 0
            {
                return Err(io::Error::last_os_error().into());
            }
            zero_copy_queues += usize::from(opts.flags & libc::XDP_OPTIONS_ZEROCOPY != 0);
            map.set(id, fd, 0)?;
            polls.push(libc::pollfd {
                fd,
                events: libc::POLLIN,
                revents: 0,
            });
            queues.push(q);
        }
        Ok(Self {
            queues,
            mac,
            _program: bpf,
            zero_copy_queues,
            umem_bytes,
            polls,
        })
    }
    pub fn report_stats(&self) {
        for q in &self.queues {
            // Fill-ring starvation and descriptor errors are distinct diagnostics.
            // Adding the counters would not give a count of lost packets.
            match q.rx.fd().xdp_statistics() {
                Ok(s) => println!(
                    "AF_XDP queue {}: rx_dropped={} rx_ring_full={} rx_fill_ring_empty_descs={} rx_invalid_descs={} tx_invalid_descs={} tx_ring_empty_descs={}",
                    q.id,
                    s.rx_dropped(),
                    s.rx_ring_full(),
                    s.rx_fill_ring_empty_descs(),
                    s.rx_invalid_descs(),
                    s.tx_invalid_descs(),
                    s.tx_ring_empty_descs()
                ),
                Err(e) => eprintln!("AF_XDP queue {}: statistics unavailable: {e}", q.id),
            }
        }
    }

    pub fn wait(&mut self, timeout: Duration) -> io::Result<()> {
        let ms = timeout.as_micros().div_ceil(1000).min(1000) as i32;
        // FDs belong to the live queues and the slice has one entry per queue.
        let result = unsafe { libc::poll(self.polls.as_mut_ptr(), self.polls.len() as _, ms) };
        if result < 0 {
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
        if self
            .polls
            .iter()
            .any(|p| p.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL) != 0)
        {
            return Err(io::Error::other("AF_XDP queue poll error"));
        }
        Ok(())
    }
}

pub struct Queue {
    tx: TxQueue,
    rx: RxQueue,
    fill: FillQueue,
    completion: CompQueue,
    pool: Umem,
    tx_free: Vec<FrameDesc>,
    refill: Vec<FrameDesc>,
    pending: Option<FrameDesc>,
    id: u32,
}
impl Queue {
    fn open(
        name: &str,
        id: u32,
        umem: UmemConfig,
        config: SocketConfig,
        count: u32,
    ) -> Result<Self> {
        let (pool, mut frames) = Umem::new(umem, count.try_into()?, false)?;
        // One freshly allocated UMEM and one XSK per unique (interface, queue).
        let (tx, rx, rings) = unsafe { Socket::new(config, &pool, &name.parse()?, id) }?;
        let (fill, completion) = rings.context("missing UMEM rings")?;
        let refill = frames.split_off(TX_FRAMES as usize);
        let mut q = Self {
            tx,
            rx,
            fill,
            completion,
            pool,
            tx_free: frames,
            refill,
            pending: None,
            id,
        };
        q.service()?;
        Ok(q)
    }
    pub fn service(&mut self) -> io::Result<()> {
        let mut done = [FrameDesc::default(); 64];
        // Only completed TX frames return to the free list.
        loop {
            let count = unsafe { self.completion.consume(&mut done) };
            self.tx_free.extend_from_slice(&done[..count]);
            if count < done.len() {
                break;
            }
        }
        if !self.refill.is_empty() {
            let count = unsafe { self.fill.produce(&self.refill) };
            self.refill.drain(..count);
        }
        if self.fill.needs_wakeup() {
            self.fill.wakeup(self.rx.fd_mut(), 0)?;
        }
        if self.tx.needs_wakeup() {
            self.tx.wakeup()?;
        }
        Ok(())
    }
    pub fn front(&mut self) -> Option<&[u8]> {
        if self.pending.is_none() {
            let mut desc = FrameDesc::default();
            if unsafe { self.rx.consume_one(&mut desc) } == 0 {
                return None;
            }
            self.pending = Some(desc);
        }
        // The pending frame is application-owned until the RX token drops.
        Some(unsafe { self.pool.data(self.pending.as_ref()?) }.contents())
    }
    pub fn discard(&mut self) {
        if let Some(d) = self.pending.take() {
            self.refill.push(d);
        }
    }
    pub fn stalled(&mut self) -> bool {
        self.tx_free.is_empty() || self.tx.nb_free(1) == 0
    }
}
pub struct Rx<'a> {
    pool: &'a Umem,
    desc: FrameDesc,
    refill: &'a mut Vec<FrameDesc>,
}
impl Drop for Rx<'_> {
    fn drop(&mut self) {
        self.refill.push(self.desc);
    }
}
impl RxToken for Rx<'_> {
    fn consume<R, F: FnOnce(&[u8]) -> R>(self, f: F) -> R {
        f(unsafe { self.pool.data(&self.desc) }.contents())
    }
}
pub struct Tx<'a> {
    pool: &'a Umem,
    tx: &'a mut TxQueue,
    free: &'a mut Vec<FrameDesc>,
}
impl TxToken for Tx<'_> {
    fn consume<R, F: FnOnce(&mut [u8]) -> R>(self, len: usize, f: F) -> R {
        // Device::transmit/receive checked both ring space and a free frame.
        // This token exclusively borrows the queue until the frame is submitted.
        let mut d = self.free.pop().unwrap();
        let mut frame = unsafe { self.pool.data_mut(&mut d) };
        frame.cursor().set_pos(len);
        let result = f(frame.contents_mut());
        assert_eq!(unsafe { self.tx.produce_one(&d) }, 1);
        result
    }
}
impl Device for Queue {
    type RxToken<'a> = Rx<'a>;
    type TxToken<'a> = Tx<'a>;
    fn capabilities(&self) -> DeviceCapabilities {
        let mut caps = DeviceCapabilities::default();
        caps.medium = Medium::Ethernet;
        caps.max_transmission_unit = 1514;
        caps
    }
    fn receive(&mut self, _: Instant) -> Option<(Rx<'_>, Tx<'_>)> {
        if self.stalled() {
            return None;
        }
        Some((
            Rx {
                pool: &self.pool,
                desc: self.pending.take()?,
                refill: &mut self.refill,
            },
            Tx {
                pool: &self.pool,
                tx: &mut self.tx,
                free: &mut self.tx_free,
            },
        ))
    }
    fn transmit(&mut self, _: Instant) -> Option<Tx<'_>> {
        if self.stalled() {
            return None;
        }
        Some(Tx {
            pool: &self.pool,
            tx: &mut self.tx,
            free: &mut self.tx_free,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn receive_pool_and_both_rings_cover_the_requested_burst() {
        for rx in [512, 4096] {
            let (umem, socket) = queue_configs(Mode::Generic, rx).unwrap();
            assert_eq!(
                umem.fill_queue_size().get(),
                rx.max(UmemConfig::default().fill_queue_size().get())
            );
            assert_eq!(
                socket.rx_queue_size().get(),
                rx.max(SocketConfig::default().rx_queue_size().get())
            );
            let mib = (TX_FRAMES + rx) * umem.frame_size().get() / (1024 * 1024);
            assert_eq!(mib, if rx == 512 { 4 } else { 18 });
        }
    }
}
