//! The ports of the servers whose address a test must know before their start.

use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::sync::atomic::{AtomicU16, Ordering};

/// The first of the ports that `free_address` gives, and their number. They
/// are below the ports that Linux and macOS give to connections and to a bind
/// to port 0. So between this call and the start of the server, no other
/// socket of the tests gets the port.
const FIRST: u16 = 10_000;
const PORTS: u16 = 20_000;

/// The ports that this process tried.
static TRIED: AtomicU16 = AtomicU16::new(0);

/// Return an address that nothing listens on, and that no other call of this
/// process returned.
pub fn free_address() -> SocketAddr {
    // Two processes start at different ports.
    let start = std::process::id().wrapping_mul(64);
    for _ in 0..PORTS {
        let tried = u32::from(TRIED.fetch_add(1, Ordering::Relaxed));
        let port = FIRST + (start.wrapping_add(tried) % u32::from(PORTS)) as u16;
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        if TcpListener::bind(addr).is_ok() {
            return addr;
        }
    }
    panic!("no port from {FIRST} on is free");
}
