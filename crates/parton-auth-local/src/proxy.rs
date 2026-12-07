//! Trusted proxies: which peers may say who the client is
//! (`X-Forwarded-For`).

use std::net::IpAddr;
use std::str::FromStr;

/// An address block (`10.0.0.0/8`, `fd00::/8`, or one address).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cidr {
    addr: IpAddr,
    prefix: u8,
}

/// A block that does not parse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CidrError(pub String);

impl std::fmt::Display for CidrError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "`{}` is not an address or a CIDR block", self.0)
    }
}

impl std::error::Error for CidrError {}

impl FromStr for Cidr {
    type Err = CidrError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let bad = || CidrError(s.to_string());
        let s = s.trim();
        let (a, p) = match s.split_once('/') {
            Some((a, p)) => (a, Some(p)),
            None => (s, None),
        };
        let addr: IpAddr = a.parse().map_err(|_| bad())?;
        let addr = addr.to_canonical();
        let max = if addr.is_ipv4() { 32 } else { 128 };
        let prefix = match p {
            Some(p) => p.parse::<u8>().map_err(|_| bad())?,
            None => max,
        };
        if prefix > max {
            return Err(bad());
        }
        Ok(Cidr { addr, prefix })
    }
}

impl Cidr {
    /// A comma- or space-separated list (`TRUSTED_PROXIES`); empty: none.
    pub fn parse_list(s: &str) -> Result<Vec<Cidr>, CidrError> {
        s.split(|c: char| c == ',' || c.is_whitespace())
            .filter(|p| !p.is_empty())
            .map(str::parse)
            .collect()
    }

    /// Whether `ip` is in the block.
    pub fn contains(&self, ip: IpAddr) -> bool {
        let bits = |a: IpAddr| -> u128 {
            match a {
                IpAddr::V4(v) => u128::from(u32::from(v)),
                IpAddr::V6(v) => u128::from(v),
            }
        };
        let ip = ip.to_canonical();
        if ip.is_ipv4() != self.addr.is_ipv4() {
            return false;
        }
        let width = if ip.is_ipv4() { 32 } else { 128 };
        if self.prefix == 0 {
            return true;
        }
        let shift = width - u32::from(self.prefix);
        (bits(ip) >> shift) == (bits(self.addr) >> shift)
    }
}

/// The client address: the peer's, unless the peer is a trusted proxy;
/// then the `X-Forwarded-For` entries are read from the right (each proxy
/// appends the address it was reached from), skipping trusted proxies, and
/// the first other one is the client (all trusted: the leftmost). Entries a
/// client wrote itself (further left) are never reached.
pub(crate) fn client_from(trusted: &[Cidr], peer: IpAddr, forwarded: &[&str]) -> String {
    let is_trusted = |ip: IpAddr| trusted.iter().any(|c| c.contains(ip));
    if !is_trusted(peer) {
        return peer.to_canonical().to_string();
    }
    let mut leftmost = None;
    for entry in forwarded.iter().rev() {
        match entry.parse::<IpAddr>() {
            Ok(ip) if is_trusted(ip) => leftmost = Some(ip.to_canonical().to_string()),
            Ok(ip) => return ip.to_canonical().to_string(),
            // not an address: what the last trusted proxy was reached from
            // is unknown; the entry stands for it
            Err(_) => return entry.to_string(),
        }
    }
    leftmost.unwrap_or_else(|| peer.to_canonical().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn blocks_parse_and_contain() {
        let c: Cidr = "10.0.0.0/8".parse().unwrap();
        assert!(c.contains(ip("10.1.2.3")));
        assert!(c.contains(ip("::ffff:10.1.2.3")), "a mapped IPv4 peer");
        assert!(!c.contains(ip("11.0.0.1")));
        assert!(!c.contains(ip("::1")));
        let one: Cidr = "172.18.0.5".parse().unwrap();
        assert!(one.contains(ip("172.18.0.5")) && !one.contains(ip("172.18.0.6")));
        let v6: Cidr = "fd00::/8".parse().unwrap();
        assert!(v6.contains(ip("fd12::1")) && !v6.contains(ip("fe80::1")));
        let all: Cidr = "0.0.0.0/0".parse().unwrap();
        assert!(all.contains(ip("8.8.8.8")));
        for bad in ["10.0.0.0/33", "nope", "1.2.3.4/x", "::/129"] {
            assert!(bad.parse::<Cidr>().is_err(), "{bad}");
        }
        assert_eq!(
            Cidr::parse_list(" 10.0.0.0/8, 127.0.0.1  ::1 ")
                .unwrap()
                .len(),
            3
        );
        assert!(Cidr::parse_list("").unwrap().is_empty());
        assert!(Cidr::parse_list("10.0.0.0/8,bad").is_err());
    }

    #[test]
    fn only_a_trusted_peer_names_the_client() {
        let trusted = Cidr::parse_list("10.0.0.0/8").unwrap();
        // a trusted proxy: the rightmost entry that is not a proxy
        assert_eq!(
            client_from(&trusted, ip("10.0.0.2"), &["6.6.6.6", "1.2.3.4"]),
            "1.2.3.4"
        );
        // through two proxies
        assert_eq!(
            client_from(
                &trusted,
                ip("10.0.0.2"),
                &["6.6.6.6", "1.2.3.4", "10.0.0.9"]
            ),
            "1.2.3.4"
        );
        // no header: the proxy itself
        assert_eq!(client_from(&trusted, ip("10.0.0.2"), &[]), "10.0.0.2");
        // an untrusted peer's header is ignored (spoofed)
        assert_eq!(
            client_from(&trusted, ip("8.8.8.8"), &["1.2.3.4"]),
            "8.8.8.8"
        );
        // nobody trusted: always the peer
        assert_eq!(client_from(&[], ip("10.0.0.2"), &["1.2.3.4"]), "10.0.0.2");
    }
}
