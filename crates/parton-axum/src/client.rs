//! The client address: the peer's, or what a trusted proxy says it is
//! (`X-Forwarded-For`).

use std::convert::Infallible;
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;
use std::sync::Arc;

use axum::extract::{ConnectInfo, FromRequestParts, Request};
use axum::http::request::Parts;
use axum::http::HeaderMap;
#[cfg(test)]
use axum::http::HeaderValue;
use axum::middleware::Next;
use axum::response::Response;
use axum::Router;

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

impl std::fmt::Display for Cidr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.addr, self.prefix)
    }
}

impl Cidr {
    /// The block's prefix length (`0`: every address of its family).
    pub fn prefix(&self) -> u8 {
        self.prefix
    }

    /// Whether the block is every address of its family (`0.0.0.0/0`,
    /// `::/0`): trusting it as a proxy lets any client choose its address.
    pub fn is_any(&self) -> bool {
        self.prefix == 0
    }

    /// Whether the block is broader than a `/8` (IPv4) or a `/16` (IPv6):
    /// wider than any one proxy fleet's own addresses should be.
    pub fn is_broad(&self) -> bool {
        self.prefix < if self.addr.is_ipv4() { 8 } else { 16 }
    }

    /// The block's first and last address, as numbers in its family.
    fn range(&self) -> (u128, u128) {
        let (bits, width) = match self.addr {
            IpAddr::V4(v) => (u128::from(u32::from(v)), 32u32),
            IpAddr::V6(v) => (u128::from(v), 128u32),
        };
        let host = width - u32::from(self.prefix);
        let mask = if host == 128 {
            u128::MAX
        } else {
            (1u128 << host) - 1
        };
        (bits & !mask, (bits & !mask) | mask)
    }

    /// Whether `blocks` together cover every IPv4 address or every IPv6
    /// address (`0.0.0.0/0`, or `0.0.0.0/1` with `128.0.0.0/1`, ...):
    /// trusting them as proxies lets any client choose its address.
    pub fn cover_every_address(blocks: &[Cidr]) -> bool {
        [(true, u128::from(u32::MAX)), (false, u128::MAX)]
            .into_iter()
            .any(|(v4, max)| {
                let mut ranges: Vec<(u128, u128)> = blocks
                    .iter()
                    .filter(|b| b.addr.is_ipv4() == v4)
                    .map(Cidr::range)
                    .collect();
                ranges.sort_unstable();
                // the next address not yet covered
                let mut next = 0u128;
                for (start, end) in ranges {
                    if start > next {
                        return false;
                    }
                    if end >= next {
                        match end.checked_add(1) {
                            Some(n) if end < max => next = n,
                            _ => return true,
                        }
                    }
                }
                false
            })
    }

    /// A comma- or space-separated list (`PARTON_TRUSTED_PROXIES`); empty:
    /// none.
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
///
/// An entry that is not an address (`unknown`, an obfuscated name) is
/// returned as it is.
pub fn client_from(trusted: &[Cidr], peer: IpAddr, forwarded: &[&str]) -> String {
    let is_trusted = |ip: IpAddr| trusted.iter().any(|c| c.contains(ip));
    if !is_trusted(peer) {
        return peer.to_canonical().to_string();
    }
    let mut leftmost: Option<IpAddr> = None;
    for entry in forwarded.iter().rev() {
        match entry.parse::<IpAddr>() {
            Ok(ip) if is_trusted(ip) => leftmost = Some(ip),
            Ok(ip) => return ip.to_canonical().to_string(),
            // not an address: what the last trusted proxy was reached from
            // is unknown; the entry stands for it
            Err(_) => return (*entry).to_string(),
        }
    }
    leftmost.unwrap_or(peer).to_canonical().to_string()
}

/// [`client_from`] for a request: `peer` is the connection's
/// (`ConnectInfo`), `headers` its headers (every `X-Forwarded-For` line, in
/// order). No peer (a router driven without a server): `"unknown"`.
pub fn client_address(trusted: &[Cidr], peer: Option<SocketAddr>, headers: &HeaderMap) -> String {
    let Some(peer) = peer else {
        return "unknown".into();
    };
    let peer_ip = peer.ip();
    let is_trusted = |ip: IpAddr| trusted.iter().any(|c| c.contains(ip));
    if trusted.is_empty() || !is_trusted(peer_ip) {
        return peer_ip.to_canonical().to_string();
    }
    // Walk X-Forwarded-For lines right-to-left without allocating intermediate
    // Vec<String>s. Non-UTF-8 bytes are preserved via `from_utf8_lossy`, so a
    // spoiled header line is never dropped.
    let mut leftmost: Option<IpAddr> = None;
    for v in headers.get_all("x-forwarded-for").iter().rev() {
        for raw in v.as_bytes().rsplit(|b| *b == b',') {
            match std::str::from_utf8(raw) {
                Ok(s) => {
                    let entry = s.trim();
                    if entry.is_empty() {
                        continue;
                    }
                    match entry.parse::<IpAddr>() {
                        Ok(ip) if is_trusted(ip) => leftmost = Some(ip),
                        Ok(ip) => return ip.to_canonical().to_string(),
                        Err(_) => return entry.to_string(),
                    }
                }
                Err(_) => {
                    let lossy = String::from_utf8_lossy(raw);
                    let entry = lossy.trim();
                    if entry.is_empty() {
                        continue;
                    }
                    // U+FFFD is never a valid IpAddr, so this entry stands for
                    // the unknown client address directly.
                    return entry.to_string();
                }
            }
        }
    }
    leftmost.unwrap_or(peer_ip).to_canonical().to_string()
}

/// Every `X-Forwarded-For` entry, left to right, trimmed, empty ones
/// dropped. A line is read as bytes, not skipped when it is not plain text:
/// a proxy appends the address it was reached from to the client's own
/// line (nginx's `$proxy_add_x_forwarded_for`), so dropping a line a client
/// spoiled would drop that address too. Bytes that are not text become
/// `U+FFFD`, so such an entry is never an address.
pub fn forwarded_for(headers: &HeaderMap) -> Vec<String> {
    headers
        .get_all("x-forwarded-for")
        .iter()
        .flat_map(|v| v.as_bytes().split(|b| *b == b','))
        .map(|e| String::from_utf8_lossy(e).trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// The client's address, resolved once per request by the axum slice from
/// the peer and [`AxumSlice::trusted_proxies`](crate::AxumSlice::trusted_proxies):
/// the peer's own, unless the peer is a trusted proxy (then the rightmost
/// `X-Forwarded-For` entry that is not one). A header from any other peer
/// is ignored.
///
/// As an extractor it never fails: outside the slice's router (no
/// resolved address) it is the peer's address, or `"unknown"` without one.
/// Usually an IP address ([`ClientIp::ip`]); a trusted proxy may name the
/// client otherwise (`unknown`), and that name is kept.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClientIp(pub String);

impl ClientIp {
    /// The address as text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The address, when it is one.
    pub fn ip(&self) -> Option<IpAddr> {
        self.0.parse().ok()
    }

    /// What the slice resolved for this request, if its layer ran.
    pub fn from_extensions(ext: &axum::http::Extensions) -> Option<&ClientIp> {
        ext.get::<ClientIp>()
    }
}

impl std::fmt::Display for ClientIp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Internal peer-address extension attached by `server::serve` so [`ClientIp`]
/// always knows the connection's peer even when `AxumSlice::with_connect_info`
/// is off (and `ConnectInfo<SocketAddr>` is not exposed to handlers).
#[derive(Clone, Copy, Debug)]
pub(crate) struct PeerAddr(pub(crate) SocketAddr);

impl<S: Send + Sync> FromRequestParts<S> for ClientIp {
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, Self::Rejection> {
        if let Some(c) = parts.extensions.get::<ClientIp>() {
            return Ok(c.clone());
        }
        let peer = parts.extensions.get::<PeerAddr>().map(|p| p.0).or_else(|| {
            parts
                .extensions
                .get::<ConnectInfo<SocketAddr>>()
                .map(|c| c.0)
        });
        Ok(ClientIp(client_address(&[], peer, &parts.headers)))
    }
}

/// Wrap `app` so every request carries its [`ClientIp`].
pub(crate) fn layer(app: Router, trusted: Arc<[Cidr]>) -> Router {
    app.layer(axum::middleware::from_fn(
        move |mut req: Request, next: Next| {
            let trusted = trusted.clone();
            async move {
                let peer = req.extensions().get::<PeerAddr>().map(|p| p.0).or_else(|| {
                    req.extensions()
                        .get::<ConnectInfo<SocketAddr>>()
                        .map(|c| c.0)
                });
                let ip = client_address(&trusted, peer, req.headers());
                req.extensions_mut().insert(ClientIp(ip));
                let res: Response = next.run(req).await;
                res
            }
        },
    ))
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

    #[test]
    fn a_request_resolves_from_its_peer_and_headers() {
        let mut h = HeaderMap::new();
        h.append("x-forwarded-for", "6.6.6.6, 1.2.3.4".parse().unwrap());
        h.append("x-forwarded-for", "10.0.0.9".parse().unwrap());
        let trusted = Cidr::parse_list("10.0.0.0/8").unwrap();
        let proxy: SocketAddr = "10.0.0.2:4000".parse().unwrap();
        let direct: SocketAddr = "[::ffff:8.8.8.8]:4000".parse().unwrap();
        assert_eq!(client_address(&trusted, Some(proxy), &h), "1.2.3.4");
        assert_eq!(client_address(&trusted, Some(direct), &h), "8.8.8.8");
        assert_eq!(client_address(&[], Some(proxy), &h), "10.0.0.2");
        assert_eq!(client_address(&trusted, None, &h), "unknown");
        assert_eq!(ClientIp("1.2.3.4".into()).ip(), Some(ip("1.2.3.4")));
        assert_eq!(ClientIp("unknown".into()).ip(), None);
    }

    #[test]
    fn a_line_that_is_not_text_still_counts() {
        let trusted = Cidr::parse_list("10.0.0.0/8").unwrap();
        let proxy: SocketAddr = "10.0.0.2:4000".parse().unwrap();
        // what nginx forwards for a client that sent `X-Forwarded-For: \xff`
        let mut h = HeaderMap::new();
        h.append(
            "x-forwarded-for",
            HeaderValue::from_bytes(b"\xff, 1.2.3.4").unwrap(),
        );
        assert_eq!(client_address(&trusted, Some(proxy), &h), "1.2.3.4");
        // nothing readable to the right: never the proxy itself
        let mut h = HeaderMap::new();
        h.append("x-forwarded-for", HeaderValue::from_bytes(b"\xff").unwrap());
        let ip = client_address(&trusted, Some(proxy), &h);
        assert_ne!(ip, "10.0.0.2");
        assert!(ip.parse::<IpAddr>().is_err(), "{ip}");
    }
}

#[cfg(test)]
mod cover_tests {
    use super::Cidr;

    fn blocks(s: &str) -> Vec<Cidr> {
        Cidr::parse_list(s).unwrap()
    }

    #[test]
    fn blocks_that_together_cover_a_family_are_every_address() {
        for s in [
            "0.0.0.0/0",
            "::/0",
            "0.0.0.0/1, 128.0.0.0/1",
            "128.0.0.0/1 10.0.0.0/8 0.0.0.0/1",
            "::/1, 8000::/1",
            "0.0.0.0/2, 64.0.0.0/2, 128.0.0.0/1",
        ] {
            assert!(Cidr::cover_every_address(&blocks(s)), "{s}");
        }
        for s in [
            "",
            "10.0.0.0/8",
            "0.0.0.0/1",
            "0.0.0.0/1, 128.0.0.0/2",
            "0.0.0.0/1, ::/1",
            "::/1, 8000::/2",
        ] {
            assert!(!Cidr::cover_every_address(&blocks(s)), "{s}");
        }
    }

    #[test]
    fn broad_blocks() {
        assert!(blocks("0.0.0.0/7")[0].is_broad());
        assert!(!blocks("10.0.0.0/8")[0].is_broad());
        assert!(blocks("fd00::/15")[0].is_broad());
        assert!(!blocks("fd00::/16")[0].is_broad());
    }
}
