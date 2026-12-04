//! Validation and comparison of the `host:port` addresses peers dial.

/// Check that `addr` is one a peer can dial: `host:port` with no leading or
/// trailing whitespace, a non-empty host, a port from 1 to 65535 written in
/// plain digits (no sign, no leading zero), an IPv6 host written in closed
/// brackets around a valid address (`[::1]:9000`), a non-IP host made of
/// ASCII letters, digits, `.` and `-` whose last label does not start with a
/// digit, and a host that is not an unspecified IP (`0.0.0.0`, `::`,
/// `::ffff:0.0.0.0`), which binds every interface but reaches none.
///
/// The last-label rule keeps out `0:9000`, `127.1:9000`, `0x0a.0.0.1:9000`
/// and `010.0.0.1:9000`: the system resolver reads them as IPv4 addresses,
/// where a DNS name never ends in a digit-led label.
///
/// # Errors
///
/// A message naming the part of `addr` that is wrong.
pub(crate) fn validate_peer_addr(addr: &str) -> Result<(), String> {
    if addr != addr.trim() {
        return Err(format!("{addr:?} has leading or trailing whitespace"));
    }
    let Some((host, port)) = addr.rsplit_once(':') else {
        return Err(format!("{addr:?} has no port; expected host:port"));
    };
    let host = match host.strip_prefix('[') {
        Some(inner) => match inner.strip_suffix(']') {
            Some(ip) if ip.parse::<std::net::Ipv6Addr>().is_ok() => ip,
            _ => return Err(format!("{addr:?} has an unclosed or invalid IPv6 bracket")),
        },
        None if host.contains(':') => {
            return Err(format!(
                "{addr:?}: an IPv6 host must be bracketed, e.g. [::1]:9000"
            ));
        }
        None => host,
    };
    if host.is_empty() {
        return Err(format!("{addr:?} has an empty host; expected host:port"));
    }
    let plain_digits = port.bytes().all(|b| b.is_ascii_digit()) && !port.starts_with('0');
    if !plain_digits || port.parse::<u16>().is_err() {
        return Err(format!(
            "{addr:?} has port {port:?}; expected 1 to 65535 written in plain digits"
        ));
    }
    match host.parse::<std::net::IpAddr>() {
        Ok(ip) if ip.to_canonical().is_unspecified() => {
            return Err(format!(
                "{addr:?} is an unspecified address, which peers cannot dial"
            ));
        }
        Ok(_) => {}
        Err(_) => {
            if !host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
            {
                return Err(format!(
                    "{addr:?} has an invalid host {host:?}; expected an IP address or a DNS name"
                ));
            }
            if host
                .rsplit('.')
                .next()
                .is_some_and(|label| label.starts_with(|c: char| c.is_ascii_digit()))
            {
                return Err(format!(
                    "{addr:?} has host {host:?}, which a resolver reads as a numeric IPv4 \
                     address; write four dotted decimal parts or a DNS name"
                ));
            }
        }
    }
    Ok(())
}

/// Whether `a` and `b` name the same peer: equal parsed socket addresses
/// when both parse, so IPv6 spellings agree, and otherwise equal up to ASCII
/// case, since DNS names are case-insensitive.
#[cfg(feature = "distributed-raft")]
pub(crate) fn same_addr(a: &str, b: &str) -> bool {
    match (
        a.parse::<std::net::SocketAddr>(),
        b.parse::<std::net::SocketAddr>(),
    ) {
        (Ok(a), Ok(b)) => a == b,
        _ => a.eq_ignore_ascii_case(b),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_peer_addr_refusals() {
        for addr in [
            ":9000",
            "[]:9000",
            "h:0",
            "h:70000",
            "0.0.0.0:9000",
            "[::]:9000",
            " h:1",
            "h:1 ",
            "[::1:9000",
            "::1:9000",
            "[node]:9000",
            "h:+9000",
            "h:09000",
            "0:9000",
            "0.0:9000",
            "0x0:9000",
            "10.1:9000",
            "127.1:9000",
            "010.0.0.1:9000",
            "[::ffff:0.0.0.0]:9000",
            "my host:9000",
            "a/b:9000",
        ] {
            assert!(validate_peer_addr(addr).is_err(), "{addr:?} is refused");
        }
        assert_eq!(
            validate_peer_addr(" h:1").unwrap_err(),
            "\" h:1\" has leading or trailing whitespace"
        );
        assert_eq!(
            validate_peer_addr("[::1:9000").unwrap_err(),
            "\"[::1:9000\" has an unclosed or invalid IPv6 bracket"
        );
        assert_eq!(
            validate_peer_addr("::1:9000").unwrap_err(),
            "\"::1:9000\": an IPv6 host must be bracketed, e.g. [::1]:9000"
        );
        for addr in [
            "[::1]:9000",
            "node-1:9000",
            "10.0.0.1:9000",
            "node.example.com:9000",
            "k8s.svc.cluster.local.:9000",
            "[::ffff:10.0.0.1]:9000",
        ] {
            assert_eq!(validate_peer_addr(addr), Ok(()), "{addr:?} is accepted");
        }
    }

    #[cfg(feature = "distributed-raft")]
    #[test]
    fn same_addr_compares_names_without_case_and_ips_as_parsed() {
        assert!(same_addr("node-2:9000", "Node-2:9000"));
        assert!(same_addr("localhost:9000", "LOCALHOST:9000"));
        assert!(!same_addr("node-2:9000", "node-2:9001"));
        assert!(!same_addr("node-2:9000", "node-3:9000"));
        assert!(same_addr("[fe80::A]:9000", "[fe80::a]:9000"));
        assert!(same_addr("[::1]:9000", "[0:0:0:0:0:0:0:1]:9000"));
        assert!(!same_addr("127.0.0.1:9000", "127.0.0.2:9000"));
    }
}
