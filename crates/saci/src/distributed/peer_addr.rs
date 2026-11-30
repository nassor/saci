//! Validation of the `host:port` addresses peers dial.

/// Check that `addr` is one a peer can dial: `host:port` with no leading or
/// trailing whitespace, a non-empty host, a port from 1 to 65535 written in
/// plain digits (no sign, no leading zero), an IPv6 host written in closed
/// brackets around a valid address (`[::1]:9000`), a non-IP host made of
/// ASCII letters, digits, `.` and `-`, and a host that is not an unspecified
/// IP (`0.0.0.0`, `::`), which binds every interface but reaches none.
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
    if host.parse::<std::net::IpAddr>().is_err()
        && !host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
    {
        return Err(format!(
            "{addr:?} has an invalid host {host:?}; expected an IP address or a DNS name"
        ));
    }
    if host
        .parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_unspecified())
    {
        return Err(format!(
            "{addr:?} is an unspecified address, which peers cannot dial"
        ));
    }
    Ok(())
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
        for addr in ["[::1]:9000", "node-1:9000"] {
            assert_eq!(validate_peer_addr(addr), Ok(()), "{addr:?} is accepted");
        }
    }
}
