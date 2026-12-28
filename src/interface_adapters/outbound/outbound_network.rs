use std::{io, net::IpAddr};

use reqwest::{
    Client, ClientBuilder, Url,
    dns::{Addrs, Name, Resolve, Resolving},
};
use url::{Host, Origin};

#[derive(Clone)]
pub(crate) struct OutboundNetwork {
    local_origin: Option<Origin>,
}

impl OutboundNetwork {
    pub(crate) fn new(local_origin: Option<Origin>) -> Self {
        Self { local_origin }
    }

    pub(crate) fn permits_private(&self, url: &Url) -> io::Result<bool> {
        if self
            .local_origin
            .as_ref()
            .is_some_and(|origin| *origin == url.origin())
        {
            return Ok(true);
        }
        let address = match url.host() {
            Some(Host::Domain(_)) => return Ok(false),
            Some(Host::Ipv4(address)) => IpAddr::V4(address),
            Some(Host::Ipv6(address)) => IpAddr::V6(address),
            None => return Err(blocked_destination()),
        };
        if is_public(address) {
            Ok(false)
        } else {
            Err(blocked_destination())
        }
    }

    pub(crate) fn client(private: bool) -> ClientBuilder {
        let builder = Client::builder().no_proxy();
        if private {
            builder
        } else {
            builder.dns_resolver(PublicResolver)
        }
    }
}

struct PublicResolver;

impl Resolve for PublicResolver {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            let addresses: Vec<_> = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(|address| is_public(address.ip()))
                .collect();
            if addresses.is_empty() {
                return Err(blocked_destination().into());
            }
            Ok(Box::new(addresses.into_iter()) as Addrs)
        })
    }
}

fn blocked_destination() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "Outbound address is outside the permitted network",
    )
}

pub(crate) fn is_public(address: IpAddr) -> bool {
    match address.to_canonical() {
        IpAddr::V4(address) => !matches!(
            address.octets(),
            [0 | 10 | 127 | 224..=255, ..]
                | [100, 64..=127, ..]
                | [169, 254, ..]
                | [172, 16..=31, ..]
                | [192, 0, 0 | 2, _]
                | [192, 88, 99, _]
                | [192, 168, ..]
                | [198, 18 | 19, ..]
                | [198, 51, 100, _]
                | [203, 0, 113, _]
        ),
        IpAddr::V6(address) => {
            matches!(address.segments(), [0x2000..=0x3fff, ..])
                && !matches!(
                    address.segments(),
                    [0x2001, 0..=0x1ff | 0xdb8, ..] | [0x2002, ..] | [0x3fff, 0..=0xfff, ..]
                )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_special_purpose_addresses() -> anyhow::Result<()> {
        for address in ["8.8.8.8", "2606:4700:4700::1111"] {
            assert!(is_public(address.parse()?));
        }
        for address in [
            "127.0.0.1",
            "10.0.0.1",
            "169.254.1.1",
            "::ffff:127.0.0.1",
            "fd00::1",
        ] {
            assert!(!is_public(address.parse()?));
        }
        Ok(())
    }

    #[test]
    fn permits_internal_addresses_only_for_the_local_origin() -> anyhow::Result<()> {
        let local = Url::parse("https://192.168.1.1:8443")?;
        let network = OutboundNetwork::new(Some(local.origin()));
        assert!(network.permits_private(&local.join("/api")?)?);
        assert!(
            network
                .permits_private(&Url::parse("https://192.168.1.1")?)
                .is_err()
        );
        assert!(OutboundNetwork::new(None).permits_private(&local).is_err());
        assert!(!network.permits_private(&Url::parse("https://example.org")?)?);
        Ok(())
    }
}
