//! Exchange a short code for the server key ID and an ordinary invitation.
//! Only this TLS connection starts without a pin. SPAKE2 authenticates its
//! TLS exporter, so the proofs cannot be forwarded between connections.
//! Neither the code nor a worker credential travels over this connection.
use std::{
    io::BufReader,
    net::{IpAddr, ToSocketAddrs},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use aws_lc_rs::hmac;
use parking_lot::Mutex;
use rustls::{ServerConnection, StreamOwned};
use spake2::{Ed25519Group, Identity, Password, Spake2};

use super::{Invitation, Link, PAIRING, Peer, STRANGER, Timed, digest, handshake, receive, send};
use crate::cluster::server::INVITATION_SECS;

const ALPHABET: &[u8; 32] = b"ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const ATTEMPTS: u8 = 8;
const EXPORTER: &[u8] = b"EXPORTER-Podly-pairing-v1";
const REFUSED: &str = "incorrect, expired or disabled code. Run `podly cluster invite` on the server for a new code";

struct Active {
    code: String,
    secret: String,
    until: Instant,
    remaining: u8,
}

/// Only the latest interactive code is valid. Restarting the server clears it.
#[derive(Default)]
pub(in crate::cluster) struct Codes(Mutex<Option<Active>>);

impl Codes {
    pub(in crate::cluster) fn issue(&self, secret: String) -> Result<String> {
        let mut random = [0; 10];
        getrandom::fill(&mut random).map_err(|e| anyhow::anyhow!("cannot generate an invitation code: {e}"))?;
        let mut code = String::new();
        for byte in random {
            let index = usize::from(byte) % ALPHABET.len();
            code.push(char::from(*ALPHABET.get(index).context("invalid alphabet index")?));
        }
        let until = Instant::now() + Duration::from_secs(INVITATION_SECS.into());
        *self.0.lock() = Some(Active { code: code.clone(), secret, until, remaining: ATTEMPTS });
        code.insert(5, '-');
        Ok(code)
    }

    // Reserve an attempt before sending a share. An abandoned exchange
    // counts, and parallel requests share the same limit across all hosts.
    fn begin(&self) -> Option<String> {
        let mut current = self.0.lock();
        let active = current.as_mut().filter(|a| Instant::now() < a.until)?;
        active.remaining = active.remaining.checked_sub(1)?;
        Some(active.code.clone())
    }

    fn confirmed(&self, code: &str) -> Option<String> {
        let mut current = self.0.lock();
        let active = current.as_mut().filter(|a| a.code == code && Instant::now() < a.until)?;
        active.remaining += 1;
        Some(active.secret.clone())
    }

    pub(super) fn pair(&self, tls: StreamOwned<ServerConnection, Timed>) -> Result<()> {
        let binding = tls.conn.export_keying_material([0; 32], EXPORTER, None)?;
        let mut link: Link = BufReader::new(Box::new(tls));
        let (share, _) = receive::<Vec<u8>>(&mut link, STRANGER)?;
        let Some(code) = self.begin() else {
            return send(&mut link, &None::<Vec<u8>>, &[]);
        };
        let (state, reply) = Spake2::<Ed25519Group>::start_b(
            &Password::new(code.as_bytes()),
            &Identity::new(PAIRING),
            &Identity::new(&binding),
        );
        let key = hmac::Key::new(hmac::HMAC_SHA256, &state.finish(&share)?);
        send(&mut link, &Some(reply), &[])?;
        let (proof, _) = receive::<Vec<u8>>(&mut link, STRANGER)?;
        let answer = if hmac::verify(&key, b"worker", &proof).is_ok() {
            self.confirmed(&code).map(|secret| (hmac::sign(&key, b"server").as_ref().to_vec(), secret))
        } else {
            None
        };
        send(&mut link, &answer, &[])
    }
}

fn normalize(input: &str) -> Result<String> {
    let mut code = input.to_ascii_uppercase();
    if code.as_bytes().get(5) == Some(&b'-') {
        code.remove(5);
    }
    ensure!(
        code.len() == 10 && code.bytes().all(|b| ALPHABET.contains(&b)),
        "expected an invitation code like K7PMX-4RTWN"
    );
    Ok(code)
}

fn address(host: &str) -> Result<String> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(std::net::SocketAddr::new(ip, 7312).to_string());
    }
    ensure!(
        !host.is_empty() && !host.contains([',', '/', '@']) && !host.contains(char::is_whitespace),
        "expected a server name or address, optionally followed by :PORT"
    );
    Ok(if host.contains(':') && !host.ends_with(']') { host.to_owned() } else { format!("{host}:7312") })
}

/// Try the server's addresses only until TLS connects. A code is tried once.
pub(in crate::cluster) fn redeem(host: &str, input: &str) -> Result<Invitation> {
    let code = normalize(input)?;
    let address = address(host)?;
    let targets = address.to_socket_addrs().with_context(|| format!("cannot resolve server address {address}"))?;
    let mut problems = Vec::new();
    for target in targets {
        let tls = match handshake(target, Peer::Pairing, PAIRING) {
            Ok(tls) => tls,
            Err(error) => {
                problems.push(format!("{target}: {error:#}"));
                continue;
            }
        };
        let public = tls.conn.peer_certificates().and_then(|keys| keys.first()).context("missing server key")?;
        let server = digest(public);
        let binding = tls.conn.export_keying_material([0; 32], EXPORTER, None)?;
        let mut link: Link = BufReader::new(Box::new(tls));
        let (state, share) = Spake2::<Ed25519Group>::start_a(
            &Password::new(code.as_bytes()),
            &Identity::new(PAIRING),
            &Identity::new(&binding),
        );
        send(&mut link, &share, &[])?;
        let (reply, _) = receive::<Option<Vec<u8>>>(&mut link, STRANGER)?;
        let key = hmac::Key::new(hmac::HMAC_SHA256, &state.finish(&reply.context(REFUSED)?)?);
        send(&mut link, &hmac::sign(&key, b"worker").as_ref(), &[])?;
        let (answer, _) = receive::<Option<(Vec<u8>, String)>>(&mut link, STRANGER)?;
        let (proof, secret) = answer.context(REFUSED)?;
        hmac::verify(&key, b"server", &proof)
            .map_err(|_| anyhow::anyhow!("server did not confirm the invitation code"))?;
        return Ok(Invitation { server, secret, addresses: address });
    }
    bail!("cannot reach the server at {address}. {}", problems.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_and_server_addresses() -> Result<()> {
        assert_eq!(normalize("k7pmx-4rtwn")?, "K7PMX4RTWN");
        assert_eq!(normalize("K7PMX4RTWN")?, "K7PMX4RTWN");
        for input in ["abc", "K7PMX-4RTWN-", "K7PMX-4RTW0", "K7PM-X4RTWN", "K7PMX-4RTWé"] {
            assert!(normalize(input).is_err());
        }
        assert_eq!(address("odin")?, "odin:7312");
        assert_eq!(address("odin:8000")?, "odin:8000");
        assert_eq!(address("192.0.2.1")?, "192.0.2.1:7312");
        assert_eq!(address("::1")?, "[::1]:7312");
        assert_eq!(address("[::1]:8000")?, "[::1]:8000");
        assert!(address("oak,elm").is_err());
        Ok(())
    }

    #[test]
    fn attempts_are_reserved_until_confirmation_and_never_carry_over() -> Result<()> {
        let codes = Codes::default();
        assert!(codes.begin().is_none());
        let first = normalize(&codes.issue("first".into())?)?;
        for _ in 0..ATTEMPTS {
            assert_eq!(codes.begin().as_ref(), Some(&first));
        }
        assert!(codes.begin().is_none());
        assert_eq!(codes.confirmed(&first).as_deref(), Some("first"));
        assert_eq!(codes.begin().as_ref(), Some(&first));
        assert!(codes.begin().is_none());

        let second = normalize(&codes.issue("second".into())?)?;
        assert!(codes.confirmed(&first).is_none());
        assert_eq!(codes.begin().as_ref(), Some(&second));
        codes.0.lock().as_mut().unwrap().until = Instant::now();
        assert!(codes.begin().is_none());
        assert!(codes.confirmed(&second).is_none());
        Ok(())
    }
}
