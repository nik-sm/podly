//! Requests to a server that is known by its public key. Short codes
//! authenticate that key on a separate TLS connection (see `pairing`).
//!
//! A request is one connection: a token that tells the server who asks, a line
//! of JSON and maybe some bytes. The answer has the same form, without a token.
//! Only the server has a key pair. The client checks that it reached exactly
//! this server before it sends the token. There are no certificates or names.
use std::{
    io::{self, BufRead, BufReader, IoSlice, Read, Write},
    net::{SocketAddr, TcpStream, ToSocketAddrs},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, ensure};
use aws_lc_rs::{rand::SystemRandom, signature::Ed25519KeyPair};
use rustls::{
    AlertDescription, CertificateError, ClientConfig, ClientConnection, DigitallySignedStruct, Error, ServerConfig,
    ServerConnection, SignatureScheme, StreamOwned,
    client::{
        Resumption,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    crypto::{
        CryptoProvider,
        aws_lc_rs::{default_provider, sign::any_supported_type},
        verify_tls13_signature_with_raw_key,
    },
    pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName, SubjectPublicKeyInfoDer, UnixTime},
    server::{AlwaysResolvesServerRawPublicKeys, NoServerSessionStorage},
    sign::CertifiedKey,
    version::TLS13,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{Membership, digest};

pub(super) mod pairing;

/// Change this with every change that another version would not understand.
/// Different versions then refuse to talk to each other.
const PROTOCOL: &[u8] = b"podly/20";
const PAIRING: &[u8] = b"podly/20/pair";
/// How much one side sends at once, and how much a stranger may send.
const LONGEST: u64 = 16 << 20;
const STRANGER: u64 = 4 << 10;
/// For the whole request, however slowly the other side talks.
const PATIENCE: Duration = Duration::from_secs(30);

pub(super) struct Invitation {
    pub server: String,
    pub secret: String,
    pub addresses: String,
}

/// The key pair of a server.
pub struct Key {
    key: Arc<CertifiedKey>,
    pub(super) codes: pairing::Codes,
    /// The digest of the public key.
    pub id: String,
}

impl Key {
    pub fn generate() -> Result<Vec<u8>> {
        let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).ok().context("cannot generate a key")?;
        Ok(key.as_ref().to_vec())
    }

    pub fn load(private: &[u8]) -> Result<Self> {
        let key = any_supported_type(&PrivatePkcs8KeyDer::from(private).into()).context("damaged private key")?;
        let public = key.public_key().context("private key without a public key")?.to_vec();
        let id = digest(&public);
        Ok(Self { key: Arc::new(CertifiedKey::new(vec![public.into()], key)), id, codes: Default::default() })
    }
}

/// Ordinary requests require a known key. Only a pairing connection
/// can defer checking the identity until the code authenticates it.
#[derive(Debug)]
enum Peer {
    Pinned(String),
    Pairing,
}

#[derive(Debug)]
struct Only {
    peer: Peer,
    crypto: CryptoProvider,
}

impl ServerCertVerifier for Only {
    fn verify_server_cert(
        &self,
        key: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        if let Peer::Pinned(id) = &self.peer
            && digest(key) != *id
        {
            return Err(CertificateError::ApplicationVerificationFailure.into());
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        Err(Error::General("only TLS 1.3 is allowed".into()))
    }

    /// The server proves that it has the private key.
    fn verify_tls13_signature(
        &self,
        text: &[u8],
        key: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        let key = SubjectPublicKeyInfoDer::from(key.as_ref());
        verify_tls13_signature_with_raw_key(text, &key, signature, &self.crypto.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.crypto.signature_verification_algorithms.supported_schemes()
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

/// A connection that ends when its time is over.
struct Timed {
    stream: TcpStream,
    until: Instant,
}

impl Timed {
    fn new(stream: TcpStream) -> io::Result<Self> {
        stream.set_nodelay(true)?;
        Ok(Self { stream, until: Instant::now() + PATIENCE })
    }

    fn left(&self) -> io::Result<Option<Duration>> {
        let left = self.until.saturating_duration_since(Instant::now());
        if left.is_zero() { Err(io::ErrorKind::TimedOut.into()) } else { Ok(Some(left)) }
    }
}

impl Read for Timed {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.stream.set_read_timeout(self.left()?)?;
        self.stream.read(buffer)
    }
}

impl Write for Timed {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.stream.set_write_timeout(self.left()?)?;
        self.stream.write(bytes)
    }
    /// The TLS library sends its last words, such as a wrong version, in one call.
    fn write_vectored(&mut self, parts: &[IoSlice<'_>]) -> io::Result<usize> {
        self.stream.set_write_timeout(self.left()?)?;
        self.stream.write_vectored(parts)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

trait Stream: Read + Write + Send {}
impl<T: Read + Write + Send> Stream for T {}
type Link = BufReader<Box<dyn Stream>>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Message<T> {
    message: T,
    /// How many bytes follow.
    bytes: u64,
}

fn send(link: &mut Link, message: &impl Serialize, body: &[u8]) -> Result<()> {
    let mut text = serde_json::to_vec(&Message { message, bytes: body.len() as u64 })?;
    text.push(b'\n');
    ensure!((text.len() + body.len()) as u64 <= LONGEST, "outgoing message exceeds the {LONGEST}-byte limit");
    let stream = link.get_mut();
    stream.write_all(&text)?;
    stream.write_all(body)?;
    Ok(stream.flush()?)
}

fn gone(error: io::Error) -> anyhow::Error {
    match error.kind() {
        io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset => {
            anyhow!("connection closed while reading a Podly message")
        }
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => anyhow!("timed out waiting for data"),
        _ => error.into(),
    }
}

fn line(link: &mut Link, limit: u64) -> Result<Vec<u8>> {
    let mut line = Vec::new();
    link.take(limit).read_until(b'\n', &mut line).map_err(gone)?;
    ensure!(!line.is_empty(), "connection closed while reading a Podly message");
    ensure!(line.pop() == Some(b'\n'), "missing line terminator within the {limit}-byte limit");
    Ok(line)
}

fn receive<T: DeserializeOwned>(link: &mut Link, limit: u64) -> Result<(T, Vec<u8>)> {
    let text = line(link, limit)?;
    let Message { message, bytes } = serde_json::from_slice(&text).context("invalid Podly message header")?;
    ensure!(bytes <= limit, "message body exceeds the {limit}-byte limit");
    let mut body = Vec::new();
    link.take(bytes).read_to_end(&mut body).map_err(gone)?;
    ensure!(body.len() as u64 == bytes, "connection closed after {} of {bytes} bytes", body.len());
    Ok((message, body))
}

/// Say what a failed handshake means.
fn explain(error: io::Error) -> anyhow::Error {
    let text = match error.get_ref().and_then(|e| e.downcast_ref::<Error>()) {
        Some(Error::AlertReceived(AlertDescription::NoApplicationProtocol) | Error::NoApplicationProtocol) => {
            "incompatible Podly protocol versions. Use the same Podly build on all machines"
        }
        Some(Error::InvalidCertificate(_)) => "server identity does not match the expected server ID",
        _ => "TLS handshake failed",
    };
    anyhow!(error).context(text)
}

fn connect(target: SocketAddr, server: &str, protocol: &[u8]) -> Result<Link> {
    Ok(BufReader::new(Box::new(handshake(target, Peer::Pinned(server.into()), protocol)?)))
}

fn handshake(target: SocketAddr, peer: Peer, protocol: &[u8]) -> Result<StreamOwned<ClientConnection, Timed>> {
    ensure!(matches!(peer, Peer::Pairing) == (protocol == PAIRING), "wrong protocol for server verification");
    let mut stream = Timed::new(TcpStream::connect_timeout(&target, Duration::from_secs(5))?)?;
    let crypto = default_provider();
    let mut config = ClientConfig::builder_with_provider(Arc::new(crypto.clone()))
        .with_protocol_versions(&[&TLS13])?
        .dangerous() // Only because it replaces the usual check for a certificate.
        .with_custom_certificate_verifier(Arc::new(Only { peer, crypto }))
        .with_no_client_auth();
    config.alpn_protocols = vec![protocol.into()];
    config.resumption = Resumption::disabled();
    let mut tls = ClientConnection::new(Arc::new(config), ServerName::try_from("podly")?)?;
    while tls.is_handshaking() {
        tls.complete_io(&mut stream).map_err(explain)?;
    }
    ensure!(tls.alpn_protocol() == Some(protocol), "TLS connection did not negotiate the Podly protocol");
    Ok(StreamOwned::new(tls, stream))
}

/// Find the server. The address where it answers comes first from then on, so
/// that others, which may not even refuse a connection, cost time only once.
fn reach(member: &mut Membership) -> Result<Link> {
    let mut problems = Vec::new();
    let mut tried = std::collections::HashSet::new();
    for name in member.addresses.split(',') {
        let targets = match name.to_socket_addrs() {
            Ok(targets) => targets,
            Err(error) => {
                problems.push(format!("cannot resolve server address {name}: {error}"));
                continue;
            }
        };
        for target in targets {
            if !tried.insert(target) {
                continue;
            }
            match connect(target, &member.server, PROTOCOL) {
                Ok(link) => {
                    let first = target.to_string();
                    let others = member.addresses.split(',').filter(|other| *other != first);
                    member.addresses = [first.as_str()].into_iter().chain(others).collect::<Vec<_>>().join(",");
                    return Ok(link);
                }
                Err(error) => {
                    let resolved = if name == target.to_string() { String::new() } else { format!(" ({target})") };
                    problems.push(format!("{name}{resolved}: {error:#}"));
                }
            }
        }
    }
    Err(anyhow!("cannot reach the server. {}", problems.join(", ")))
}

/// The request was sent, but the client has no definitive answer.
#[derive(Debug)]
pub(super) struct Unanswered;

impl std::fmt::Display for Unanswered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("no reply from the server")
    }
}

/// Ask the server that this machine belongs to.
pub fn ask<Q: Serialize, R: DeserializeOwned>(
    member: &mut Membership,
    request: &Q,
    body: &[u8],
) -> Result<(R, Vec<u8>)> {
    if member.token.is_empty()
        && let Some(path) = member.addresses.strip_prefix("unix:")
    {
        let stream = std::os::unix::net::UnixStream::connect(path).context(
            "cannot reach the project socket. Check the server. If the socket is stale, \
             run `podly stop` and `podly run --cluster` on the host",
        )?;
        let mut caller = Caller::local(stream)?;
        caller.answer(request, body)?;
        return caller.request(true).context(Unanswered);
    }
    let mut link = reach(member)?;
    link.get_mut().write_all(format!("{}\n", member.token).as_bytes())?;
    send(&mut link, request, body)?;
    receive(&mut link, LONGEST).context(Unanswered)
}

/// Somebody who connected to this server.
pub struct Caller {
    link: Link,
    pub token: String,
}

impl Caller {
    pub(super) fn local(stream: std::os::unix::net::UnixStream) -> Result<Self> {
        stream.set_read_timeout(Some(PATIENCE))?;
        stream.set_write_timeout(Some(PATIENCE))?;
        Ok(Self { link: BufReader::new(Box::new(stream)), token: String::new() })
    }
    pub fn accept(stream: TcpStream, key: &Key) -> Result<Option<Self>> {
        let mut stream = Timed::new(stream)?;
        let mut config = ServerConfig::builder_with_provider(Arc::new(default_provider()))
            .with_protocol_versions(&[&TLS13])?
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(AlwaysResolvesServerRawPublicKeys::new(key.key.clone())));
        config.alpn_protocols = vec![PROTOCOL.into(), PAIRING.into()];
        config.session_storage = Arc::new(NoServerSessionStorage {});
        config.send_tls13_tickets = 0;
        let mut tls = ServerConnection::new(Arc::new(config))?;
        while tls.is_handshaking() {
            tls.complete_io(&mut stream).map_err(explain)?;
        }
        if tls.alpn_protocol() == Some(PAIRING) {
            key.codes.pair(StreamOwned::new(tls, stream))?;
            return Ok(None);
        }
        ensure!(tls.alpn_protocol() == Some(PROTOCOL), "TLS connection did not negotiate the Podly protocol");
        let mut link: Link = BufReader::new(Box::new(StreamOwned::new(tls, stream)));
        let token = String::from_utf8(line(&mut link, 200)?)?;
        Ok(Some(Self { link, token }))
    }

    /// Read the request. A stranger may only send a short one.
    pub fn request<Q: DeserializeOwned>(&mut self, known: bool) -> Result<(Q, Vec<u8>)> {
        receive(&mut self.link, if known { LONGEST } else { STRANGER })
    }

    pub fn answer(&mut self, reply: &impl Serialize, body: &[u8]) -> Result<()> {
        send(&mut self.link, reply, body)
    }
}

#[cfg(test)]
mod tests {
    use std::{net::TcpListener, thread};

    use super::*;

    fn key() -> Key {
        Key::load(&Key::generate().unwrap()).unwrap()
    }

    fn member(addresses: &str, server: &str, token: &str) -> Membership {
        Membership { token: token.into(), server: server.into(), addresses: addresses.into() }
    }

    fn try_to_ask(addresses: &str, server: &str, token: &str, request: &str, body: &[u8]) -> Result<(String, Vec<u8>)> {
        ask(&mut member(addresses, server, token), &request, body)
    }

    /// Let `client` do something with a server that repeats what it hears.
    fn with_server<T>(known: bool, client: impl FnOnce(&str, &str) -> T) -> (T, Result<(String, String)>) {
        let key = key();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (address, id) = (listener.local_addr().unwrap().to_string(), key.id.clone());
        let server = thread::spawn(move || {
            let mut caller = Caller::accept(listener.accept()?.0, &key)?.unwrap();
            let (request, body) = caller.request::<String>(known)?;
            caller.answer(&request, &body)?;
            Ok((caller.token, request))
        });
        let answer = client(&address, &id);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !server.is_finished() {
            assert!(Instant::now() < deadline, "the test server never finished the request");
            thread::sleep(Duration::from_millis(5));
        }
        (answer, server.join().unwrap())
    }

    #[test]
    fn a_request_and_its_bytes_arrive_unchanged() {
        let bytes: Vec<u8> = (0..=255).cycle().take(3 << 20).collect();
        let (answer, seen) =
            with_server(true, |address, id| try_to_ask(address, id, "token", "line\nbreak", &bytes).unwrap());
        assert_eq!((answer.0.as_str(), answer.1 == bytes), ("line\nbreak", true));
        assert_eq!(seen.unwrap(), ("token".into(), "line\nbreak".into()));
    }

    #[test]
    fn the_address_that_works_comes_first_from_then_on() {
        let (_, seen) = with_server(true, |address, id| {
            let port = address.rsplit(':').next().unwrap();
            // An unknown name, a closed port, and a name that may first lead to ::1.
            let invited = format!("podly.invalid:1,127.0.0.1:1,localhost:{port}");
            let mut member = member(&invited, id, "");
            ask::<_, String>(&mut member, &"", &[]).unwrap();
            assert_eq!(member.addresses, format!("{address},{invited}"));
        });
        seen.unwrap();
        // Nothing is added twice, and a failure changes nothing.
        let (_, seen) = with_server(true, |address, id| {
            let mut member = member(&format!("127.0.0.1:1,{address}"), id, "");
            ask::<_, String>(&mut member, &"", &[]).unwrap();
            assert_eq!(member.addresses, format!("{address},127.0.0.1:1"));
        });
        seen.unwrap();
        let addresses = "127.0.0.1:1,127.0.0.1:1,podly.invalid:1";
        let mut nowhere = member(addresses, "", "");
        let error = ask::<_, String>(&mut nowhere, &"", &[]).unwrap_err();
        assert!(format!("{error:#}").contains("cannot resolve server address podly.invalid:1"), "{error:#}");
        assert_eq!(format!("{error:#}").matches("127.0.0.1:1").count(), 1, "{error:#}");
        assert_eq!(nowhere.addresses, addresses);
    }

    #[test]
    fn another_server_does_not_see_the_token() {
        let (error, seen) =
            with_server(true, |address, _| try_to_ask(address, &key().id, "token", "", &[]).unwrap_err());
        assert!(format!("{error:#}").contains("server identity does not match"), "{error:#}");
        assert!(seen.is_err());
    }

    #[test]
    fn another_version_says_so() {
        let (error, seen) =
            with_server(true, |address, id| connect(address.parse().unwrap(), id, b"podly/15").err().unwrap());
        assert!(format!("{error:#}").contains("incompatible Podly protocol versions"), "{error:#}");
        assert!(seen.is_err());
    }

    #[test]
    fn a_lost_connection_says_so() {
        let key = key();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (address, id) = (listener.local_addr().unwrap().to_string(), key.id.clone());
        let server = thread::spawn(move || {
            Caller::accept(listener.accept().unwrap().0, &key).unwrap().unwrap().request::<String>(true).unwrap();
        });
        let error = try_to_ask(&address, &id, "", "", &[]).unwrap_err();
        assert!(error.is::<Unanswered>());
        assert_eq!(format!("{error:#}"), "no reply from the server: connection closed while reading a Podly message");
        server.join().unwrap();
        assert_eq!(gone(io::ErrorKind::TimedOut.into()).to_string(), "timed out waiting for data");
    }

    #[test]
    fn strangers_are_cut_off() {
        let (_, seen) = with_server(true, |address, _| {
            TcpStream::connect(address).unwrap().write_all(b"GET / HTTP/1.1\r\n\r\n").unwrap();
        });
        assert!(seen.is_err());
        let long = "x".repeat(5000);
        let (_, seen) = with_server(false, |address, id| try_to_ask(address, id, "", &long, &[]).map(|_| ()));
        assert!(
            format!("{:#}", seen.unwrap_err())
                .contains(&format!("missing line terminator within the {STRANGER}-byte limit"))
        );
        let (_, seen) = with_server(false, |address, id| try_to_ask(address, id, "", "", long.as_bytes()).map(|_| ()));
        assert!(
            format!("{:#}", seen.unwrap_err()).contains(&format!("message body exceeds the {STRANGER}-byte limit"))
        );
        let (_, seen) = with_server(true, |address, id| try_to_ask(address, id, &long, "", &[]).map(|_| ()));
        assert!(format!("{:#}", seen.unwrap_err()).contains("missing line terminator within the 200-byte limit"));
    }

    #[test]
    fn a_vectored_write_makes_progress_and_respects_the_deadline() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut timed = Timed::new(listener.accept().unwrap().0).unwrap();
        let parts = [IoSlice::new(b"abc"), IoSlice::new(b"def")];
        let n = timed.write_vectored(&parts).unwrap();
        assert!((1..=6).contains(&n));
        let mut got = vec![0; n];
        peer.read_exact(&mut got).unwrap();
        assert_eq!(got, &b"abcdef"[..n]);
        timed.until = Instant::now();
        assert_eq!(timed.write_vectored(&parts).unwrap_err().kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn a_slow_talker_runs_out_of_time() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut slow = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let mut timed = Timed::new(listener.accept().unwrap().0).unwrap();
        timed.until = Instant::now() + Duration::from_millis(300);
        let talk = thread::spawn(move || {
            for _ in 0..100 {
                if slow.write_all(b"x").is_err() {
                    break;
                }
                thread::sleep(Duration::from_millis(20))
            }
        });
        let start = Instant::now();
        let error = io::copy(&mut (&mut timed).take(100), &mut io::sink()).unwrap_err();
        assert!(matches!(error.kind(), io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock), "{error}");
        assert!(start.elapsed() < Duration::from_secs(2));
        drop(timed);
        talk.join().unwrap();
    }
}
