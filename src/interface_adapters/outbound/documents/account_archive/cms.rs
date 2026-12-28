use anyhow::{Context, Result, ensure};
use openssl::{
    aes::{AesKey, unwrap_key, wrap_key},
    rand::rand_bytes,
    symm::{Cipher, decrypt_aead, encrypt_aead},
};

const AUTH_ENVELOPED: &[u8] = b"\x06\x0b\x2a\x86\x48\x86\xf7\x0d\x01\x09\x10\x01\x17";
const DATA: &[u8] = b"\x06\x09\x2a\x86\x48\x86\xf7\x0d\x01\x07\x01";
const AES_256_GCM: &[u8] = b"\x06\x09\x60\x86\x48\x01\x65\x03\x04\x01\x2e";
const KEK_RECIPIENT: &[u8] =
    b"\x02\x01\x04\x30\x04\x04\x02pu\x30\x0b\x06\x09\x60\x86\x48\x01\x65\x03\x04\x01\x2d";
const VERSION: &[u8] = b"\x02\x01\x00";
const TAG_LENGTH: &[u8] = b"\x02\x01\x10";

fn field(tag: u8, parts: &[&[u8]]) -> Vec<u8> {
    let length: usize = parts.iter().map(|p| p.len()).sum();
    let mut der = Vec::with_capacity(length + 6);
    der.push(tag);
    if length < 128 {
        der.push(length as u8);
    } else {
        let bytes = length.to_be_bytes();
        let size = length.ilog2() as usize / 8 + 1;
        der.push(0x80 | size as u8);
        der.extend_from_slice(&bytes[bytes.len() - size..]);
    }
    for part in parts {
        der.extend_from_slice(part);
    }
    der
}

struct Der<'a>(&'a [u8]);
impl<'a> Der<'a> {
    fn exact(&mut self, expected: &[u8]) -> Option<()> {
        self.0 = self.0.strip_prefix(expected)?;
        Some(())
    }
    fn take(&mut self, tag: u8) -> Option<Der<'a>> {
        self.exact(&[tag])?;
        let (&first, rest) = self.0.split_first()?;
        let (size, rest) = if first < 128 {
            (first as usize, rest)
        } else {
            let n = (first & 127) as usize;
            if !(1..=4).contains(&n) || *rest.first()? == 0 {
                return None;
            }
            let (bytes, rest) = rest.split_at_checked(n)?;
            let len = bytes.iter().fold(0usize, |x, b| (x << 8) | usize::from(*b));
            if len < 128 {
                return None;
            }
            (len, rest)
        };
        let (value, rest) = rest.split_at_checked(size)?;
        self.0 = rest;
        Some(Der(value))
    }
    fn last(&mut self, tag: u8) -> Option<Der<'a>> {
        let item = self.take(tag)?;
        self.0.is_empty().then_some(item)
    }
}
struct Envelope<'a> {
    wrapped: &'a [u8],
    nonce: &'a [u8],
    text: &'a [u8],
    tag: &'a [u8],
}
impl<'a> Envelope<'a> {
    fn encode(&self) -> Vec<u8> {
        let recipient = field(0xa2, &[KEK_RECIPIENT, &field(4, &[self.wrapped])]);
        let params = field(0x30, &[&field(4, &[self.nonce]), TAG_LENGTH]);
        let algorithm = field(0x30, &[AES_256_GCM, &params]);
        let content = field(0x30, &[DATA, &algorithm, &field(0x80, &[self.text])]);
        let body = field(
            0x30,
            &[
                VERSION,
                &field(0x31, &[&recipient]),
                &content,
                &field(4, &[self.tag]),
            ],
        );
        field(0x30, &[AUTH_ENVELOPED, &field(0xa0, &[&body])])
    }
    fn parse(bytes: &'a [u8]) -> Option<Self> {
        let mut info = Der(bytes).last(0x30)?;
        info.exact(AUTH_ENVELOPED)?;
        let mut body = info.last(0xa0)?.last(0x30)?;
        body.exact(VERSION)?;
        let mut recipient = body.take(0x31)?.last(0xa2)?;
        recipient.exact(KEK_RECIPIENT)?;
        let wrapped = recipient.last(4)?.0;
        let mut content = body.take(0x30)?;
        content.exact(DATA)?;
        let mut alg = content.take(0x30)?;
        alg.exact(AES_256_GCM)?;
        let mut params = alg.last(0x30)?;
        let nonce = params.take(4)?.0;
        let tag = body.last(4)?.0;
        let text = content.last(0x80)?.0;
        (params.0 == TAG_LENGTH && wrapped.len() == 40 && nonce.len() == 12 && tag.len() == 16)
            .then_some(Self {
                wrapped,
                nonce,
                text,
                tag,
            })
    }
}

pub(super) fn encrypt(plain: &[u8]) -> Result<(Vec<u8>, String)> {
    let mut key = [0; 32];
    let mut content_key = [0; 32];
    let mut nonce = [0; 12];
    rand_bytes(&mut key)?;
    rand_bytes(&mut content_key)?;
    rand_bytes(&mut nonce)?;
    let mut wrapped = [0; 40];
    let wrapping = AesKey::new_encrypt(&key)
        .ok()
        .context("Prepare archive key")?;
    ensure!(
        wrap_key(&wrapping, None, &mut wrapped, &content_key).ok() == Some(40),
        "Cannot wrap content key"
    );
    let mut tag = [0; 16];
    let text = encrypt_aead(
        Cipher::aes_256_gcm(),
        &content_key,
        Some(&nonce),
        &[],
        plain,
        &mut tag,
    )?;
    let bytes = Envelope {
        wrapped: &wrapped,
        nonce: &nonce,
        text: &text,
        tag: &tag,
    }
    .encode();
    Ok((bytes, key.iter().map(|b| format!("{b:02x}")).collect()))
}

pub(super) fn decrypt(file: &[u8], hex: &str) -> Result<Vec<u8>> {
    ensure!(
        hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit()),
        "Invalid archive key format"
    );
    let mut key = [0; 32];
    for (i, b) in key.iter_mut().enumerate() {
        *b = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16)?;
    }
    let env = Envelope::parse(file).context("Invalid archive envelope")?;
    let wrapping = AesKey::new_decrypt(&key)
        .ok()
        .context("Prepare archive key")?;
    let mut content_key = [0; 32];
    ensure!(
        unwrap_key(&wrapping, None, &mut content_key, env.wrapped).ok() == Some(32),
        "Invalid archive key"
    );
    Ok(decrypt_aead(
        Cipher::aes_256_gcm(),
        &content_key,
        Some(env.nonce),
        &[],
        env.text,
        env.tag,
    )?)
}
