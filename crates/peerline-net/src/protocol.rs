use peerline_core::{Compression, HumanName, TransferDescriptor};
use peerline_crypto::{
    ChunkAead, ClientHello, ClientKem, EncryptedChunk, ServerHello, Transcript, aead::AEAD_TAG_LEN,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

// Version 5 enables cut-through streaming archives, prefix-verified resume,
// and full-duplex single-stream libp2p transfers.
pub(crate) const PROTOCOL_VERSION: u16 = 5;
pub(crate) const MAX_FRAME: usize = 64 * 1024 * 1024;
pub(crate) const SECURE_AAD: &[u8] = b"peerline:secure-frame:v1";
#[cfg(feature = "desktop")]
pub(crate) const LIBP2P_TRANSFER_PROTOCOL: &str = "/peerline/transfer/1";
#[cfg(feature = "desktop")]
pub(crate) const LIBP2P_TRANSFER_STREAM_PROTOCOL: &str = "/peerline/transfer-stream/5";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum WireFrame {
    ClientIntro {
        version: u16,
        name: Option<HumanName>,
        descriptor: TransferDescriptor,
        opaque_request: Vec<u8>,
        client_hello: ClientHello,
    },
    ServerIntro {
        version: u16,
        resume_offset: u64,
        resume_blake3: Option<[u8; 32]>,
        opaque_response: Vec<u8>,
        server_hello: ServerHello,
    },
    ClientFinish {
        opaque_finalization: Vec<u8>,
        client_kem: ClientKem,
    },
    Secure(EncryptedChunk),
    Ack,
    Error {
        message: String,
    },
    // Local decoding result, never a wire message. Keep the intro's variant
    // tag and version prefix stable even when a future version changes its body.
    #[serde(skip)]
    UnsupportedIntro {
        version: u16,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum SecureFrame {
    Header {
        compression: Compression,
        reset_resume: bool,
    },
    ArchiveChunk {
        bytes: Vec<u8>,
    },
    Done {
        archive_bytes: u64,
        archive_blake3: [u8; 32],
    },
    CompleteAck,
}

pub(crate) async fn write_secure<W: AsyncWrite + Unpin>(
    writer: &mut W,
    aead: &mut ChunkAead,
    sequence: &mut u64,
    frame: &SecureFrame,
) -> anyhow::Result<()> {
    let framed = encrypt_secure_framed(aead, sequence, frame)?;
    writer.write_all(&framed).await?;
    writer.flush().await?;
    Ok(())
}

pub(crate) fn encrypt_secure(
    aead: &mut ChunkAead,
    sequence: &mut u64,
    frame: &SecureFrame,
) -> anyhow::Result<EncryptedChunk> {
    let payload = postcard::to_allocvec(frame)?;
    let encrypted = aead.encrypt(*sequence, SECURE_AAD, &payload)?;
    *sequence += 1;
    Ok(encrypted)
}

/// Encode `[4B big-endian wire len | WireFrame::Secure(EncryptedChunk)]` in a single buffer,
/// encrypting `ArchiveChunk` payloads in-place with zero intermediate `Vec` copies.
pub(crate) fn encrypt_secure_framed(
    aead: &mut ChunkAead,
    sequence: &mut u64,
    frame: &SecureFrame,
) -> anyhow::Result<Vec<u8>> {
    let mut buffer = Vec::new();
    append_encrypted_secure_framed(&mut buffer, aead, sequence, frame)?;
    Ok(buffer)
}

/// Encode `WireFrame::Secure(EncryptedChunk)` without the 4-byte stream length prefix
/// (used by message-framed transports such as WebSockets).
#[cfg(any(test, feature = "desktop"))]
pub(crate) fn encrypt_secure_wire_payload(
    aead: &mut ChunkAead,
    sequence: &mut u64,
    frame: &SecureFrame,
) -> anyhow::Result<Vec<u8>> {
    let seq = *sequence;
    match frame {
        SecureFrame::ArchiveChunk { bytes } => {
            let mut bytes_len_varint = [0u8; 10];
            let bytes_len_vlen = encode_u64_varint(bytes.len() as u64, &mut bytes_len_varint);
            let plaintext_len = 1 + bytes_len_vlen + bytes.len();
            let ciphertext_len = plaintext_len + AEAD_TAG_LEN;

            let mut seq_varint = [0u8; 10];
            let seq_vlen = encode_u64_varint(seq, &mut seq_varint);
            let mut ct_len_varint = [0u8; 10];
            let ct_vlen = encode_u64_varint(ciphertext_len as u64, &mut ct_len_varint);

            let wire_payload_len = 1 + seq_vlen + ct_vlen + ciphertext_len;
            let mut buf = Vec::with_capacity(wire_payload_len);
            buf.push(0x03); // WireFrame::Secure
            buf.extend_from_slice(&seq_varint[..seq_vlen]);
            buf.extend_from_slice(&ct_len_varint[..ct_vlen]);
            let payload_offset = buf.len();
            buf.push(0x01); // SecureFrame::ArchiveChunk
            buf.extend_from_slice(&bytes_len_varint[..bytes_len_vlen]);
            buf.extend_from_slice(bytes);
            aead.encrypt_in_place(seq, SECURE_AAD, &mut buf, payload_offset)?;
            *sequence += 1;
            Ok(buf)
        }
        _ => {
            let encrypted = encrypt_secure(aead, sequence, frame)?;
            encode_wire(&WireFrame::Secure(encrypted))
        }
    }
}

/// Append `[4B big-endian wire len | WireFrame::Secure(EncryptedChunk)]` onto `out`,
/// allowing multiple frames (such as `ClientFinish + Header + Chunk #0`) to be coalesced
/// into one contiguous write syscall.
pub(crate) fn append_encrypted_secure_framed(
    out: &mut Vec<u8>,
    aead: &mut ChunkAead,
    sequence: &mut u64,
    frame: &SecureFrame,
) -> anyhow::Result<()> {
    let seq = *sequence;
    match frame {
        SecureFrame::ArchiveChunk { bytes } => {
            let mut bytes_len_varint = [0u8; 10];
            let bytes_len_vlen = encode_u64_varint(bytes.len() as u64, &mut bytes_len_varint);
            let plaintext_len = 1 + bytes_len_vlen + bytes.len();
            let ciphertext_len = plaintext_len + AEAD_TAG_LEN;

            let mut seq_varint = [0u8; 10];
            let seq_vlen = encode_u64_varint(seq, &mut seq_varint);
            let mut ct_len_varint = [0u8; 10];
            let ct_vlen = encode_u64_varint(ciphertext_len as u64, &mut ct_len_varint);

            let wire_payload_len = 1 + seq_vlen + ct_vlen + ciphertext_len;
            anyhow::ensure!(wire_payload_len <= MAX_FRAME, "wire frame exceeds max size");
            out.reserve(4 + wire_payload_len);
            out.extend_from_slice(&(wire_payload_len as u32).to_be_bytes());
            out.push(0x03); // WireFrame::Secure
            out.extend_from_slice(&seq_varint[..seq_vlen]);
            out.extend_from_slice(&ct_len_varint[..ct_vlen]);
            let payload_offset = out.len();
            out.push(0x01); // SecureFrame::ArchiveChunk
            out.extend_from_slice(&bytes_len_varint[..bytes_len_vlen]);
            out.extend_from_slice(bytes);
            aead.encrypt_in_place(seq, SECURE_AAD, out, payload_offset)?;
            *sequence += 1;
            Ok(())
        }
        _ => {
            let encrypted = encrypt_secure(aead, sequence, frame)?;
            append_wire_framed(out, &WireFrame::Secure(encrypted))
        }
    }
}

pub(crate) fn decrypt_secure(
    aead: &mut ChunkAead,
    expected_sequence: &mut u64,
    mut encrypted: EncryptedChunk,
) -> anyhow::Result<SecureFrame> {
    if encrypted.sequence != *expected_sequence {
        anyhow::bail!("secure frame sequence mismatch");
    }
    *expected_sequence += 1;
    aead.decrypt_in_place(encrypted.sequence, SECURE_AAD, &mut encrypted.ciphertext)?;
    // Fast-path zero-alloc extraction for `SecureFrame::ArchiveChunk` (variant 1).
    if encrypted.ciphertext.first() == Some(&0x01) {
        let (len, rest) = postcard::take_from_bytes::<usize>(&encrypted.ciphertext[1..])?;
        if rest.len() == len {
            let header_len = encrypted.ciphertext.len() - len;
            encrypted.ciphertext.drain(..header_len);
            return Ok(SecureFrame::ArchiveChunk {
                bytes: encrypted.ciphertext,
            });
        }
    }
    Ok(postcard::from_bytes(&encrypted.ciphertext)?)
}

pub(crate) fn append_wire_framed(out: &mut Vec<u8>, frame: &WireFrame) -> anyhow::Result<()> {
    let payload = encode_wire(frame)?;
    anyhow::ensure!(payload.len() <= MAX_FRAME, "wire frame exceeds max size");
    out.reserve(4 + payload.len());
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(&payload);
    Ok(())
}

pub(crate) fn encode_wire_framed(frame: &WireFrame) -> anyhow::Result<Vec<u8>> {
    let mut out = Vec::new();
    append_wire_framed(&mut out, frame)?;
    Ok(out)
}

pub(crate) async fn write_wire<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &WireFrame,
) -> anyhow::Result<()> {
    let framed = encode_wire_framed(frame)?;
    writer.write_all(&framed).await?;
    writer.flush().await?;
    Ok(())
}

pub(crate) async fn read_wire_raw<R: AsyncRead + Unpin>(reader: &mut R) -> anyhow::Result<Vec<u8>> {
    let mut len = [0u8; 4];
    reader.read_exact(&mut len).await?;
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_FRAME {
        anyhow::bail!("wire frame exceeds max size");
    }
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await?;
    Ok(payload)
}

pub(crate) async fn read_wire<R: AsyncRead + Unpin>(reader: &mut R) -> anyhow::Result<WireFrame> {
    let payload = read_wire_raw(reader).await?;
    decode_wire_owned(payload)
}

pub(crate) fn encode_wire(frame: &WireFrame) -> anyhow::Result<Vec<u8>> {
    Ok(postcard::to_allocvec(frame)?)
}

pub(crate) fn decode_wire(payload: &[u8]) -> anyhow::Result<WireFrame> {
    anyhow::ensure!(payload.len() <= MAX_FRAME, "wire frame exceeds max size");
    let (tag, rest) = postcard::take_from_bytes::<u32>(payload)?;
    if matches!(tag, 0 | 1) {
        let (version, _) = postcard::take_from_bytes::<u16>(rest)?;
        if version != PROTOCOL_VERSION {
            return Ok(WireFrame::UnsupportedIntro { version });
        }
    }
    Ok(postcard::from_bytes(payload)?)
}

/// Zero-copy decode when `payload` is an owned buffer and contains `WireFrame::Secure`.
pub(crate) fn decode_wire_owned(mut payload: Vec<u8>) -> anyhow::Result<WireFrame> {
    anyhow::ensure!(payload.len() <= MAX_FRAME, "wire frame exceeds max size");
    if payload.first() == Some(&0x03) {
        let (sequence, after_seq) = postcard::take_from_bytes::<u64>(&payload[1..])?;
        let (ct_len, rest) = postcard::take_from_bytes::<usize>(after_seq)?;
        if rest.len() == ct_len {
            let header_len = payload.len() - ct_len;
            payload.drain(..header_len);
            return Ok(WireFrame::Secure(EncryptedChunk {
                sequence,
                ciphertext: payload,
            }));
        }
    }
    decode_wire(&payload)
}

fn encode_u64_varint(mut value: u64, out: &mut [u8; 10]) -> usize {
    let mut i = 0;
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out[i] = byte;
        i += 1;
        if value == 0 {
            break;
        }
    }
    i
}

pub(crate) fn version_mismatch_message(version: u16) -> String {
    format!(
        "incompatible peerline protocol version {version}; expected {PROTOCOL_VERSION}; \
         upgrade the installation using the older protocol; automatic downgrade is disabled"
    )
}

pub(crate) fn direct_transcript(name: Option<&HumanName>) -> Transcript {
    direct_transcript_for_route(name, "direct-tcp")
}

pub(crate) fn direct_transcript_for_route(
    name: Option<&HumanName>,
    route_label: &str,
) -> Transcript {
    let transcript = Transcript::new("peerline:direct:v1")
        .append("version", PROTOCOL_VERSION.to_be_bytes())
        .append("route", route_label.as_bytes());
    match name {
        Some(name) => transcript.append("name", name.as_str().as_bytes()),
        None => transcript.append("name", b"direct-ip"),
    }
}

#[cfg(feature = "desktop")]
pub(crate) fn libp2p_transcript(
    name: &HumanName,
    lookup_key: &peerline_core::LookupKey,
    receiver_peer_id: &str,
    route_label: &str,
) -> Transcript {
    Transcript::new("peerline:libp2p:v1")
        .append("version", PROTOCOL_VERSION.to_be_bytes())
        .append("route", route_label.as_bytes())
        .append("name", name.as_str().as_bytes())
        .append("lookup-key", lookup_key.bytes())
        .append("receiver-peer-id", receiver_peer_id.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use peerline_core::Compression;

    #[test]
    fn incompatible_intro_is_identified_before_decoding_its_body() {
        for tag in [0, 1] {
            for version in [0, 3, 4, 6, u16::MAX] {
                let mut payload = vec![tag];
                payload.extend(postcard::to_allocvec(&version).unwrap());
                payload.extend([0xff; 16]); // Not a valid current handshake body.
                assert!(matches!(
                    decode_wire(&payload).unwrap(),
                    WireFrame::UnsupportedIntro { version: found } if found == version
                ));
            }
        }
        for payload in [
            vec![],
            vec![0],
            vec![1, 0x80],
            vec![0, 5],
            vec![1, 5],
            vec![6],
        ] {
            assert!(decode_wire(&payload).is_err());
        }
    }

    #[test]
    fn local_version_result_does_not_change_wire_error_format() {
        assert!(encode_wire(&WireFrame::UnsupportedIntro { version: 4 }).is_err());
        let client = WireFrame::ClientIntro {
            version: PROTOCOL_VERSION,
            name: None,
            descriptor: TransferDescriptor {
                source_id: peerline_core::NodeId::random(),
                resource_id: peerline_core::ResourceId::from_bytes([0; 32]),
                archive_bytes: Some(0),
                raw_archive_bytes: 0,
                logical_bytes: 0,
                files: 0,
                compression: Compression::None,
            },
            opaque_request: vec![],
            client_hello: ClientHello {
                x25519_public: [0; 32],
            },
        };
        let server = WireFrame::ServerIntro {
            version: PROTOCOL_VERSION,
            resume_offset: 0,
            resume_blake3: None,
            opaque_response: vec![],
            server_hello: ServerHello {
                x25519_public: [0; 32],
                ml_kem_public: vec![],
            },
        };
        assert_eq!(&encode_wire(&client).unwrap()[..2], &[0, 5]);
        assert_eq!(&encode_wire(&server).unwrap()[..2], &[1, 5]);
        assert_eq!(encode_wire(&WireFrame::Ack).unwrap(), [4]);
        let error = WireFrame::Error {
            message: "x".into(),
        };
        // These tags and the Error string are also understood by older peers.
        assert_eq!(encode_wire(&error).unwrap(), [5, 1, b'x']);
        assert!(matches!(
            decode_wire(&[5, 1, b'x']).unwrap(),
            WireFrame::Error { .. }
        ));
    }

    #[test]
    fn in_place_framed_secure_encoding_matches_postcard_wire_format() {
        let mut sender_fast = ChunkAead::new([11u8; 32], *b"pl01");
        let mut sender_ref = ChunkAead::new([11u8; 32], *b"pl01");
        let mut receiver = ChunkAead::new([11u8; 32], *b"pl01");
        let mut seq_fast = 0;
        let mut seq_ref = 0;
        let mut expected_seq = 0;

        for size in [0usize, 1, 127, 128, 16_384, 65_536] {
            let data = (0..size).map(|i| (i % 251) as u8).collect::<Vec<_>>();
            let frame = SecureFrame::ArchiveChunk {
                bytes: data.clone(),
            };
            let fast = encrypt_secure_framed(&mut sender_fast, &mut seq_fast, &frame).unwrap();
            let encrypted_ref = encrypt_secure(&mut sender_ref, &mut seq_ref, &frame).unwrap();
            let reference = encode_wire_framed(&WireFrame::Secure(encrypted_ref)).unwrap();
            assert_eq!(fast, reference, "mismatch at chunk size {size}");

            let WireFrame::Secure(decoded_chunk) = decode_wire_owned(fast[4..].to_vec()).unwrap()
            else {
                panic!("expected secure wire frame");
            };
            let decoded = decrypt_secure(&mut receiver, &mut expected_seq, decoded_chunk).unwrap();
            assert!(matches!(decoded, SecureFrame::ArchiveChunk { bytes } if bytes == data));
        }
    }

    #[test]
    fn secure_frames_use_ratcheted_message_keys() {
        let mut sender = ChunkAead::new([7u8; 32], *b"pl01");
        let mut receiver = ChunkAead::new([7u8; 32], *b"pl01");
        let mut sequence = 0;
        let mut expected_sequence = 0;

        let first = encrypt_secure(
            &mut sender,
            &mut sequence,
            &SecureFrame::Header {
                compression: Compression::None,
                reset_resume: false,
            },
        )
        .unwrap();
        let second = encrypt_secure(
            &mut sender,
            &mut sequence,
            &SecureFrame::ArchiveChunk {
                bytes: b"hello".to_vec(),
            },
        )
        .unwrap();

        assert!(matches!(
            decrypt_secure(&mut receiver, &mut expected_sequence, first.clone()).unwrap(),
            SecureFrame::Header {
                compression: Compression::None,
                reset_resume: false,
            }
        ));
        assert!(matches!(
            decrypt_secure(&mut receiver, &mut expected_sequence, second).unwrap(),
            SecureFrame::ArchiveChunk { bytes } if bytes == b"hello"
        ));

        let mut replay_sequence = 0;
        assert!(decrypt_secure(&mut receiver, &mut replay_sequence, first).is_err());
    }
}
