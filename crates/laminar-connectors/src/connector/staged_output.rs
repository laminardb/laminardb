//! The descriptor of an exactly-once sink that stages its output in the checkpoint.
//!
//! Layout: four bytes that name the connector's format, the format version, the codec (1 = zstd)
//! and the little-endian uncompressed length, followed by the compressed body.

use super::MAX_COORDINATED_COMMIT_PAYLOAD_BYTES;
use crate::error::ConnectorError;

/// Default `epoch.max.bytes`: output one node stages for one checkpoint.
pub(crate) const DEFAULT_EPOCH_MAX_BYTES: usize = 64 * 1024 * 1024;
/// Largest `epoch.max.bytes`.
pub(crate) const MAX_EPOCH_BYTES: usize = 256 * 1024 * 1024;

const CODEC_ZSTD: u8 = 1;
const ZSTD_LEVEL: i32 = 3;
const HEADER_LEN: usize = 4 + 2 + 4;

/// Check an `epoch.max.bytes` option.
pub(crate) fn validate_epoch_max_bytes(bytes: usize) -> Result<(), ConnectorError> {
    if bytes == 0 || bytes > MAX_EPOCH_BYTES {
        return Err(ConnectorError::ConfigurationError(format!(
            "epoch.max.bytes must be in 1..={MAX_EPOCH_BYTES}"
        )));
    }
    Ok(())
}

/// One connector's descriptor format.
pub(crate) struct StagedOutputFormat {
    /// The connector's name in errors.
    pub(crate) connector: &'static str,
    pub(crate) magic: &'static [u8; 4],
    pub(crate) version: u8,
    /// Decompression bound. It is a constant of the format, so a committer never rejects a
    /// descriptor that another participant, configured differently, durably staged.
    pub(crate) max_body_bytes: usize,
}

impl StagedOutputFormat {
    /// Compress `body` into a descriptor.
    pub(crate) fn encode(&self, body: &[u8]) -> Result<Vec<u8>, ConnectorError> {
        let connector = self.connector;
        let raw_len = u32::try_from(body.len()).map_err(|_| {
            ConnectorError::WriteError(format!("staged {connector} epoch exceeds 4 GiB"))
        })?;
        let compressed = zstd::bulk::compress(body, ZSTD_LEVEL).map_err(|error| {
            ConnectorError::Internal(format!("compress {connector} epoch descriptor: {error}"))
        })?;
        let mut descriptor = Vec::with_capacity(HEADER_LEN + compressed.len());
        descriptor.extend_from_slice(self.magic);
        descriptor.push(self.version);
        descriptor.push(CODEC_ZSTD);
        descriptor.extend_from_slice(&raw_len.to_le_bytes());
        descriptor.extend_from_slice(&compressed);
        if descriptor.len() > MAX_COORDINATED_COMMIT_PAYLOAD_BYTES {
            return Err(ConnectorError::WriteError(format!(
                "exactly-once {connector} epoch compresses to {} bytes, above the {} byte \
                 checkpoint descriptor limit; checkpoint more often",
                descriptor.len(),
                MAX_COORDINATED_COMMIT_PAYLOAD_BYTES
            )));
        }
        Ok(descriptor)
    }

    /// The body of a descriptor read back from checkpoint storage.
    pub(crate) fn decode(&self, descriptor: &[u8]) -> Result<Vec<u8>, ConnectorError> {
        let header = descriptor
            .get(..HEADER_LEN)
            .ok_or_else(|| self.invalid("truncated header"))?;
        if header[..4] != *self.magic {
            return Err(self.invalid("bad magic"));
        }
        if header[4] != self.version || header[5] != CODEC_ZSTD {
            return Err(self.invalid("unsupported format version or codec"));
        }
        let raw_len = u32::from_le_bytes([header[6], header[7], header[8], header[9]]) as usize;
        if raw_len > self.max_body_bytes {
            return Err(self.invalid("uncompressed size exceeds the protocol bound"));
        }
        let body = zstd::bulk::decompress(&descriptor[HEADER_LEN..], raw_len)
            .map_err(|_| self.invalid("compressed body does not decode"))?;
        if body.len() != raw_len {
            return Err(self.invalid("uncompressed size mismatch"));
        }
        Ok(body)
    }

    /// The refusal of an epoch over its `epoch.max.bytes`.
    pub(crate) fn epoch_too_large(&self, max_bytes: usize) -> ConnectorError {
        ConnectorError::WriteError(format!(
            "exactly-once {} epoch output exceeds epoch.max.bytes ({max_bytes}); checkpoint more \
             often or raise the bound (output bytes per second x checkpoint interval)",
            self.connector
        ))
    }

    /// Append `text` behind its little-endian `u16` length.
    pub(crate) fn push_text(
        &self,
        body: &mut Vec<u8>,
        field: &str,
        text: &str,
    ) -> Result<(), ConnectorError> {
        let len = u16::try_from(text.len()).map_err(|_| {
            ConnectorError::ConfigurationError(format!(
                "{} {field} name exceeds 65535 bytes",
                self.connector
            ))
        })?;
        body.extend_from_slice(&len.to_le_bytes());
        body.extend_from_slice(text.as_bytes());
        Ok(())
    }

    pub(crate) fn reader<'a>(&'a self, body: &'a [u8]) -> StagedOutputReader<'a> {
        StagedOutputReader {
            format: self,
            body,
            position: 0,
        }
    }

    pub(crate) fn invalid(&self, reason: &str) -> ConnectorError {
        ConnectorError::TransactionError(format!(
            "{} exactly-once descriptor is invalid: {reason}",
            self.connector
        ))
    }
}

/// Reads the fields of a descriptor's body in order.
pub(crate) struct StagedOutputReader<'a> {
    format: &'a StagedOutputFormat,
    body: &'a [u8],
    position: usize,
}

impl<'a> StagedOutputReader<'a> {
    pub(crate) fn remaining(&self) -> &'a [u8] {
        &self.body[self.position..]
    }

    pub(crate) fn take(&mut self, len: usize) -> Result<&'a [u8], ConnectorError> {
        let field = self
            .remaining()
            .get(..len)
            .ok_or_else(|| self.format.invalid("truncated body"))?;
        self.position += len;
        Ok(field)
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N], ConnectorError> {
        let mut array = [0_u8; N];
        array.copy_from_slice(self.take(N)?);
        Ok(array)
    }

    /// Text that [`StagedOutputFormat::push_text`] appended.
    pub(crate) fn text(&mut self, field: &str) -> Result<&'a str, ConnectorError> {
        let len = usize::from(u16::from_le_bytes(self.array()?));
        std::str::from_utf8(self.take(len)?)
            .map_err(|_| self.format.invalid(&format!("{field} is not UTF-8")))
    }

    /// Checks that the whole body was read.
    pub(crate) fn finish(self) -> Result<(), ConnectorError> {
        if self.remaining().is_empty() {
            Ok(())
        } else {
            Err(self.format.invalid("trailing bytes"))
        }
    }
}
