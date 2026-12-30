//! Ports of the functions of `src/backend/libpq/pqformat.c` that the binary
//! input functions (`*recv`) call.
//!
//! The argument of a `recv` function is PostgreSQL's `StringInfo` with the
//! bytes of one value of the wire protocol, in network byte order. Here it
//! is the blob of those bytes. A port of a type with one field reads from
//! the start of the blob with [pq_getmsgbyte], [pq_copymsgbytes] or
//! [pq_getmsgtext]. A port of a type with several fields reads them in turn
//! through a [Message].
//! The caller tests that the port read all the bytes, as in PostgreSQL.

use turso_core::Result;

use crate::functions::error::{ereport, ERRCODE_PROTOCOL_VIOLATION};
use crate::functions::varlena::pg_verify_mbstr;

/// `pq_getmsgbyte`: the first byte of the message.
pub(super) fn pq_getmsgbyte(msg: &[u8]) -> Result<u8> {
    msg.first()
        .copied()
        .ok_or_else(|| ereport(ERRCODE_PROTOCOL_VIOLATION, "no data left in message"))
}

/// `pq_copymsgbytes`: the first `N` bytes of the message.
pub(super) fn pq_copymsgbytes<const N: usize>(msg: &[u8]) -> Result<[u8; N]> {
    msg.first_chunk::<N>().copied().ok_or_else(|| {
        ereport(
            ERRCODE_PROTOCOL_VIOLATION,
            "insufficient data left in message",
        )
    })
}

/// `pq_getmsgtext`: the text that the rest of a message is.
// FIXME(pg-encoding): PostgreSQL converts the bytes from the encoding of
// the client to the encoding of the database. tursopg has UTF8 for both, so
// this only checks the bytes. A conversion when `client_encoding` is not
// UTF8 replaces this.
pub(super) fn pq_getmsgtext(msg: &[u8]) -> Result<&str> {
    pg_verify_mbstr(msg)
}

/// The `StringInfo` argument of a binary input function: the bytes of one
/// value in the form of the wire protocol that are not read yet.
pub(super) struct Message<'a> {
    data: &'a [u8],
}

impl<'a> Message<'a> {
    pub(super) fn new(data: &'a [u8]) -> Self {
        Self { data }
    }

    /// The count of bytes that are not read yet. It is `buf->len` while no
    /// byte is read.
    pub(super) fn remaining(&self) -> usize {
        self.data.len()
    }

    /// `pq_getmsgbyte`.
    pub(super) fn pq_getmsgbyte(&mut self) -> Result<u8> {
        let Some((&byte, rest)) = self.data.split_first() else {
            return Err(ereport(
                ERRCODE_PROTOCOL_VIOLATION,
                "no data left in message",
            ));
        };
        self.data = rest;
        Ok(byte)
    }

    /// `pq_getmsgint(msg, 2)`: a 16-bit integer in network byte order.
    pub(super) fn pq_getmsgint16(&mut self) -> Result<u16> {
        let bytes = self.pq_getmsgbytes(2)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    /// `pq_getmsgint(msg, 4)`: a 32-bit integer in network byte order.
    pub(super) fn pq_getmsgint32(&mut self) -> Result<u32> {
        let bytes = self.pq_getmsgbytes(4)?;
        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    /// `pq_getmsgbytes` and `pq_copymsgbytes`: the next `datalen` bytes.
    pub(super) fn pq_getmsgbytes(&mut self, datalen: usize) -> Result<&'a [u8]> {
        if datalen > self.data.len() {
            return Err(ereport(
                ERRCODE_PROTOCOL_VIOLATION,
                "insufficient data left in message",
            ));
        }
        let (bytes, rest) = self.data.split_at(datalen);
        self.data = rest;
        Ok(bytes)
    }
}
