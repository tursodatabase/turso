//! The decoder of a sorted chunk. It does no IO.
//!
//! A chunk is a sequence of records in a file. Each record is a varint with
//! the size of the payload, and then the payload. [`ChunkDecoder`] has the
//! rules of the read path: where a record ends, when the chunk ends, and how
//! many bytes it keeps in memory. It does not know about files or
//! completions. Its caller reads the chunk and gives the bytes to the
//! decoder:
//!
//! Call `next_record` until it returns `None`. When the call returns
//! [`Decode::NeedData`], read the bytes of the request, give them to `feed`,
//! and make the same call again.
//!
//! The caller can also answer `read_request` before the decoder asks, to
//! start the reads of many chunks together.

use crate::alloc::vec;
use crate::alloc::*;
use crate::io::{Decode, ReadRequest};
use crate::storage::sqlite3_ondisk::read_varint_partial;
use crate::types::ImmutableRecord;
use crate::{turso_assert_eq, LimboError, Result};
use turso_macros::spec;

pub(super) struct ChunkDecoder {
    /// Offset of the first byte of the chunk in the file.
    start_offset: u64,
    /// Size of the chunk in the file, in bytes.
    chunk_size: usize,
    /// The bytes of the chunk that are not parsed. Its length is the limit
    /// of these bytes and does not change after the first feed. The bytes
    /// are in `buffer[..buffer_len]`.
    buffer: Vec<u8>,
    buffer_len: usize,
    /// Number of bytes of the chunk that the decoder got through `feed`.
    bytes_fed: usize,
    /// The parsed records that `next_record` did not return, last one first.
    records: Vec<ImmutableRecord>,
}

impl ChunkDecoder {
    /// `buffer_size` must be large enough for the largest record of the
    /// chunk and its size varint.
    pub(super) fn new(start_offset: u64, chunk_size: usize, buffer_size: usize) -> Result<Self> {
        Ok(Self {
            start_offset,
            chunk_size,
            buffer: try_vec![0; buffer_size]?,
            buffer_len: 0,
            bytes_fed: 0,
            records: vec![],
        })
    }

    pub(super) fn start_offset(&self) -> u64 {
        self.start_offset
    }

    pub(super) fn chunk_size(&self) -> usize {
        self.chunk_size
    }

    #[cfg(test)]
    pub(super) fn buffer_size(&self) -> usize {
        self.buffer.len()
    }

    /// Grows the buffer to `size` bytes, but never past the size of the
    /// chunk. Must be called before the first feed.
    pub(super) fn grow_buffer(&mut self, size: usize) -> Result<()> {
        turso_assert_eq!(self.bytes_fed, 0);
        let size = size.min(self.chunk_size);
        if size > self.buffer.len() {
            let additional = size - self.buffer.len();
            self.buffer.try_reserve_exact(additional)?;
            self.buffer.resize(size, 0);
        }
        Ok(())
    }

    /// The next bytes of the chunk that fit in the buffer. Returns `None`
    /// when the buffer is full or the decoder has all bytes of the chunk.
    #[spec(ensures: |out| out.is_none_or(|request| {
        request.offset == self.start_offset + self.bytes_fed as u64
            && request.len > 0
            && request.len <= self.chunk_size - self.bytes_fed
    }))]
    pub(super) fn read_request(&self) -> Option<ReadRequest> {
        let free_buffer_space = self.buffer.len() - self.buffer_len;
        let remaining_chunk_bytes = self.chunk_size - self.bytes_fed;
        let len = free_buffer_space.min(remaining_chunk_bytes);
        (len > 0).then_some(ReadRequest {
            offset: self.start_offset + self.bytes_fed as u64,
            len,
        })
    }

    /// Gives the decoder the bytes that a read of the current
    /// [`ReadRequest`] returned. `bytes` starts at the offset of the request
    /// and is not longer than the request. It can be shorter.
    ///
    /// An empty `bytes` is an error: the file is shorter than the chunk.
    #[spec(requires: bytes.len() <= self.read_request().map_or(0, |request| request.len))]
    pub(super) fn feed(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.is_empty() {
            return Err(LimboError::Corrupt(format!(
                "Expected to read more bytes of a sorted chunk but read 0 bytes at offset {}",
                self.start_offset + self.bytes_fed as u64
            )));
        }
        self.buffer[self.buffer_len..self.buffer_len + bytes.len()].copy_from_slice(bytes);
        self.buffer_len += bytes.len();
        self.bytes_fed += bytes.len();
        Ok(())
    }

    /// Returns the next record of the chunk, or `None` after the last one.
    pub(super) fn next_record(&mut self) -> Result<Decode<Option<ImmutableRecord>>> {
        if self.records.is_empty() {
            self.parse_buffer()?;
        }
        if let Some(record) = self.records.pop() {
            return Ok(Decode::Done(Some(record)));
        }
        if let Some(request) = self.read_request() {
            return Ok(Decode::NeedData(request));
        }
        if self.bytes_fed < self.chunk_size {
            crate::bail_corrupt_error!("Sorted chunk record is larger than the read buffer");
        }
        if self.buffer_len > 0 {
            crate::bail_corrupt_error!("Incomplete record");
        }
        Ok(Decode::Done(None))
    }

    /// Moves each complete record of the buffer into `records`. The bytes of
    /// an incomplete record at the end stay in the buffer, at its start.
    fn parse_buffer(&mut self) -> Result<()> {
        let mut offset = 0;
        while offset < self.buffer_len {
            let unparsed = &self.buffer[offset..self.buffer_len];
            let Some((record_size, varint_size)) = read_varint_partial(unparsed)? else {
                break;
            };
            // A size that does not fit in usize is larger than each buffer.
            let record_size = usize::try_from(record_size).unwrap_or(usize::MAX);
            if record_size > unparsed.len() - varint_size {
                break;
            }
            let mut record = ImmutableRecord::new(record_size)?;
            record.start_serialization(&unparsed[varint_size..varint_size + record_size])?;
            self.records.try_push(record)?;
            offset += varint_size + record_size;
        }
        self.buffer.copy_within(offset..self.buffer_len, 0);
        self.buffer_len -= offset;
        self.records.reverse();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::sqlite3_ondisk::{varint_len, write_varint};
    use quickcheck_macros::quickcheck;
    // The test data uses the global allocator, as quickcheck does.
    use std::vec;
    use std::vec::Vec;

    /// Offset of the test chunks in their file.
    const START_OFFSET: u64 = 1000;

    /// Makes the payload of each record from its size and writes the chunk.
    fn write_chunk(sizes: &[u16]) -> (Vec<Vec<u8>>, Vec<u8>) {
        let mut payloads = Vec::new();
        let mut chunk = Vec::new();
        for (i, size) in sizes.iter().enumerate() {
            let payload = vec![i as u8; *size as usize];
            let mut varint = [0; 9];
            let varint_size = write_varint(&mut varint, payload.len() as u64);
            chunk.extend_from_slice(&varint[..varint_size]);
            chunk.extend_from_slice(&payload);
            payloads.push(payload);
        }
        (payloads, chunk)
    }

    /// The smallest buffer that the sorter gives to the decoder of a chunk.
    fn min_buffer_size(sizes: &[u16]) -> usize {
        sizes.iter().copied().max().unwrap_or(0) as usize + 9
    }

    /// Decodes `chunk`. Answers each request with at most `feed_size()`
    /// bytes, and checks that the request continues the chunk, stays in it
    /// and fits in the buffer.
    fn decode(
        chunk: &[u8],
        chunk_size: usize,
        buffer_size: usize,
        mut feed_size: impl FnMut() -> usize,
    ) -> Result<Vec<Vec<u8>>> {
        let mut decoder = ChunkDecoder::new(START_OFFSET, chunk_size, buffer_size)?;
        let mut payloads = Vec::new();
        let mut fed = 0;
        loop {
            match decoder.next_record()? {
                Decode::Done(Some(record)) => payloads.push(record.get_payload().to_vec()),
                Decode::Done(None) => {
                    assert!(matches!(decoder.next_record()?, Decode::Done(None)));
                    return Ok(payloads);
                }
                Decode::NeedData(request) => {
                    assert_eq!(request.offset, START_OFFSET + fed as u64);
                    assert!(request.len > 0, "request for no bytes");
                    assert!(
                        fed + request.len <= chunk_size,
                        "request past the chunk end"
                    );
                    assert!(request.len <= buffer_size, "request larger than the buffer");
                    let len = feed_size().min(request.len).min(chunk.len() - fed);
                    decoder.feed(&chunk[fed..fed + len])?;
                    fed += len;
                }
            }
        }
    }

    /// Gives the feed sizes of a decode from generated numbers. A decode
    /// that needs more sizes than `sizes` has uses them again.
    fn feed_sizes(sizes: Vec<u8>) -> impl FnMut() -> usize {
        let mut sizes = sizes.into_iter().cycle();
        move || sizes.next().map_or(1, |size| size as usize + 1)
    }

    #[quickcheck]
    fn prop_decode_does_not_depend_on_read_sizes(
        sizes: Vec<u16>,
        extra_buffer: u16,
        feeds: Vec<u8>,
    ) -> bool {
        let (payloads, chunk) = write_chunk(&sizes);
        let buffer_size = min_buffer_size(&sizes) + extra_buffer as usize;
        let whole = decode(&chunk, chunk.len(), buffer_size, || usize::MAX).unwrap();
        let split = decode(&chunk, chunk.len(), buffer_size, feed_sizes(feeds)).unwrap();
        whole == payloads && split == payloads
    }

    #[quickcheck]
    fn prop_cut_chunk_is_an_error(sizes: Vec<u16>, cut: usize, feeds: Vec<u8>) -> bool {
        let (_, chunk) = write_chunk(&sizes);
        if chunk.is_empty() {
            return true;
        }
        let buffer_size = min_buffer_size(&sizes);

        // The file is shorter than the chunk: a read returns no bytes.
        let cut = cut % chunk.len();
        let short_file = decode(&chunk[..cut], chunk.len(), buffer_size, feed_sizes(feeds));
        if !matches!(short_file, Err(LimboError::Corrupt(_))) {
            return false;
        }

        // The chunk ends in a record. A cut at the end of a record gives a
        // chunk that is complete.
        let mut record_ends = vec![0];
        for size in &sizes {
            let size = *size as usize;
            record_ends.push(record_ends.last().unwrap() + varint_len(size as u64) + size);
        }
        let short_chunk = decode(&chunk[..cut], cut, buffer_size, || usize::MAX);
        match record_ends.iter().position(|end| *end == cut) {
            Some(records) => short_chunk.is_ok_and(|payloads| payloads.len() == records),
            None => matches!(short_chunk, Err(LimboError::Corrupt(_))),
        }
    }

    #[test]
    fn record_larger_than_the_buffer_is_an_error() {
        let (_, chunk) = write_chunk(&[10, 200, 10]);
        let result = decode(&chunk, chunk.len(), 100, || usize::MAX);
        assert!(matches!(result, Err(LimboError::Corrupt(_))));
    }

    #[test]
    fn buffer_grows_to_the_chunk_size_at_most() {
        let mut decoder = ChunkDecoder::new(START_OFFSET, 500, 100).unwrap();
        decoder.grow_buffer(50).unwrap();
        assert_eq!(decoder.buffer_size(), 100);
        decoder.grow_buffer(300).unwrap();
        assert_eq!(decoder.buffer_size(), 300);
        decoder.grow_buffer(1000).unwrap();
        assert_eq!(decoder.buffer_size(), 500);
        assert_eq!(
            decoder.read_request(),
            Some(ReadRequest {
                offset: START_OFFSET,
                len: 500
            })
        );
    }
}
