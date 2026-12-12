//! The protocol between a decoder that does no IO and the code that reads
//! for it.
//!
//! The decoder has the rules of a format. Its caller has the file. When a
//! call into the decoder returns [`Decode::NeedData`], the caller reads the
//! bytes of the request, gives them to the decoder, and makes the same call
//! again. [`drive_decoder`] is that loop for a decoder that reads a [`File`].

use crate::sync::atomic::{AtomicUsize, Ordering};
use crate::sync::Arc;

use super::{start_in_group, Buffer, Completion, CompletionGroup, File, ReadComplete};
use crate::turso_assert;
use crate::types::{IOCompletions, IOResult};
use crate::{LimboError, Result};

/// A range of a file that a decoder needs. The caller reads the range and
/// gives the bytes to the decoder. A read can return fewer bytes than `len`;
/// the decoder then asks for the remaining bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReadRequest {
    /// Offset of the first byte in the file.
    pub(crate) offset: u64,
    /// Number of bytes. It is not zero and the range ends at or before the
    /// end of the data that the decoder reads.
    pub(crate) len: usize,
}

/// The result of one call into a decoder.
#[derive(Debug)]
pub(crate) enum Decode<T> {
    /// The call is complete.
    Done(T),
    /// The decoder cannot continue without more bytes. Answer the request
    /// and make the same call again.
    NeedData(ReadRequest),
}

/// Runs one call of `decoder` to its end. When the decoder needs bytes,
/// reads them from `file` and gives them to the decoder through `feed`.
///
/// Does not block: when a read is not complete, returns its completion. The
/// read stays in `in_flight_read`, and the next call with the same `call`
/// continues from it.
pub(crate) fn drive_decoder<D, T, E: From<LimboError>>(
    file: &dyn File,
    in_flight_read: &mut Option<InFlightRead>,
    decoder: &mut D,
    feed: impl Fn(&mut D, &[u8]) -> Result<()>,
    mut call: impl FnMut(&mut D) -> std::result::Result<Decode<T>, E>,
) -> std::result::Result<IOResult<T>, E> {
    loop {
        if let Some(read) = in_flight_read.take() {
            // A failed read does not go back into `in_flight_read`, so that
            // the next call issues it again and does not wait on its
            // completion.
            if let Some(err) = read.completion.get_error() {
                return Err(LimboError::from(err).into());
            }
            if !read.completion.succeeded() {
                let completion = read.completion.clone();
                *in_flight_read = Some(read);
                return Ok(IOResult::IO(IOCompletions(completion)));
            }
            feed(decoder, read.bytes())?;
        }

        match call(decoder)? {
            Decode::Done(value) => return Ok(IOResult::Done(value)),
            Decode::NeedData(request) => {
                *in_flight_read = Some(InFlightRead::start(file, request, None)?);
            }
        }
    }
}

/// A read that answers a [`ReadRequest`]. [`drive_decoder`] yields on the
/// completion and gives the bytes to the decoder when the completion
/// succeeded.
pub(crate) struct InFlightRead {
    completion: Completion,
    buf: Arc<Buffer>,
    /// The number of bytes that the read put into `buf`. The callback of
    /// the read sets it, because a completion does not keep the count.
    bytes_read: Arc<AtomicUsize>,
}

impl InFlightRead {
    /// Issues the read of `request` on `file`. The read joins `group`, when
    /// given, before it starts.
    pub(crate) fn start(
        file: &dyn File,
        request: ReadRequest,
        group: Option<&mut CompletionGroup>,
    ) -> Result<Self> {
        let buf = Arc::new(Buffer::new_temporary(request.len));
        let bytes_read = Arc::new(AtomicUsize::new(0));
        let bytes_read_in_callback = bytes_read.clone();
        let callback: Box<ReadComplete> = Box::new(move |res| match res {
            Ok((_, n)) => {
                bytes_read_in_callback.store(n.max(0) as usize, Ordering::Release);
                None
            }
            Err(err) => Some(err),
        });
        let completion = Completion::new_read(buf.clone(), callback);
        let completion = start_in_group(group, completion, |c| file.pread(request.offset, c))?;
        Ok(Self {
            completion,
            buf,
            bytes_read,
        })
    }

    pub(crate) fn completion(&self) -> &Completion {
        &self.completion
    }

    /// The bytes that the read returned. They can be fewer than the bytes of
    /// the request.
    pub(crate) fn bytes(&self) -> &[u8] {
        turso_assert!(self.completion.succeeded(), "the read is not complete");
        &self.buf.as_slice()[..self.bytes_read.load(Ordering::Acquire)]
    }
}
