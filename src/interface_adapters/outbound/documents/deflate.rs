use std::{
    io::{Read, Write},
    mem::{MaybeUninit, size_of},
};

use anyhow::{Result, ensure};
use libz_sys::{self as zlib, z_stream};

pub(super) struct Deflater(Box<z_stream>);

impl Deflater {
    const CHUNK_BYTES: usize = 64 * 1024;

    #[expect(
        unsafe_code,
        reason = "zlib initializes the stable boxed stream before Rust reads its callbacks"
    )]
    pub fn new(level: i32, window: i32, memory: i32, strategy: i32) -> Result<Self> {
        let mut stream = Box::new(MaybeUninit::<z_stream>::zeroed());
        let status = unsafe {
            zlib::deflateInit2_(
                stream.as_mut_ptr(),
                level,
                zlib::Z_DEFLATED,
                window,
                memory,
                strategy,
                zlib::zlibVersion(),
                i32::try_from(size_of::<z_stream>())?,
            )
        };
        ensure!(
            status == zlib::Z_OK,
            "Initialize zlib compression ({status})"
        );
        Ok(Self(unsafe { stream.assume_init() }))
    }

    #[expect(
        unsafe_code,
        reason = "the checked input and output buffers remain alive during the synchronous zlib call"
    )]
    pub fn compress(mut self, input: &[u8]) -> Result<Vec<u8>> {
        let stream = &mut *self.0;
        stream.avail_in = input.len().try_into()?;
        stream.next_in = input.as_ptr().cast_mut();
        let bound = unsafe { zlib::deflateBound(stream, stream.avail_in.into()) };
        let mut output = vec![0; usize::try_from(bound)?];
        stream.avail_out = output.len().try_into()?;
        stream.next_out = output.as_mut_ptr();
        let status = unsafe { zlib::deflate(stream, zlib::Z_FINISH) };
        ensure!(
            status == zlib::Z_STREAM_END,
            "Finish zlib compression ({status})"
        );
        output.truncate(usize::try_from(stream.total_out)?);
        Ok(output)
    }

    #[expect(
        unsafe_code,
        reason = "zlib only accesses the live slices whose capacities are supplied with each call"
    )]
    pub fn stream(mut self, input: &mut impl Read, output: &mut impl Write) -> Result<()> {
        let mut read_buffer = vec![0; Self::CHUNK_BYTES];
        let mut write_buffer = vec![0; Self::CHUNK_BYTES];
        let stream = &mut *self.0;
        loop {
            let count = input.read(&mut read_buffer)?;
            let flush = if count == 0 {
                zlib::Z_FINISH
            } else {
                zlib::Z_NO_FLUSH
            };
            stream.avail_in = count.try_into()?;
            stream.next_in = read_buffer.as_mut_ptr();
            loop {
                stream.avail_out = write_buffer.len().try_into()?;
                stream.next_out = write_buffer.as_mut_ptr();
                let status = unsafe { zlib::deflate(stream, flush) };
                ensure!(
                    matches!(status, zlib::Z_OK | zlib::Z_STREAM_END),
                    "Compress zlib stream ({status})"
                );
                let written = write_buffer.len() - stream.avail_out as usize;
                output.write_all(&write_buffer[..written])?;
                if status == zlib::Z_STREAM_END {
                    return Ok(());
                }
                if count > 0 && stream.avail_in == 0 {
                    break;
                }
            }
        }
    }
}

impl Drop for Deflater {
    #[expect(
        unsafe_code,
        reason = "only successfully initialized streams reach this destructor"
    )]
    fn drop(&mut self) {
        unsafe { zlib::deflateEnd(&mut *self.0) };
    }
}
