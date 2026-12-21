//! Stream the primary arrays without changing the v3 JSON format.
use std::cell::Cell;
use std::fmt;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};
use std::marker::PhantomData;

use elmdb_wire::{ElmdbError, ErrorCode, Result};
use serde::de::{DeserializeOwned, SeqAccess, Visitor};
use serde::ser::{Error as _, SerializeSeq};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub(super) fn dump_io(error: impl fmt::Display) -> ElmdbError {
    ElmdbError::new(ErrorCode::Io, error.to_string())
}

/// Preserve storage errors so an expired snapshot can retry the entire scan.
pub(super) struct Records<T, F> {
    scan: F,
    pub count: Cell<u64>,
    pub error: Cell<Option<ElmdbError>>,
    marker: PhantomData<T>,
}

impl<T, F: Fn(&mut dyn FnMut(T) -> Result<()>) -> Result<()>> Records<T, F> {
    pub fn new(scan: F) -> Self {
        Self { scan, count: Cell::new(0), error: Cell::new(None), marker: PhantomData }
    }
}

impl<T: Serialize, F: Fn(&mut dyn FnMut(T) -> Result<()>) -> Result<()>> Serialize for Records<T, F> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut seq = serializer.serialize_seq(None)?;
        (self.scan)(&mut |record| {
            seq.serialize_element(&record).map_err(dump_io)?;
            self.count.set(self.count.get() + 1);
            Ok(())
        })
        .map_err(|err| {
            self.error.set(Some(err));
            S::Error::custom("dump scan failed")
        })?;
        seq.end()
    }
}

/// Check whole chunks before decoding. Carry quoting and escaping across reads.
#[derive(Default)]
pub(super) struct Depth {
    level: usize,
    quoted: bool,
    escaped: bool,
}
impl Depth {
    pub fn check(&mut self, bytes: &[u8]) -> io::Result<()> {
        for &byte in bytes {
            if self.escaped {
                self.escaped = false;
            } else if self.quoted && byte == b'\\' {
                self.escaped = true;
            } else if byte == b'"' {
                self.quoted = !self.quoted;
            } else if !self.quoted {
                match byte {
                    b'{' | b'[' => {
                        self.level += 1;
                        if self.level > super::MAX_DUMP_DEPTH {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "dump nesting exceeds the format limit",
                            ));
                        }
                    }
                    b'}' | b']' => self.level = self.level.saturating_sub(1),
                    _ => {}
                }
            }
        }
        Ok(())
    }
}

pub(super) struct CheckedReader<R>(pub R, pub Depth);
impl<R: Read> Read for CheckedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read(buf)?;
        self.1.check(&buf[..n])?;
        Ok(n)
    }
}

/// Spool arrays independently because the schema may follow the data and
/// all entity IDs must exist before resolving the first forward reference.
pub(super) struct Spool<T> {
    file: tempfile::SpooledTempFile,
    pub count: u64,
    marker: PhantomData<T>,
}

impl<'de, T: Deserialize<'de> + Serialize> Deserialize<'de> for Spool<T> {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> std::result::Result<Self, D::Error> {
        struct Array<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de> + Serialize> Visitor<'de> for Array<T> {
            type Value = Spool<T>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an array of dump records")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error> {
                use serde::de::Error;
                let mut file = tempfile::spooled_tempfile(128 * 1024);
                let mut writer = BufWriter::new(&mut file);
                let mut count = 0;
                while let Some(row) = seq.next_element::<T>()? {
                    serde_json::to_writer(&mut writer, &row).map_err(A::Error::custom)?;
                    writer.write_all(b"\n").map_err(A::Error::custom)?;
                    count += 1;
                }
                writer.flush().map_err(A::Error::custom)?;
                drop(writer);
                Ok(Spool { file, count, marker: PhantomData })
            }
        }
        decoder.deserialize_seq(Array(PhantomData))
    }
}

impl<T: DeserializeOwned> Spool<T> {
    /// Limit both bytes and record count. A single large record may exceed the byte target.
    pub fn batches<U>(
        &mut self,
        convert: impl Fn(T) -> Result<U>,
        mut apply: impl FnMut(&[U]) -> Result<()>,
    ) -> Result<()> {
        self.file.rewind().map_err(dump_io)?;
        let mut decoder = serde_json::Deserializer::from_reader(BufReader::new(&mut self.file));
        // The depth was checked on the source. Only our own serializer wrote this spool.
        decoder.disable_recursion_limit();
        let mut records = decoder.into_iter::<T>();
        let mut batch = Vec::new();
        let mut start = 0;
        for _ in 0..self.count {
            let row = records.next().ok_or_else(|| dump_io("short dump spool"))?.map_err(dump_io)?;
            batch.push(convert(row)?);
            if batch.len() >= 256 || records.byte_offset() - start >= 1024 * 1024 {
                apply(&batch)?;
                batch.clear();
                start = records.byte_offset();
            }
        }
        if !batch.is_empty() || self.count == 0 {
            apply(&batch)?;
        }
        Ok(())
    }
}
