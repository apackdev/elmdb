//! Stream the primary arrays without changing the JSON format.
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

// Serde visitors can only return a deserializer error. Tag temporary
// storage failures separately from malformed input at that boundary.
const SPOOL_IO: &str = "dump spool I/O: ";

fn spool_error<E: serde::de::Error>(err: impl fmt::Display) -> E {
    E::custom(format_args!("{SPOOL_IO}{err}"))
}

pub(super) fn stage_error(err: serde_json::Error) -> ElmdbError {
    if err.io_error_kind().is_some_and(|k| k != io::ErrorKind::InvalidData) || err.to_string().starts_with(SPOOL_IO) {
        dump_io(err)
    } else {
        ElmdbError::new(ErrorCode::InvalidArgument, format!("invalid dump file: {err}"))
    }
}

#[test]
fn temporary_write_failure_is_io() {
    let err = spool_error(io::Error::from(io::ErrorKind::StorageFull));
    assert_eq!(stage_error(err).code, ErrorCode::Io);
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
                let mut file = tempfile::spooled_tempfile(128 * 1024);
                let mut writer = BufWriter::new(&mut file);
                let mut count = 0;
                while let Some(row) = seq.next_element::<T>()? {
                    serde_json::to_writer(&mut writer, &row).map_err(spool_error)?;
                    writer.write_all(b"\n").map_err(spool_error)?;
                    count += 1;
                }
                writer.flush().map_err(spool_error)?;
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

#[test]
fn staging_distinguishes_input_errors_from_read_failures() {
    for (kind, code) in
        [(io::ErrorKind::InvalidData, ErrorCode::InvalidArgument), (io::ErrorKind::BrokenPipe, ErrorCode::Io)]
    {
        assert_eq!(stage_error(serde_json::Error::io(kind.into())).code, code);
    }
}

#[test]
fn batches_obey_both_limits_and_emit_one_empty_batch_only_for_empty_input() {
    fn sizes(rows: Vec<String>) -> Vec<usize> {
        let bytes = serde_json::to_vec(&rows).unwrap();
        let mut spool: Spool<String> = serde_json::from_slice(&bytes).unwrap();
        let mut lengths = Vec::new();
        spool
            .batches(Ok, |batch| {
                lengths.push(batch.len());
                Ok(())
            })
            .unwrap();
        lengths
    }
    // An empty array still needs to restore its persisted high-water mark.
    assert_eq!(sizes(Vec::new()), [0]);
    assert_eq!(sizes(vec![String::new(); 256]), [256]);
    assert_eq!(sizes(vec![String::new(); 257]), [256, 1]);
    assert_eq!(sizes(vec!["x".repeat(512 * 1024); 5]), [2, 2, 1]);
}

#[test]
fn a_section_that_is_no_array_says_what_it_should_be() {
    let refused = serde_json::from_str::<Spool<String>>("5").err().unwrap();
    assert_eq!(refused.to_string(), "invalid type: integer `5`, expected an array of dump records at line 1 column 1");
}

#[test]
fn a_spool_stays_in_memory_up_to_128_kib() {
    let rolled = |bytes: usize| {
        // Each record is written with its two quotes and a line break.
        let rows: Vec<String> = [bytes / 2, bytes - bytes / 2].map(|part| "x".repeat(part - 3)).into();
        let spool: Spool<String> = serde_json::from_slice(&serde_json::to_vec(&rows).unwrap()).unwrap();
        spool.file.is_rolled()
    };
    assert_eq!([2 << 10, 128 << 10, (128 << 10) + 1].map(rolled), [false, false, true]);
}
