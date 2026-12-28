//! Reads JavaScript's arrays and objects without recursion.
//!
//! JavaScript can call elmdb with its stack nearly used up. V8 has only some 90 KiB more for what elmdb calls it with
//! then, and Node 24 ends the process once a call comes from further down. A reader that calls itself for each level of an
//! argument gets there within a few dozen levels.

use crate::hooks::read_failed;
use crate::*;

use crate::codec::{own_keys, strict_raw_str};

/// How values of one kind are read, a level at a time
pub(crate) trait TreeReader {
    type Value;
    /// An array or object some parts of which are still to be read
    type Branch;

    /// Reads `raw`, which is `depth` levels down, but none of its parts.
    fn read(&mut self, raw: napi::sys::napi_value, depth: usize) -> Result<Read<Self>, Code>;
    /// The part of `branch` to read next
    fn next_part(&mut self, branch: &mut Self::Branch) -> Result<Option<napi::sys::napi_value>, Code>;
    /// Adds the part that `next_part` returned last.
    fn add_part(&mut self, branch: &mut Self::Branch, part: Self::Value);
    /// The value of a `branch` that has all its parts
    fn finish(&mut self, branch: Self::Branch) -> Result<Self::Value, Code>;
}

pub(crate) enum Read<R: TreeReader + ?Sized> {
    Whole(R::Value),
    Branch(R::Branch),
}

/// The branches being read, the outermost first. Each can hold a handle scope, and N-API has to close the last one first.
struct OpenBranches<B>(Vec<B>);

impl<B> Drop for OpenBranches<B> {
    fn drop(&mut self) {
        while self.0.pop().is_some() {}
    }
}

/// Reads `root`, which is `depth` levels down, with all its parts, in the order in which `next_part` gives them.
pub(crate) fn read_tree<R: TreeReader>(
    reader: &mut R,
    root: napi::sys::napi_value,
    depth: usize,
) -> Result<R::Value, Code> {
    let mut open = OpenBranches(Vec::new());
    let mut raw = root;
    loop {
        let mut read = reader.read(raw, depth + open.0.len())?;
        raw = loop {
            let mut branch = match read {
                Read::Branch(branch) => branch,
                Read::Whole(value) => {
                    let Some(mut branch) = open.0.pop() else { return Ok(value) };
                    reader.add_part(&mut branch, value);
                    branch
                }
            };
            if let Some(part) = reader.next_part(&mut branch)? {
                open.0.push(branch);
                break part;
            }
            read = Read::Whole(reader.finish(branch)?);
        };
    }
}

/// The elements of a JavaScript array. Each one's handle is good until the next is asked for.
pub(crate) struct Elements<'l> {
    raw_env: napi::sys::napi_env,
    array: napi::sys::napi_value,
    label: &'l str,
    len: u32,
    next: u32,
    /// Holds the handles of up to `HANDLE_SCOPE_CHUNK` elements, and of what was read of them
    scope: Option<RawHandleScope>,
}

impl<'l> Elements<'l> {
    /// Refuses what is not an array, and one of more than `max_len` elements, such as `new Array(0xffffffff)`, before
    /// anything is allocated for it.
    pub(crate) fn of(
        raw_env: napi::sys::napi_env,
        array: napi::sys::napi_value,
        max_len: usize,
        label: &'l str,
    ) -> Result<Self, Code> {
        let mut is_array = false;
        // SAFETY: `raw_env` and `array` are valid handles on the current JS thread.
        let st = unsafe { napi::sys::napi_is_array(raw_env, array, &mut is_array) };
        if st != napi::sys::Status::napi_ok {
            return Err(read_failed(raw_env, format!("failed to inspect {label} array")));
        }
        if !is_array {
            return Err(bad_arg(format!("{label} must be an Array")));
        }
        let mut len = 0u32;
        // SAFETY: `array` is a JS array.
        let st = unsafe { napi::sys::napi_get_array_length(raw_env, array, &mut len) };
        if st != napi::sys::Status::napi_ok {
            return Err(read_failed(raw_env, format!("failed to read {label} length")));
        }
        if (len as usize) > max_len {
            return Err(bad_arg(format!("{label} length {len} exceeds maximum {max_len}")));
        }
        Ok(Self { raw_env, array, label, len, next: 0, scope: None })
    }

    /// What to allocate for the elements before they are read, since an array can say that it is longer than it is
    pub(crate) fn capacity(&self) -> usize {
        (self.len as usize).min(HANDLE_SCOPE_CHUNK)
    }

    pub(crate) fn next(&mut self) -> Result<Option<napi::sys::napi_value>, Code> {
        if self.next == self.len {
            self.scope = None;
            return Ok(None);
        }
        if (self.next as usize).is_multiple_of(HANDLE_SCOPE_CHUNK) {
            // The old scope has to close before the new one opens.
            self.scope = None;
            let scope = RawHandleScope::open(self.raw_env).map_err(|_| bad_arg("failed to open N-API handle scope"))?;
            self.scope = Some(scope);
        }
        let mut element = std::ptr::null_mut();
        // SAFETY: `array` is a JS array, whose handle lies outside `scope`.
        let st = unsafe { napi::sys::napi_get_element(self.raw_env, self.array, self.next, &mut element) };
        if st != napi::sys::Status::napi_ok {
            let what = format!("failed to read {} element at index {}", self.label, self.next);
            return Err(read_failed(self.raw_env, what));
        }
        self.next += 1;
        Ok(Some(element))
    }
}

/// Reads the elements of a JavaScript array with `parse_elem`, whose results must hold no handle.
pub(crate) fn extract_bounded_array<T>(
    raw_env: napi::sys::napi_env,
    raw_arr: napi::sys::napi_value,
    max_len: usize,
    label: &str,
    mut parse_elem: impl FnMut(napi::sys::napi_env, napi::sys::napi_value) -> Result<T, Code>,
) -> Result<Vec<T>, Code> {
    let mut elements = Elements::of(raw_env, raw_arr, max_len, label)?;
    let mut out = Vec::with_capacity(elements.capacity());
    while let Some(element) = elements.next()? {
        out.push(parse_elem(raw_env, element)?);
    }
    Ok(out)
}

/// The own enumerable properties of a JavaScript object, first the name and then the value of each
pub(crate) struct Properties<'l> {
    object: napi::sys::napi_value,
    names: Elements<'l>,
    raw_name: napi::sys::napi_value,
    pub(crate) name: String,
}

impl<'l> Properties<'l> {
    pub(crate) fn of(
        raw_env: napi::sys::napi_env,
        object: napi::sys::napi_value,
        max_len: usize,
        label: &'l str,
    ) -> Result<Self, Code> {
        let names = Elements::of(raw_env, own_keys(raw_env, object)?, max_len, label)?;
        Ok(Self { object, names, raw_name: std::ptr::null_mut(), name: String::new() })
    }

    /// Goes on to the next property, and returns whether there is one.
    pub(crate) fn advance(&mut self) -> Result<bool, Code> {
        let Some(raw_name) = self.names.next()? else { return Ok(false) };
        self.name = strict_raw_str(self.names.raw_env, raw_name)?;
        self.raw_name = raw_name;
        Ok(true)
    }

    /// The value of the property that `advance` went to, unless it is `undefined`
    pub(crate) fn value(&self) -> Result<Option<napi::sys::napi_value>, Code> {
        let raw_env = self.names.raw_env;
        let mut value = std::ptr::null_mut();
        // SAFETY: `object` is a JS object, and `raw_name` the handle of one of its names, which `names` still holds.
        let st = unsafe { napi::sys::napi_get_property(raw_env, self.object, self.raw_name, &mut value) };
        if st != napi::sys::Status::napi_ok {
            return Err(read_failed(raw_env, format!("failed to read property '{}'", self.name)));
        }
        let mut vtype = napi::sys::ValueType::napi_undefined;
        // SAFETY: `value` is the property N-API just returned.
        let st = unsafe { napi::sys::napi_typeof(raw_env, value, &mut vtype) };
        if st != napi::sys::Status::napi_ok {
            return Err(read_failed(raw_env, format!("failed to inspect property '{}'", self.name)));
        }
        Ok((vtype != napi::sys::ValueType::napi_undefined).then_some(value))
    }
}
