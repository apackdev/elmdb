// @ts-check
// elmdb's zero-dependency binary wire batch encoder (`elmdb-wire` EWB1).
// Speaks directly to `Database.executeWireBatch` with zero MsgPack or JSON overhead.
'use strict';

const TEXT_ENCODER = new TextEncoder();
// Without ignoreBOM a decoder drops a U+FEFF that a string starts with.
const TEXT_DECODER = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
const MAX_SAFE_I64_BIGINT = 9007199254740991n;
const MIN_SAFE_I64_BIGINT = -9007199254740991n;
const MAX_WIRE_UINT32 = 0xffff_ffff;
const MAX_WIRE_BATCH_BYTES = 256 * 1024 * 1024;
const MAX_VALUES = 1_000_000;
const MAX_ECMA_DATE_MS = 8_640_000_000_000_000;
const MAX_ECMA_DATE_MS_BIGINT = 8_640_000_000_000_000n;
const TYPED_ARRAY_PROTO = Object.getPrototypeOf(Uint8Array.prototype);
const TYPED_ARRAY_TAG_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, Symbol.toStringTag)?.get;
const TYPED_ARRAY_BUFFER_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, 'buffer')?.get;
const TYPED_ARRAY_BYTE_OFFSET_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, 'byteOffset')?.get;
const TYPED_ARRAY_BYTE_LENGTH_GETTER = Object.getOwnPropertyDescriptor(TYPED_ARRAY_PROTO, 'byteLength')?.get;
/** Throws for a view that lies outside its buffer, which has shrunk or been transferred. `byteLength` is 0 for one. */
const TYPED_ARRAY_KEYS = TYPED_ARRAY_PROTO.keys;
const DATE_GET_TIME = Date.prototype.getTime;
/**
 * Node's own type checks (Node 20.16 and 22.3 and later). They answer for any value without running its code. Elsewhere
 * the only check is to call a getter that throws for other types, and a caught exception costs more than the encoding
 * of a small object.
 * @type {{ isDate(v: unknown): boolean, isAnyArrayBuffer(v: unknown): boolean } | undefined}
 */
const NODE_TYPES = globalThis.process?.getBuiltinModule?.('node:util')?.types;

/**
 * Brand-checks a genuine `Uint8Array` (including Node `Buffer` and cross-realm `Uint8Array`)
 * via `%TypedArray%.prototype[Symbol.toStringTag]`, rejecting prototype-spoofed objects.
 * @param {unknown} v
 * @returns {Uint8Array | null}
 */
function asRealUint8Array(v) {
  if (
    v === null ||
    typeof v !== 'object' ||
    !TYPED_ARRAY_TAG_GETTER ||
    !TYPED_ARRAY_BUFFER_GETTER ||
    !TYPED_ARRAY_BYTE_OFFSET_GETTER ||
    !TYPED_ARRAY_BYTE_LENGTH_GETTER
  ) {
    return null;
  }
  try {
    if (TYPED_ARRAY_TAG_GETTER.call(v) !== 'Uint8Array') return null;
    const buffer = /** @type {ArrayBufferLike} */ (TYPED_ARRAY_BUFFER_GETTER.call(v));
    const byteOffset = /** @type {number} */ (TYPED_ARRAY_BYTE_OFFSET_GETTER.call(v));
    const byteLength = /** @type {number} */ (TYPED_ARRAY_BYTE_LENGTH_GETTER.call(v));
    if (byteLength === 0) TYPED_ARRAY_KEYS.call(v);
    return new Uint8Array(buffer, byteOffset, byteLength);
  } catch {
    return null;
  }
}

/**
 * Brand-checks a genuine `Date` (including cross-realm `Date` instances) via intrinsic
 * `Date.prototype.getTime`, returning `null` for non-Dates and prototype-spoofed objects.
 * @param {unknown} v
 * @returns {number | null}
 */
function asRealDateMs(v) {
  if (v === null || typeof v !== 'object') return null;
  if (NODE_TYPES && !NODE_TYPES.isDate(v)) return null;
  try {
    return DATE_GET_TIME.call(v);
  } catch {
    return null;
  }
}

/**
 * Returns true if `s` contains any unpaired UTF-16 surrogate code unit (`0xD800..=0xDFFF`),
 * which `TextEncoder` would silently replace with U+FFFD and could collide distinct JS keys.
 * @param {string} s
 * @returns {boolean}
 */
function hasLoneSurrogate(s) {
  for (let i = 0; i < s.length; i++) {
    const code = s.charCodeAt(i);
    if (code >= 0xd800 && code <= 0xdbff) {
      const next = i + 1 < s.length ? s.charCodeAt(i + 1) : 0;
      if (next >= 0xdc00 && next <= 0xdfff) {
        i++;
      } else {
        return true;
      }
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      return true;
    }
  }
  return false;
}

/** @type {WeakMap<BatchSlot, WireBatchBuilder>} */
const SLOT_OWNERS = new WeakMap();

/** Branded intra-batch reference returned by `WireBatchBuilder.create(...)`. */
class BatchSlot {
  /** @param {number} index */
  constructor(index) {
    if (typeof index !== 'number' || !Number.isInteger(index) || index < 0 || index > 0xffffffff) {
      throw new RangeError(`BatchSlot index must be an integer in [0, 4294967295], got ${String(index)}`);
    }
    /** @readonly */
    this.slot = index;
    Object.freeze(this);
  }
}

/** @param {string} message */
function limitError(message) {
  return Object.assign(new RangeError(message), { code: 'RESOURCE_LIMIT' });
}

const ARRAY_BUFFER_BYTE_LENGTH = Object.getOwnPropertyDescriptor(ArrayBuffer.prototype, 'byteLength')?.get;
const SHARED_ARRAY_BUFFER_BYTE_LENGTH =
  typeof SharedArrayBuffer === 'function'
    ? Object.getOwnPropertyDescriptor(SharedArrayBuffer.prototype, 'byteLength')?.get
    : undefined;

/** @param {unknown} v */
function isRealArrayBuffer(v) {
  if (NODE_TYPES) return NODE_TYPES.isAnyArrayBuffer(v);
  if (ARRAY_BUFFER_BYTE_LENGTH) {
    try {
      ARRAY_BUFFER_BYTE_LENGTH.call(v);
      return true;
    } catch {
      // Not an ArrayBuffer instance.
    }
  } else if (v instanceof ArrayBuffer) {
    return true;
  }
  if (SHARED_ARRAY_BUFFER_BYTE_LENGTH) {
    try {
      SHARED_ARRAY_BUFFER_BYTE_LENGTH.call(v);
      return true;
    } catch {
      // Not a SharedArrayBuffer instance.
    }
  }
  return false;
}

/** @param {unknown} v */
function isPlainObject(v) {
  if (v === null || typeof v !== 'object' || Array.isArray(v)) return false;
  if (ArrayBuffer.isView(v) || isRealArrayBuffer(v) || asRealDateMs(v) !== null) return false;
  const proto = Object.getPrototypeOf(v);
  if (proto === Object.prototype || proto === null) return true;
  // Accept cross-realm plain objects whose prototype is another realm's `Object.prototype`.
  return Object.getPrototypeOf(proto) === null && Object.prototype.hasOwnProperty.call(proto, 'hasOwnProperty');
}

class WireWriter {
  constructor(initialCapacity = 256) {
    const cap = Math.min(Math.max(64, initialCapacity), MAX_WIRE_BATCH_BYTES);
    this.buf = new Uint8Array(cap);
    this.view = new DataView(this.buf.buffer);
    this.len = 0;
    this.nodes = 0;
  }

  /** @param {number} extra */
  ensure(extra) {
    if (!Number.isInteger(extra) || extra < 0) {
      throw new RangeError(`Invalid wire write length ${String(extra)}`);
    }
    const needed = this.len + extra;
    if (needed > MAX_WIRE_BATCH_BYTES) {
      throw limitError(`Wire frame size ${needed} exceeds maximum ${MAX_WIRE_BATCH_BYTES} bytes`);
    }
    if (needed <= this.buf.length) return;
    let next = Math.max(this.buf.length, 64);
    while (next < needed) next = Math.min(next * 2, MAX_WIRE_BATCH_BYTES);
    const grown = new Uint8Array(next);
    grown.set(this.buf.subarray(0, this.len));
    this.buf = grown;
    this.view = new DataView(this.buf.buffer);
  }

  /** @param {number} b */
  u8(b) {
    this.ensure(1);
    this.buf[this.len++] = b & 0xff;
  }

  /** @param {number} n */
  u32(n) {
    if (typeof n !== 'number' || !Number.isInteger(n) || n < 0 || n > MAX_WIRE_UINT32) {
      throw new RangeError(`Wire u32 out of range [0, 4294967295]: ${String(n)}`);
    }
    this.ensure(4);
    this.view.setUint32(this.len, n, true);
    this.len += 4;
  }

  /**
   * @param {number} pos
   * @param {number} n
   */
  patchU32(pos, n) {
    if (typeof n !== 'number' || !Number.isInteger(n) || n < 0 || n > MAX_WIRE_UINT32) {
      throw new RangeError(`Wire u32 out of range [0, 4294967295]: ${String(n)}`);
    }
    if (!Number.isInteger(pos) || pos < 0 || pos + 4 > this.len) {
      throw new RangeError(`Wire patch offset out of bounds: ${String(pos)}`);
    }
    this.view.setUint32(pos, n, true);
  }

  /** @param {bigint} n */
  i64(n) {
    this.ensure(8);
    this.view.setBigInt64(this.len, n, true);
    this.len += 8;
  }

  /** @param {number} n */
  f64(n) {
    this.ensure(8);
    this.view.setFloat64(this.len, n, true);
    this.len += 8;
  }

  /** @param {Uint8Array} bytes */
  raw(bytes) {
    this.ensure(bytes.length);
    this.buf.set(bytes, this.len);
    this.len += bytes.length;
  }

  /** @param {string} s */
  str(s) {
    if (typeof s !== 'string') {
      throw new TypeError(`Expected string, got ${typeof s}`);
    }
    if (hasLoneSurrogate(s)) {
      throw new TypeError('String value contains an unpaired UTF-16 surrogate');
    }
    const bytes = TEXT_ENCODER.encode(s);
    this.u32(bytes.length);
    this.raw(bytes);
  }

  /** @param {string} s @param {string} label */
  ident(s, label) {
    if (typeof s !== 'string') {
      throw new TypeError(`Expected string for ${label}, got ${typeof s}`);
    }
    if (hasLoneSurrogate(s)) {
      throw new TypeError(`${label} contains an unpaired UTF-16 surrogate`);
    }
    const bytes = TEXT_ENCODER.encode(s);
    this.u32(bytes.length);
    this.raw(bytes);
  }

  /** @param {string | BatchSlot} target @param {WireBatchBuilder} owner */
  target(target, owner) {
    if (target instanceof BatchSlot) {
      if (SLOT_OWNERS.get(target) !== owner) {
        throw new TypeError('BatchSlot does not belong to this WireBatchBuilder');
      }
      this.u8(1);
      this.u32(target.slot);
    } else if (typeof target === 'string') {
      this.u8(0);
      this.ident(target, 'Entity ID');
    } else {
      throw new TypeError('Entity target must be a string external ID or a BatchSlot');
    }
  }

  /** @param {unknown} value @param {number} depth */
  value(value, depth = 0) {
    this.nodes += 1;
    if (this.nodes > MAX_VALUES) {
      throw limitError(`A batch or a value holds at most ${MAX_VALUES} values, those inside lists and objects included`);
    }
    if (depth > 64) {
      throw new RangeError('Value nesting depth exceeds 64');
    }
    if (value === null || value === undefined) {
      this.u8(0); // Null
      return;
    }
    if (typeof value === 'boolean') {
      this.u8(value ? 2 : 1);
      return;
    }
    if (typeof value === 'bigint') {
      if (value < -9223372036854775808n || value > 9223372036854775807n) {
        throw new RangeError('BigInt outside signed 64-bit range');
      }
      this.u8(3); // Int
      this.i64(value);
      return;
    }
    if (typeof value === 'number') {
      if (!Number.isFinite(value)) {
        throw new RangeError('Non-finite numbers (NaN, Infinity) are not permitted');
      }
      const norm = value === 0 ? 0 : value;
      if (Number.isInteger(norm) && Number.isSafeInteger(norm)) {
        this.u8(3); // Int
        this.i64(BigInt(norm));
      } else {
        this.u8(4); // Float
        this.f64(norm);
      }
      return;
    }
    if (typeof value === 'string') {
      this.u8(8); // String
      this.str(value);
      return;
    }
    if (value instanceof BatchSlot) {
      throw new TypeError('BatchSlot cannot be passed as a field value; use link() or an explicit externalId');
    }
    const dateMs = asRealDateMs(value);
    if (dateMs !== null) {
      const truncMs = Math.trunc(dateMs);
      if (!Number.isFinite(dateMs) || truncMs < -MAX_ECMA_DATE_MS || truncMs > MAX_ECMA_DATE_MS) {
        throw new RangeError('Invalid Date timestamp');
      }
      this.u8(5); // Timestamp
      this.i64(BigInt(truncMs));
      this.u32(0);
      return;
    }
    const realBytes = asRealUint8Array(value);
    if (realBytes !== null) {
      this.u8(9); // Bytes
      this.u32(realBytes.byteLength);
      this.raw(realBytes);
      return;
    }
    if (Array.isArray(value)) {
      // A getter of an element can change the length.
      const { length } = value;
      if (length > MAX_VALUES) throw limitError(`Array length ${length} exceeds maximum ${MAX_VALUES}`);
      this.u8(10); // Array
      const lenPos = this.len;
      this.u32(0);
      this.u32(length);
      const start = this.len;
      for (let i = 0; i < length; i++) {
        this.value(value[i], depth + 1);
      }
      this.patchU32(lenPos, this.len - start + 4);
      return;
    }
    if (isPlainObject(value)) {
      this.u8(11); // Object
      const lenPos = this.len;
      this.u32(0);
      /** @type {Array<[Uint8Array, unknown]>} */
      const entries = [];
      const obj = /** @type {Record<string, unknown>} */ (value);
      for (const key of Object.keys(obj)) {
        if (key === '__proto__') {
          throw new TypeError("Reserved key '__proto__' is not permitted");
        }
        if (hasLoneSurrogate(key)) {
          throw new TypeError('Object key contains an unpaired UTF-16 surrogate');
        }
        const v = obj[key];
        if (v !== undefined) {
          entries.push([TEXT_ENCODER.encode(key), v]);
        }
      }
      // Strictly sort keys in UTF-8 byte order to match Rust `str::cmp`.
      entries.sort((a, b) => compareBytes(a[0], b[0]));
      for (let i = 1; i < entries.length; i++) {
        if (compareBytes(entries[i - 1][0], entries[i][0]) === 0) {
          throw new TypeError('Object contains duplicate keys after UTF-8 encoding');
        }
      }
      this.u32(entries.length);
      const start = this.len;
      for (let i = 0; i < entries.length; i++) {
        const [kBytes, v] = entries[i];
        this.u32(kBytes.length);
        this.raw(kBytes);
        this.value(v, depth + 1);
      }
      this.patchU32(lenPos, this.len - start + 4);
      return;
    }
    throw new TypeError(`Unsupported value type: ${Object.prototype.toString.call(value)}`);
  }

  /** @param {Record<string, unknown>} fields */
  fieldPairs(fields) {
    if (!isPlainObject(fields)) {
      throw new TypeError('Fields must be a plain object');
    }
    /** @type {Array<[string, unknown]>} */
    const pairs = [];
    for (const key of Object.keys(fields)) {
      if (key === '__proto__') {
        throw new TypeError("Reserved field name '__proto__' is not permitted");
      }
      if (hasLoneSurrogate(key)) {
        throw new TypeError('Field name contains an unpaired UTF-16 surrogate');
      }
      const val = fields[key];
      if (val !== undefined) pairs.push([key, val]);
    }
    this.u32(pairs.length);
    for (let i = 0; i < pairs.length; i++) {
      this.str(pairs[i][0]);
      this.value(pairs[i][1], 0);
    }
  }

  finish() {
    return this.buf.subarray(0, this.len);
  }
}

/**
 * Unsigned lexicographical byte comparison (matches Rust `str::cmp` / UTF-8 order).
 * @param {Uint8Array} a
 * @param {Uint8Array} b
 * @returns {number}
 */
function compareBytes(a, b) {
  const min = Math.min(a.length, b.length);
  for (let i = 0; i < min; i++) {
    if (a[i] !== b[i]) return a[i] - b[i];
  }
  return a.length - b.length;
}

/** Bytes before the first op: the magic `EWB1` and the op count. */
const FRAME_HEADER_LEN = 8;

/** @param {unknown} v @param {string} message @returns {string | BatchSlot} */
function requireTarget(v, message) {
  if (typeof v !== 'string' && !(v instanceof BatchSlot)) throw new TypeError(message);
  return v;
}

/**
 * Builder for constructing an atomic `elmdb-wire` EWB1 binary write batch.
 * Supports intra-batch references via `BatchSlot` handles returned by `create(...)`.
 *
 * Each call encodes its values before it returns, so changing an object afterwards does not change the batch. A call
 * that throws adds nothing. A batch holds at most 1,000,000 values, those inside lists and objects included, and 256 MiB.
 * A call beyond that throws `RESOURCE_LIMIT`.
 */
class WireBatchBuilder {
  constructor() {
    this._w = new WireWriter();
    this._w.raw(new Uint8Array(FRAME_HEADER_LEN));
    this._length = 0;
    this._nextSlot = 0;
    this._writing = false;
  }

  /** Values can have getters, and a getter that wrote to this batch would land in the middle of the op being encoded. */
  _requireIdle() {
    if (this._writing) throw new TypeError('A batch cannot be used while it is reading the values of one of its calls');
  }

  /**
   * Appends one op, or leaves the frame as it was if `write` throws.
   * @param {number} tag
   * @param {(w: WireWriter) => void} write
   */
  _op(tag, write) {
    this._requireIdle();
    const w = this._w;
    const { len, nodes } = w;
    this._writing = true;
    let written = false;
    try {
      w.u8(tag);
      write(w);
      written = true;
    } finally {
      this._writing = false;
      if (!written) {
        w.len = len;
        w.nodes = nodes;
      }
    }
    this._length += 1;
    return this;
  }

  /**
   * @param {string} typeName
   * @param {Record<string, unknown>} fields
   * @param {string} [externalId]
   * @returns {BatchSlot}
   */
  create(typeName, fields, externalId) {
    this._op(1, (w) => {
      w.ident(typeName, 'Type name');
      if (externalId !== undefined && externalId !== null) {
        w.u8(1);
        w.ident(externalId, 'Entity ID');
      } else {
        w.u8(0);
      }
      w.fieldPairs(fields === undefined ? {} : fields);
    });
    const slot = new BatchSlot(this._nextSlot++);
    SLOT_OWNERS.set(slot, this);
    return slot;
  }

  /**
   * @param {string | BatchSlot} target
   * @param {Record<string, unknown>} fields
   */
  patch(target, fields) {
    return this._op(2, (w) => {
      w.target(target, this);
      w.fieldPairs(fields === undefined ? {} : fields);
    });
  }

  /**
   * @param {string | BatchSlot} target
   * @param {string[]} fields
   */
  unset(target, fields) {
    if (!Array.isArray(fields)) {
      throw new TypeError('unset fields must be an array of field names');
    }
    return this._op(3, (w) => {
      w.target(target, this);
      const count = fields.length;
      w.u32(count);
      for (let i = 0; i < count; i++) w.ident(fields[i], 'Field name');
    });
  }

  /** @param {string | BatchSlot} target */
  trash(target) {
    return this._op(4, (w) => w.target(target, this));
  }

  /** @param {string | BatchSlot} target */
  restore(target) {
    return this._op(5, (w) => w.target(target, this));
  }

  /** @param {string | BatchSlot} target */
  destroy(target) {
    return this._op(6, (w) => w.target(target, this));
  }

  /**
   * @param {string | BatchSlot} source
   * @param {string} relKind
   * @param {string | BatchSlot} target
   * @param {{ weight?: number, info?: unknown }} [opts] A relation from `getEdges()` fits as it is.
   */
  link(source, relKind, target, opts) {
    return this._op(7, (w) => {
      w.target(source, this);
      w.ident(relKind, 'Relation kind');
      w.target(target, this);
      const given = /** @type {Record<string, unknown>} */ (opts ?? {});
      for (const key of Object.keys(given)) {
        if (key === 'relKind' || key === 'sourceId' || key === 'targetId') continue;
        if (key !== 'weight' && key !== 'info' && given[key] !== undefined) {
          throw new TypeError(`unknown key '${key}' in link options (known keys: weight, info)`);
        }
      }
      const weight = opts?.weight;
      if (weight !== undefined && weight !== null) {
        if (typeof weight !== 'number' || !Number.isFinite(weight)) {
          throw new RangeError('Link weight must be a finite number');
        }
        w.u8(1);
        w.f64(weight);
      } else {
        w.u8(0);
      }
      const info = opts?.info;
      if (info !== undefined) {
        w.u8(1);
        w.value(info, 0);
      } else {
        w.u8(0);
      }
    });
  }

  /**
   * Removes the `relKind` relations from `source` to `target`: usually one, or every one of them where a many-to-many
   * kind was linked more than once. All three arguments are required, so an undefined variable never removes more than
   * was asked for. `unlinkAll` is the wide form.
   * @param {string | BatchSlot} source
   * @param {string} relKind
   * @param {string | BatchSlot} target
   */
  unlink(source, relKind, target) {
    if (typeof relKind !== 'string') {
      throw new TypeError('unlink() needs a relation kind; use unlinkAll(source) to remove every relation leaving it');
    }
    requireTarget(target, 'unlink() needs a target; use unlinkAll(source, relKind) to remove every relation of a kind');
    return this._unlink(source, relKind, target);
  }

  /**
   * Removes every relation leaving `source`, or every one of kind `relKind` when it is given. Relations that point at
   * `source` stay. Passing `undefined` as `relKind` throws instead of removing every kind.
   * @param {string | BatchSlot} source
   * @param {string} [relKind]
   */
  unlinkAll(source, relKind) {
    if (arguments.length > 1 && typeof relKind !== 'string') {
      throw new TypeError('unlinkAll() relKind must be a string; leave it out to remove relations of every kind');
    }
    return this._unlink(source, relKind, undefined);
  }

  /**
   * @param {string | BatchSlot} source
   * @param {string | undefined} relKind
   * @param {string | BatchSlot | undefined} target
   */
  _unlink(source, relKind, target) {
    return this._op(8, (w) => {
      w.target(source, this);
      if (relKind !== undefined) {
        w.u8(1);
        w.ident(relKind, 'Relation kind');
      } else {
        w.u8(0);
      }
      if (target !== undefined) {
        w.u8(1);
        w.target(target, this);
      } else {
        w.u8(0);
      }
    });
  }

  /**
   * Creates an entity if absent or merges defined fields into an existing entity of `typeName`
   * (refusing cross-type ID collisions with `TYPE_MISMATCH`).
   * @param {string} typeName
   * @param {{ readonly id: string } & Record<string, unknown>} row
   */
  upsert(typeName, row) {
    if (!isPlainObject(row)) {
      throw new TypeError('upsert row must be a plain object with a non-empty string id');
    }
    if (!Object.prototype.hasOwnProperty.call(row, 'id')) {
      throw new TypeError('upsert row.id must be a non-empty string');
    }
    return this._op(9, (w) => {
      const { id, ...fields } = row;
      if (typeof id !== 'string' || id.length === 0) {
        throw new TypeError('upsert row.id must be a non-empty string');
      }
      w.ident(typeName, 'Type name');
      w.ident(id, 'Entity ID');
      w.fieldPairs(fields);
    });
  }

  /** @returns {number} */
  get length() {
    return this._length;
  }

  /**
   * Returns the calls made so far as one contiguous `elmdb-wire` (`EWB1`) frame. The frame is a copy: it does not change
   * if the batch is added to afterwards.
   * @returns {Uint8Array}
   */
  encode() {
    this._requireIdle();
    const frame = this._w.finish().slice();
    frame.set([0x45, 0x57, 0x42, 0x31]); // Magic "EWB1"
    new DataView(frame.buffer).setUint32(4, this._length, true);
    return frame;
  }
}

/**
 * Convenience helper: constructs and encodes a wire batch via callback.
 * Rejects async callbacks (Promises/thenables) synchronously to prevent misused batches.
 * @param {(b: WireBatchBuilder) => void} fn
 * @returns {Uint8Array}
 */
function buildWireBatch(fn) {
  const b = new WireBatchBuilder();
  const ret = fn(b);
  if (ret !== null && (typeof ret === 'object' || typeof ret === 'function') && typeof /** @type {any} */ (ret).then === 'function') {
    throw new TypeError('Batch callbacks must be synchronous (Promises/async callbacks are not allowed)');
  }
  return b.encode();
}

/**
 * Encodes a single JS value into `elmdb-wire` canonical binary format (tags `0..=11`).
 * Rejects non-plain objects, lone UTF-16 surrogates, non-finite numbers, and `__proto__` keys.
 * @param {unknown} value
 * @returns {Uint8Array}
 */
function encodeWireValue(value) {
  const w = new WireWriter(64);
  w.value(value, 0);
  return w.finish();
}

class WireReader {
  /** @param {Uint8Array} buf */
  constructor(buf) {
    const real = asRealUint8Array(buf);
    if (real === null) {
      throw new TypeError('Wire buffer must be a Uint8Array');
    }
    this.buf = real;
    this.view = new DataView(real.buffer, real.byteOffset, real.byteLength);
    this.pos = 0;
    this.nodes = 0;
  }

  /** @param {number} n */
  need(n) {
    if (n < 0 || this.pos + n > this.buf.byteLength) {
      throw new RangeError('Unexpected end of elmdb wire frame');
    }
  }

  u8() {
    this.need(1);
    return this.buf[this.pos++];
  }

  u16() {
    this.need(2);
    const v = this.view.getUint16(this.pos, true);
    this.pos += 2;
    return v;
  }

  u32() {
    this.need(4);
    const v = this.view.getUint32(this.pos, true);
    this.pos += 4;
    return v;
  }

  i64() {
    this.need(8);
    const v = this.view.getBigInt64(this.pos, true);
    this.pos += 8;
    return v;
  }

  f64() {
    this.need(8);
    const v = this.view.getFloat64(this.pos, true);
    this.pos += 8;
    return v;
  }

  /** @param {number} n */
  sliceCopy(n) {
    this.need(n);
    const out = this.buf.slice(this.pos, this.pos + n);
    this.pos += n;
    return out;
  }

  str() {
    const len = this.u32();
    this.need(len);
    const s = TEXT_DECODER.decode(this.buf.subarray(this.pos, this.pos + len));
    this.pos += len;
    return s;
  }

  /**
   * @param {number} depth
   * @returns {unknown}
   */
  value(depth = 0) {
    this.nodes += 1;
    if (this.nodes > MAX_VALUES) {
      throw limitError(`Wire payload exceeds maximum node count ${MAX_VALUES}`);
    }
    if (depth > 64) {
      throw new RangeError('Wire value nesting depth exceeds 64');
    }
    const tag = this.u8();
    switch (tag) {
      case 0:
        return null;
      case 1:
        return false;
      case 2:
        return true;
      case 3: {
        const bi = this.i64();
        return bi >= MIN_SAFE_I64_BIGINT && bi <= MAX_SAFE_I64_BIGINT ? Number(bi) : bi;
      }
      case 4: {
        const f = this.f64();
        if (!Number.isFinite(f) || Object.is(f, -0)) {
          throw new RangeError('Non-canonical or non-finite float in elmdb wire value');
        }
        return f;
      }
      case 5: {
        const ms = this.i64();
        const ns = this.u32();
        if (ms < -MAX_ECMA_DATE_MS_BIGINT || ms > MAX_ECMA_DATE_MS_BIGINT) {
          throw new RangeError('Timestamp milliseconds outside ECMA Date range in elmdb wire value');
        }
        if (ns >= 1_000_000_000) {
          throw new RangeError('Timestamp nanoseconds out of range in elmdb wire value');
        }
        return new Date(Number(ms));
      }
      case 6: {
        // EntityRef (unresolved internal u64 key fallback)
        this.need(8);
        const key = this.view.getBigUint64(this.pos, true);
        this.pos += 8;
        return `__entity_key:${key.toString()}`;
      }
      case 7:
      case 8:
        return this.str();
      case 9: {
        const len = this.u32();
        return this.sliceCopy(len);
      }
      case 10: {
        const byteLen = this.u32();
        if (byteLen < 4 || this.pos + byteLen > this.buf.byteLength) {
          throw new RangeError('Array wire length invalid or exceeds buffer');
        }
        const endPos = this.pos + byteLen;
        const count = this.u32();
        if (count > byteLen - 4 || count > MAX_VALUES) {
          throw new RangeError('Array wire count invalid');
        }
        const out = [];
        for (let i = 0; i < count; i++) {
          out.push(this.value(depth + 1));
        }
        if (this.pos !== endPos) {
          throw new RangeError('Array wire byte length mismatch');
        }
        return out;
      }
      case 11: {
        const byteLen = this.u32();
        if (byteLen < 4 || this.pos + byteLen > this.buf.byteLength) {
          throw new RangeError('Object wire length invalid or exceeds buffer');
        }
        const endPos = this.pos + byteLen;
        const count = this.u32();
        if (count > Math.floor((byteLen - 4) / 5)) {
          throw new RangeError('Object wire count invalid');
        }
        /** @type {Record<string, unknown>} */
        const out = {};
        /** @type {Uint8Array | null} */
        let prevKeyBytes = null;
        for (let i = 0; i < count; i++) {
          const keyLen = this.u32();
          this.need(keyLen);
          const keyBytes = this.buf.subarray(this.pos, this.pos + keyLen);
          const k = TEXT_DECODER.decode(keyBytes);
          this.pos += keyLen;
          if (k === '__proto__') {
            throw new RangeError("Reserved key '__proto__' is not permitted in elmdb wire value");
          }
          if (prevKeyBytes !== null && compareBytes(prevKeyBytes, keyBytes) >= 0) {
            throw new RangeError('Object keys must be strictly sorted and unique in UTF-8 byte order');
          }
          prevKeyBytes = keyBytes;
          out[k] = this.value(depth + 1);
        }
        if (this.pos !== endPos) {
          throw new RangeError('Object wire byte length mismatch');
        }
        return out;
      }
      default:
        throw new RangeError(`Unknown elmdb wire value tag ${tag}`);
    }
  }
}

/**
 * Decodes a single `elmdb-wire` canonical binary value into a native JS value
 * (`Date` for `Timestamp`, `Uint8Array` for `Bytes`, safe `number` / `BigInt` for `Int`).
 * @param {Uint8Array} bytes
 * @returns {unknown}
 */
function decodeWireValue(bytes) {
  const r = new WireReader(bytes);
  const val = r.value(0);
  if (r.pos !== r.buf.byteLength) {
    throw new RangeError('Trailing bytes in elmdb wire value');
  }
  return val;
}

module.exports = { BatchSlot, WireBatchBuilder, buildWireBatch, encodeWireValue, decodeWireValue };
