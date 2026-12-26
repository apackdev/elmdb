use crate::*;

use crate::cancel::{Cancel, QueryAsyncOptions};
use crate::codec::*;
use crate::hooks::*;
use crate::options::*;
use crate::query_parse::*;
use crate::read_view::*;

/// Handle to an open elmdb v3 database directory.
#[napi]
pub struct Database {
    pub(crate) inner: Held,
    health: Health,
    async_checker: AsyncChecker,
    /// Tracks `(engine_hook_id, js_hook_key)` registered on this JS thread so `close()`/`Drop` cleans them up.
    js_hooks: RefCell<Vec<(u64, u64)>>,
    /// Tracks `onFoundElsewhere` listener IDs registered on this handle so `close()`/`Drop` drops their TSFNs.
    found_elsewhere_subs: RefCell<Vec<u64>>,
}

impl Drop for Database {
    fn drop(&mut self) {
        let subs = std::mem::take(&mut *self.found_elsewhere_subs.borrow_mut());
        for id in subs {
            let _ = self.inner.off_found_elsewhere(id);
        }
        let hooks = std::mem::take(&mut *self.js_hooks.borrow_mut());
        if !hooks.is_empty() {
            for (engine_id, js_key) in hooks {
                let _ = self.inner.unregister_before_commit(engine_id);
                let _ = JS_HOOKS.try_with(|m| m.borrow_mut().remove(&js_key));
            }
        }
    }
}

/// Async open task executed on Node's libuv worker pool.
pub struct OpenTask {
    dir: PathBuf,
    opts: elmdb::OpenOptions,
    schema: Option<Schema>,
    exit_registrar: exit::ExitRegistrar,
    failed: Option<elmdb::Error>,
}

impl Task for OpenTask {
    type Output = Arc<elmdb::Database>;
    type JsValue = Database;

    fn compute(&mut self) -> napi::Result<Self::Output> {
        let ran = panics::caught("Database.openAsync", || {
            let db = Arc::new(elmdb::Database::open(&self.dir, self.opts.clone())?);
            // Register for `close_at_exit` immediately upon opening (not only in `resolve()`),
            // so a process exit while the worker task is completing still syncs and closes `db`.
            self.exit_registrar.register(&db);
            if let Some(ref s) = self.schema {
                if self.opts.read_only {
                    let _ = db.close();
                    return Err(ElmdbError::new(ErrorCode::ReadOnly, "cannot apply schema when opening read-only"));
                }
                if let Err(err) = db.set_schema(s) {
                    let _ = db.close();
                    return Err(err);
                }
            }
            Ok(db)
        });
        ran.and_then(|res| res).map_err(|err| {
            let reason = err.message.clone();
            self.failed = Some(err);
            napi::Error::from_reason(reason)
        })
    }

    fn resolve(&mut self, env: Env, db: Self::Output) -> napi::Result<Self::JsValue> {
        Ok(Database {
            inner: Held::new(db),
            health: Health::new(&env),
            async_checker: AsyncChecker::new(&env)?,
            js_hooks: RefCell::new(Vec::new()),
            found_elsewhere_subs: RefCell::new(Vec::new()),
        })
    }

    fn reject(&mut self, env: Env, err: napi::Error) -> napi::Result<Self::JsValue> {
        match self.failed.take() {
            Some(failed) => Err(to_js_error_raw(&env, failed)),
            None => Err(err),
        }
    }
}

#[napi]
impl Database {
    /// Opens an existing elmdb v3 database or creates a new one in `dir`.
    #[napi(factory)]
    pub fn open(
        env: Env,
        #[napi(ts_arg_type = "string")] dir: napi::JsString<'_>,
        #[napi(ts_arg_type = "OpenOptions | undefined | null")] options: Option<Strict<OpenOptions<'_>>>,
    ) -> napi::Result<Database> {
        panics::guarded_raw(&env, "Database.open", || {
            process::claim().map_err(|e| code_err_to_raw(&env, e))?;
            let dir = strict_str(dir).map_err(|e| code_err_to_raw(&env, e))?;
            let (opts, schema) = parse_open_options(&env, options).map_err(|e| code_err_to_raw(&env, e))?;
            if schema.is_some() {
                elmdb::Database::check_schema_open().map_err(|e| to_js_error_raw(&env, e))?;
            }
            let db = Arc::new(elmdb::Database::open(&dir, opts.clone()).map_err(|e| to_js_error_raw(&env, e))?);
            if let Some(s) = schema {
                if opts.read_only {
                    let _ = db.close();
                    return Err(to_js_error_raw(
                        &env,
                        ElmdbError::new(ErrorCode::ReadOnly, "cannot apply schema when opening read-only"),
                    ));
                }
                if let Err(err) = db.set_schema(&s) {
                    let _ = db.close();
                    return Err(to_js_error_raw(&env, err));
                }
            }
            exit::close_at_exit(&env, &db).map_err(|e| {
                code_err_to_raw(&env, napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))
            })?;
            Ok(Database {
                inner: Held::new(db),
                health: Health::new(&env),
                async_checker: AsyncChecker::new(&env)?,
                js_hooks: RefCell::new(Vec::new()),
                found_elsewhere_subs: RefCell::new(Vec::new()),
            })
        })
    }

    /// Opens an elmdb v3 database asynchronously on Node's worker pool.
    #[napi(ts_return_type = "Promise<Database>")]
    pub fn open_async(
        env: Env,
        #[napi(ts_arg_type = "string")] dir: napi::JsString<'_>,
        #[napi(ts_arg_type = "OpenOptions | undefined | null")] options: Option<Strict<OpenOptions<'_>>>,
    ) -> Result<AsyncTask<OpenTask>, Code> {
        guarded(&env, "Database.openAsync", || {
            process::claim()?;
            let dir = strict_str(dir)?;
            let (mut opts, schema) = parse_open_options(&env, options)?;
            if schema.is_some() {
                elmdb::Database::check_schema_open().map_err(to_js)?;
            }
            // Pin `owner_thread` to the JS event-loop thread (not the libuv worker thread that
            // runs `OpenTask::compute`) so synchronous JS reads use zero-hop direct snapshots and
            // libuv worker threads never cache leaked `ThreadReader` handles.
            opts.owner_thread = Some(std::thread::current().id());
            let exit_registrar = exit::prepare_close_at_exit(&env)
                .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))?;
            Ok(AsyncTask::new(OpenTask { dir: PathBuf::from(dir), opts, schema, exit_registrar, failed: None }))
        })
    }

    /// Loads a portable JSON dump file into a brand-new database directory.
    #[napi(ts_return_type = "DumpReport")]
    pub fn load(
        env: Env,
        #[napi(ts_arg_type = "string")] dump_file: napi::JsString<'_>,
        #[napi(ts_arg_type = "string")] target_dir: napi::JsString<'_>,
    ) -> Result<Unknown<'static>, Code> {
        guarded(&env, "Database.load", || {
            process::claim()?;
            let dump_file = strict_str(dump_file)?;
            let target_dir = strict_str(target_dir)?;
            let report = elmdb::dump::load(&dump_file, &target_dir).map_err(to_js)?;
            to_js_json(&env, &report)
        })
    }

    #[napi(getter)]
    pub fn path(&self) -> Result<String, Code> {
        self.health.unrefused("Database.path", || Ok(self.inner.dir().to_string_lossy().into_owned()))
    }

    #[napi(getter)]
    pub fn read_only(&self) -> Result<bool, Code> {
        self.health.unrefused("Database.readOnly", || Ok(self.inner.is_read_only()))
    }

    #[napi(getter, ts_return_type = "OpenReport")]
    pub fn open_report(&self, env: Env) -> Result<Unknown<'static>, Code> {
        self.health.unrefused("Database.openReport", || to_js_json(&env, self.inner.open_report()))
    }

    #[napi(ts_return_type = "SchemaChange")]
    pub fn set_schema(
        &self,
        env: Env,
        #[napi(ts_arg_type = "Schema")] schema: Unknown<'_>,
    ) -> napi::Result<Unknown<'static>> {
        self.health.guarded_raw(&env, "Database.setSchema", || {
            self.forbid_inside_read_view("setSchema").map_err(|e| code_err_to_raw(&env, e))?;
            let parsed = parse_schema_js(&env, schema).map_err(|e| code_err_to_raw(&env, e))?;
            let change = self.inner.set_schema(&parsed).map_err(|e| to_js_error_raw(&env, e))?;
            to_js_json(&env, &change).map_err(|e| code_err_to_raw(&env, e))
        })
    }

    /// Monotonically declares additional types, fields, indexes, or relations without archiving omitted definitions.
    #[napi(ts_return_type = "SchemaChange")]
    pub fn declare_schema(
        &self,
        env: Env,
        #[napi(ts_arg_type = "Schema")] partial: Unknown<'_>,
    ) -> napi::Result<Unknown<'static>> {
        self.health.guarded_raw(&env, "Database.declareSchema", || {
            self.forbid_inside_read_view("declareSchema").map_err(|e| code_err_to_raw(&env, e))?;
            let parsed = parse_schema_js(&env, partial).map_err(|e| code_err_to_raw(&env, e))?;
            let change = self.inner.declare_schema(&parsed).map_err(|e| to_js_error_raw(&env, e))?;
            to_js_json(&env, &change).map_err(|e| code_err_to_raw(&env, e))
        })
    }

    #[napi(ts_return_type = "Schema")]
    pub fn get_schema(&self, env: Env) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.getSchema", || {
            let schema = match self.with_active_read_view(|view| Arc::clone(view.schema())) {
                Some(s) => s,
                None => self.inner.schema().map_err(to_js)?,
            };
            let proto = elmdb::protocol::compiled_to_protocol_schema(&schema, false);
            to_js_json(&env, &proto)
        })
    }

    #[napi]
    pub fn rename_type(
        &self,
        #[napi(ts_arg_type = "string")] old_type: napi::JsString<'_>,
        #[napi(ts_arg_type = "string")] new_type: napi::JsString<'_>,
        rewrite_ids: Option<bool>,
    ) -> Result<f64, Code> {
        self.health.guarded("Database.renameType", || {
            self.forbid_inside_read_view("renameType")?;
            let old_type = strict_str(old_type)?;
            let new_type = strict_str(new_type)?;
            let epoch = self.inner.rename_type(&old_type, &new_type, rewrite_ids.unwrap_or(false)).map_err(to_js)?;
            Ok(epoch as f64)
        })
    }

    #[napi]
    pub fn rename_field(
        &self,
        #[napi(ts_arg_type = "string")] type_name: napi::JsString<'_>,
        #[napi(ts_arg_type = "string")] old_field: napi::JsString<'_>,
        #[napi(ts_arg_type = "string")] new_field: napi::JsString<'_>,
    ) -> Result<f64, Code> {
        self.health.guarded("Database.renameField", || {
            self.forbid_inside_read_view("renameField")?;
            let type_name = strict_str(type_name)?;
            let old_field = strict_str(old_field)?;
            let new_field = strict_str(new_field)?;
            let epoch = self.inner.rename_field(&type_name, &old_field, &new_field).map_err(to_js)?;
            Ok(epoch as f64)
        })
    }

    #[napi]
    pub fn rename_relation(
        &self,
        #[napi(ts_arg_type = "string")] old_rel: napi::JsString<'_>,
        #[napi(ts_arg_type = "string")] new_rel: napi::JsString<'_>,
    ) -> Result<f64, Code> {
        self.health.guarded("Database.renameRelation", || {
            self.forbid_inside_read_view("renameRelation")?;
            let old_rel = strict_str(old_rel)?;
            let new_rel = strict_str(new_rel)?;
            let epoch = self.inner.rename_relation(&old_rel, &new_rel).map_err(to_js)?;
            Ok(epoch as f64)
        })
    }

    /// Executes an atomic `elmdb-wire` binary batch directly (single FFI crossing, zero MsgPack/JSON).
    #[napi(ts_return_type = "BatchResult")]
    pub fn execute_wire_batch(
        &self,
        env: Env,
        #[napi(ts_arg_type = "Uint8Array")] payload: Unknown<'_>,
    ) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.executeWireBatch", || {
            self.forbid_inside_read_view("executeWireBatch")?;
            let payload = wire_bytes(env.raw(), payload.raw())?;
            let res = self.inner.execute_wire_batch(&payload).map_err(to_js)?;
            to_js_json(&env, &res)
        })
    }

    /// Runs a strictly-synchronous read-only callback against ONE pinned MVCC snapshot with zero
    /// writer-thread hops (works on both writable and `readOnly: true` databases).
    #[napi(ts_return_type = "unknown")]
    pub fn read(
        &self,
        env: Env,
        #[napi(ts_arg_type = "() => unknown")] callback: Callback<'_, (), Unknown<'static>>,
    ) -> napi::Result<Unknown<'static>> {
        self.run_transact_inner(
            &env,
            callback.0,
            Some(TransactOptions { run_before_commit: None, read_only: Some(true), holds: None }),
            false,
        )
    }

    /// Executes a strictly-synchronous callback inside a write transaction (or native savepoint when nested).
    ///
    /// - Reads (`get`, `getEdges`, `query`, `getCounter`) and writes (`executeWireBatch`, `nextCounter`, `setCounter`)
    ///   see all uncommitted outer and inner writes immediately (RYOW).
    /// - Throwing rolls back this transaction (or nested savepoint only, preserving outer writes).
    /// - Returning a Promise or thenable aborts immediately with `ASYNC_CALLBACK_FORBIDDEN`.
    /// - `beforeCommit` hooks run once on the outermost commit unless `{ runBeforeCommit: false }`.
    /// - Pass `{ readOnly: true }` to share ONE zero-hop pinned snapshot across all reads in the callback.
    #[napi(ts_return_type = "unknown")]
    pub fn transact(
        &self,
        env: Env,
        #[napi(ts_arg_type = "() => unknown")] callback: Callback<'_, (), Unknown<'static>>,
        #[napi(ts_arg_type = "TransactOptions | undefined | null")] options: Option<Strict<TransactOptions>>,
    ) -> napi::Result<Unknown<'static>> {
        self.run_transact_inner(&env, callback.0, options.map(|Strict(o)| o), false)
    }

    /// Executes a strictly-synchronous callback inside a write transaction (or native savepoint when nested)
    /// and returns a deterministic post-commit receipt `{ value, seq, readSeq, durable }`.
    #[napi(
        ts_return_type = "{ readonly value: unknown; readonly seq: number | null; readonly readSeq: number; readonly durable: boolean }"
    )]
    pub fn transact_with_receipt(
        &self,
        env: Env,
        #[napi(ts_arg_type = "() => unknown")] callback: Callback<'_, (), Unknown<'static>>,
        #[napi(ts_arg_type = "TransactOptions | undefined | null")] options: Option<Strict<TransactOptions>>,
    ) -> napi::Result<Unknown<'static>> {
        self.run_transact_inner(&env, callback.0, options.map(|Strict(o)| o), true)
    }

    fn invoke_sync_js_callback(
        &self,
        label: &str,
        raw_env: napi::sys::napi_env,
        raw_fn: napi::sys::napi_value,
        thrown_raw_exc: &mut Option<napi::sys::napi_value>,
        thrown_js: &mut Option<napi::Error>,
    ) -> std::result::Result<Unknown<'static>, ElmdbError> {
        let mut recv = std::ptr::null_mut();
        let mut ret = std::ptr::null_mut();
        // SAFETY: `raw_env` and `raw_fn` are valid N-API handles on this JS thread.
        let recv_st = unsafe { napi::sys::napi_get_undefined(raw_env, &mut recv) };
        if recv_st != napi::sys::Status::napi_ok {
            *thrown_raw_exc = take_pending_exception(raw_env);
            *thrown_js = Some(napi::Error::from_status(napi::Status::from(recv_st)));
            return Err(ElmdbError::new(ErrorCode::Cancelled, "JS transaction receiver lookup failed"));
        }
        let calling_back = exit::CallingBack::new(exit::address(&self.inner));
        // SAFETY: `recv` is `undefined`, `raw_fn` a JS function, and with a count of 0 the null argument list is not
        // read.
        let call_st = unsafe { napi::sys::napi_call_function(raw_env, recv, raw_fn, 0, std::ptr::null(), &mut ret) };
        drop(calling_back);
        if call_st != napi::sys::Status::napi_ok {
            *thrown_raw_exc = take_pending_exception(raw_env);
            *thrown_js = Some(napi::Error::from_status(napi::Status::from(call_st)));
            return Err(ElmdbError::new(ErrorCode::Cancelled, "JS transaction callback threw"));
        }
        let val = match check_not_thenable_raw(raw_env, ret) {
            ThenableCheck::Value(v) => v,
            ThenableCheck::AsyncForbidden => {
                return Err(ElmdbError::new(
                    ErrorCode::AsyncCallbackForbidden,
                    "synchronous callback must not return a Promise or thenable",
                ));
            }
            ThenableCheck::JsThrown(raw_exc, js_err) => {
                *thrown_raw_exc = raw_exc;
                *thrown_js = Some(js_err);
                return Err(ElmdbError::new(ErrorCode::Cancelled, "JS getter threw while inspecting return value"));
            }
        };
        if let Some(refused) = self.health.refusal(label) {
            return Err(refused);
        }
        Ok(val)
    }

    fn run_transact_inner(
        &self,
        env: &Env,
        callback: Function<(), Unknown<'static>>,
        options: Option<TransactOptions>,
        with_receipt: bool,
    ) -> napi::Result<Unknown<'static>> {
        let read_only_opt = options.as_ref().and_then(|o| o.read_only).unwrap_or(false);
        let label = if read_only_opt && !with_receipt {
            "Database.read"
        } else if with_receipt {
            "Database.transactWithReceipt"
        } else {
            "Database.transact"
        };
        self.health.guarded_raw(env, label, || {
            let holds =
                whole("holds", options.as_ref().and_then(|o| o.holds), 0.0).map_err(|e| code_err_to_raw(env, e))?;
            if read_only_opt && holds.is_some() {
                let err = ElmdbError::new(ErrorCode::InvalidArgument, "holds cannot be combined with readOnly: true");
                return Err(code_err_to_raw(env, to_js(err)));
            }
            let raw_env = env.raw();
            self.async_checker.check(env, callback.to_unknown())?;
            let raw_fn = callback.raw();
            let mut thrown_raw_exc: Option<napi::sys::napi_value> = None;
            let mut thrown_js: Option<napi::Error> = None;

            if read_only_opt {
                let db_key = self.read_view_key();
                let outcome: std::result::Result<(Unknown<'static>, u64, bool), ElmdbError> =
                    self.inner.with_cursor_read_scope(|| {
                        if let Some(res) = self.with_active_read_view(|view| {
                            // An ordinary nested read() has no receipt. Accessing read_seq()
                            // would subscribe an enclosing tracked watch to every commit.
                            let read_seq = if with_receipt { view.read_seq() } else { 0 };
                            let val = self.invoke_sync_js_callback(
                                label,
                                raw_env,
                                raw_fn,
                                &mut thrown_raw_exc,
                                &mut thrown_js,
                            )?;
                            let durable = if with_receipt { self.inner.is_read_seq_durable(read_seq)? } else { false };
                            Ok((val, read_seq, durable))
                        }) {
                            res
                        } else if with_receipt {
                            self.inner
                                .read_scoped_receipt(|view| {
                                    let _guard = ActiveReadViewGuard::push(db_key, view);
                                    self.invoke_sync_js_callback(
                                        label,
                                        raw_env,
                                        raw_fn,
                                        &mut thrown_raw_exc,
                                        &mut thrown_js,
                                    )
                                })
                                .map(|r| (r.value, r.read_seq, r.durable))
                        } else {
                            self.inner.read_scoped(|view| {
                                let _guard = ActiveReadViewGuard::push(db_key, view);
                                let read_seq = view.read_seq();
                                let val = self.invoke_sync_js_callback(
                                    label,
                                    raw_env,
                                    raw_fn,
                                    &mut thrown_raw_exc,
                                    &mut thrown_js,
                                )?;
                                Ok((val, read_seq, false))
                            })
                        }
                    });
                return match outcome {
                    Ok((value, read_seq, durable)) => {
                        if !with_receipt {
                            return Ok(value);
                        }
                        let obj = raw_obj(raw_env)?;
                        set_own_prop_utf8(raw_env, obj, "value", value.raw())?;
                        set_own_prop_utf8(raw_env, obj, "seq", raw_null(raw_env)?)?;
                        let read_seq_f = js_safe_seq_f64(read_seq).map_err(|e| code_err_to_raw(env, to_js(e)))?;
                        set_own_prop_utf8(raw_env, obj, "readSeq", raw_f64(raw_env, read_seq_f)?)?;
                        set_own_prop_utf8(raw_env, obj, "durable", raw_bool(raw_env, durable)?)?;
                        // SAFETY: `obj` is a freshly constructed JS object in `raw_env`.
                        unsafe { Unknown::from_napi_value(raw_env, obj) }
                    }
                    Err(elmdb_err) => {
                        if elmdb_err.code == ErrorCode::Cancelled
                            && let Some(raw_exc) = thrown_raw_exc
                        {
                            // SAFETY: `raw_exc` was taken from `raw_env` as its pending exception, during this call.
                            let _ = unsafe { napi::sys::napi_throw(raw_env, raw_exc) };
                            Err(napi::Error::from_status(napi::Status::PendingException))
                        } else if elmdb_err.code == ErrorCode::Cancelled
                            && let Some(js_err) = thrown_js
                        {
                            Err(js_err)
                        } else {
                            Err(to_js_error_raw(env, elmdb_err))
                        }
                    }
                };
            }

            if self.has_active_read_view() {
                let err = ElmdbError::new(
                    ErrorCode::ReadOnly,
                    "cannot open a writable transact() inside a read-only snapshot scope",
                );
                return Err(code_err_to_raw(env, to_js(err)));
            }

            let opts = EngineTransactOptions {
                run_before_commit: options.as_ref().and_then(|o| o.run_before_commit).unwrap_or(true),
                wait_durable: false,
                holds,
            };

            let outcome = self.inner.transact_scoped_receipt(opts, || {
                self.invoke_sync_js_callback(label, raw_env, raw_fn, &mut thrown_raw_exc, &mut thrown_js)
            });

            match outcome {
                Ok(receipt) => {
                    if !with_receipt {
                        return Ok(receipt.value);
                    }
                    let obj = raw_obj(raw_env)?;
                    set_own_prop_utf8(raw_env, obj, "value", receipt.value.raw())?;
                    let seq_val = match receipt.seq {
                        Some(s) => {
                            let f = js_safe_seq_f64(s).map_err(|e| code_err_to_raw(env, to_js(e)))?;
                            raw_f64(raw_env, f)?
                        }
                        None => raw_null(raw_env)?,
                    };
                    let read_seq_f = js_safe_seq_f64(receipt.read_seq).map_err(|e| code_err_to_raw(env, to_js(e)))?;
                    set_own_prop_utf8(raw_env, obj, "seq", seq_val)?;
                    set_own_prop_utf8(raw_env, obj, "readSeq", raw_f64(raw_env, read_seq_f)?)?;
                    set_own_prop_utf8(raw_env, obj, "durable", raw_bool(raw_env, receipt.durable)?)?;
                    // SAFETY: `obj` is a freshly constructed JS object in `raw_env`.
                    unsafe { Unknown::from_napi_value(raw_env, obj) }
                }
                Err(elmdb_err) => {
                    if elmdb_err.code == ErrorCode::Cancelled
                        && let Some(raw_exc) = thrown_raw_exc
                    {
                        // SAFETY: Rethrow the exact captured JS value (Error or primitive) verbatim.
                        let _ = unsafe { napi::sys::napi_throw(raw_env, raw_exc) };
                        Err(napi::Error::from_status(napi::Status::PendingException))
                    } else if elmdb_err.code == ErrorCode::Cancelled
                        && let Some(js_err) = thrown_js
                    {
                        Err(js_err)
                    } else {
                        Err(to_js_error_raw(env, elmdb_err))
                    }
                }
            }
        })
    }

    /// Returns `true` when currently inside an active `transact()` or `beforeCommit` write unit on this handle.
    #[napi]
    pub fn in_unit(&self) -> Result<bool, Code> {
        self.health.guarded("Database.inUnit", || Ok(self.inner.in_unit()))
    }

    /// Returns the newest committed sequence number without computing full `DatabaseStats`.
    #[napi]
    pub fn last_commit(&self) -> Result<f64, Code> {
        self.health.guarded("Database.lastCommit", || {
            let seq = match self.with_active_read_view(|view| view.read_seq()) {
                Some(s) => s,
                None => self.inner.last_commit().map_err(to_js)?,
            };
            js_safe_seq_f64(seq).map_err(to_js)
        })
    }

    /// Atomically increments and returns the named persistent counter (`1, 2, 3, ...`).
    /// Participates in the active `transact()` / `beforeCommit` savepoint and rolls back on abort.
    #[napi]
    pub fn next_counter(&self, #[napi(ts_arg_type = "string")] name: napi::JsString<'_>) -> Result<f64, Code> {
        self.health.guarded("Database.nextCounter", || {
            self.forbid_inside_read_view("nextCounter")?;
            let name = strict_str(name)?;
            let val = self.inner.next_counter_bounded(&name, MAX_SAFE_JS_U64).map_err(to_js)?;
            counter_to_js_safe(val)
        })
    }

    /// Reads the current value of the named persistent counter (`0` if unset), with RYOW inside `transact()`.
    #[napi]
    pub fn get_counter(&self, #[napi(ts_arg_type = "string")] name: napi::JsString<'_>) -> Result<f64, Code> {
        self.health.guarded("Database.getCounter", || {
            let name = strict_str(name)?;
            let val = match self.with_active_read_view(|view| view.get_counter(&name)) {
                Some(res) => res.map_err(to_js)?,
                None => self.inner.get_counter(&name).map_err(to_js)?,
            };
            counter_to_js_safe(val)
        })
    }

    /// Sets the named persistent counter (e.g. preserving imported high-water marks).
    /// Participates in the active `transact()` / `beforeCommit` savepoint and rolls back on abort.
    #[napi]
    pub fn set_counter(
        &self,
        #[napi(ts_arg_type = "string")] name: napi::JsString<'_>,
        value: f64,
    ) -> Result<(), Code> {
        self.health.guarded("Database.setCounter", || {
            self.forbid_inside_read_view("setCounter")?;
            let name = strict_str(name)?;
            let val = whole("value", Some(value), 0.0)?.expect("present");
            self.inner.set_counter(&name, val).map_err(to_js)
        })
    }

    /// Sets primary vector embeddings for `extId` on `indexName`. Each is an array of numbers or a `Float32Array`.
    #[napi]
    pub fn set_embeddings(
        &self,
        env: Env,
        #[napi(ts_arg_type = "string")] index_name: napi::JsString<'_>,
        #[napi(ts_arg_type = "string")] ext_id: napi::JsString<'_>,
        #[napi(ts_arg_type = "ReadonlyArray<ReadonlyArray<number> | Float32Array>")] vectors: Unknown<'_>,
    ) -> Result<(), Code> {
        self.health.guarded("Database.setEmbeddings", || {
            self.forbid_inside_read_view("setEmbeddings")?;
            let index_name = strict_str(index_name)?;
            let ext_id = strict_str(ext_id)?;
            let f32_vecs =
                extract_bounded_array(env.raw(), vectors.raw(), MAX_EMBEDDING_CHUNKS, "vectors", parse_embedding)?;
            self.inner.set_embeddings(&index_name, &ext_id, &f32_vecs).map_err(to_js)
        })
    }

    /// Permanently destroys all entities belonging to an archived type.
    #[napi]
    pub fn purge_archived(&self, #[napi(ts_arg_type = "string")] type_name: napi::JsString<'_>) -> Result<f64, Code> {
        self.health.guarded("Database.purgeArchived", || {
            self.forbid_inside_read_view("purgeArchived")?;
            let type_name = strict_str(type_name)?;
            let count = self.inner.purge_archived(&type_name).map_err(to_js)?;
            Ok(count as f64)
        })
    }

    /// Lists the embeddings kept for vector indexes that are no longer declared. They come back when an index with the
    /// same type, name and dimensions is declared again, and take up space until then.
    #[napi(ts_return_type = "Array<RetainedVectors>")]
    pub fn retained_vectors(&self, env: Env) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.retainedVectors", || {
            self.forbid_inside_read_view("retainedVectors")?;
            let retained = self.inner.retained_vectors().map_err(to_js)?;
            to_js_json(&env, &retained)
        })
    }

    /// Permanently deletes the embeddings that `retainedVectors` lists for one index, and returns how many there were.
    /// The embeddings of a declared index are never touched.
    #[napi]
    pub fn purge_retained_vectors(
        &self,
        #[napi(ts_arg_type = "string")] type_name: napi::JsString<'_>,
        #[napi(ts_arg_type = "string")] index_name: napi::JsString<'_>,
    ) -> Result<f64, Code> {
        self.health.guarded("Database.purgeRetainedVectors", || {
            self.forbid_inside_read_view("purgeRetainedVectors")?;
            let type_name = strict_str(type_name)?;
            let index_name = strict_str(index_name)?;
            let count = self.inner.purge_retained_vectors(&type_name, &index_name).map_err(to_js)?;
            Ok(count as f64)
        })
    }

    /// Registers a synchronous same-thread JS `beforeCommit` hook.
    ///
    /// The callback receives `{ entities, edges }` inside a native nested savepoint:
    /// - Full read-your-own-writes (`get`, `getField`, `getEdges`, `query`, `getCounter`, `nextCounter`, `setCounter`,
    ///   `executeWireBatch`, and nested `transact`) are available directly inside the hook.
    /// - Throwing an error aborts the commit cleanly with `HOOK_ABORTED`.
    /// - Returning a `Uint8Array`/`Buffer` containing an `elmdb-wire` batch applies those derived writes
    ///   in the same savepoint cascade (up to `MAX_HOOK_ROUNDS`).
    #[napi]
    pub fn register_before_commit(
        &self,
        env: Env,
        #[napi(ts_arg_type = "Array<string> | null | undefined")] type_names: Option<Unknown<'_>>,
        #[napi(
            ts_arg_type = "(delta: { entities: Array<{ id: string; typeName: string; op: 'create' | 'update' | 'trash' | 'restore' | 'destroy' }>; edges: Array<{ relKind: string; op: 'link' | 'unlink' | 'update'; sourceId: string; targetId: string }> }) => unknown"
        )]
        callback: Callback<'_, serde_json::Value, Unknown<'static>>,
    ) -> Result<f64, Code> {
        let callback = callback.0;
        self.health.guarded("Database.registerBeforeCommit", || {
            self.forbid_inside_read_view("registerBeforeCommit")?;
            ensure_js_hook_env_cleanup(&env)?;
            let names = match type_names {
                None => None,
                Some(raw_names) => {
                    let vtype = raw_names.get_type().map_err(|_| {
                        clear_pending_exception(env.raw());
                        bad_arg("invalid typeNames argument")
                    })?;
                    if matches!(vtype, ValueType::Undefined | ValueType::Null) {
                        None
                    } else {
                        Some(extract_bounded_array(
                            env.raw(),
                            raw_names.raw(),
                            MAX_BEFORE_COMMIT_TYPE_NAMES,
                            "typeNames",
                            strict_raw_str,
                        )?)
                    }
                }
            };
            let async_hook = self.async_checker.is_async(&env, callback.to_unknown())
                .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))?;
            let func_ref = callback
                .create_ref()
                .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason.clone()))?;
            // JS getters can replace the catalog. Finish all JS conversion before
            // resolving IDs, then install the mask without re-entering JS.
            let wants = if let Some(names) = names {
                let schema = self.inner.schema().map_err(to_js)?;
                let mut mask = TypeMask::empty();
                for name in names {
                    let td = schema.type_by_name(&name).ok_or_else(|| {
                        to_js(ElmdbError::new(ErrorCode::UnknownType, format!("unknown type '{name}'")))
                    })?;
                    mask.insert(td.id);
                }
                mask
            } else {
                TypeMask::all()
            };
            let js_key = NEXT_JS_HOOK_KEY.fetch_add(1, Ordering::Relaxed);
            JS_HOOKS.with(|m| m.borrow_mut().insert(js_key, (env.raw(), func_ref)));
            let expected_thread: ThreadId = std::thread::current().id();
            let hook_health = self.health.clone();
            let address = exit::address(&self.inner);

            let register_res = self.inner.register_host_before_commit(
                wants,
                Arc::new(move |delta| {
                    if std::thread::current().id() != expected_thread {
                        return Err(ElmdbError::new(
                            ErrorCode::HookAborted,
                            "JS beforeCommit hook cannot run from an off-thread write",
                        ));
                    }
                    let entities: Vec<serde_json::Value> = delta
                        .entities
                        .iter()
                        .map(|d| {
                            serde_json::json!({
                                "id": d.id,
                                "typeName": d.type_name,
                                "op": d.op,
                            })
                        })
                        .collect();
                    let edges: Vec<serde_json::Value> = delta
                        .edges
                        .iter()
                        .map(|e| {
                            serde_json::json!({
                                "relKind": e.rel_kind,
                                "op": e.op,
                                "sourceId": e.source_id,
                                "targetId": e.target_id,
                            })
                        })
                        .collect();
                    let payload = serde_json::json!({
                        "entities": entities,
                        "edges": edges,
                    });

                    // Extract `raw_env`, then borrow the local `Function` and DROP the `RefCell` borrow BEFORE
                    // calling into JS so re-entrant `registerBeforeCommit` / `unregisterBeforeCommit` / `close` never panics!
                    let maybe_raw_env: Option<napi::sys::napi_env> =
                        JS_HOOKS.with(|m| m.borrow().get(&js_key).map(|(e, _)| *e));
                    let maybe_frame: elmdb::Result<Option<Vec<u8>>> = match maybe_raw_env {
                        None => Ok(None),
                        Some(raw_env) => {
                            let js_env = Env::from_raw(raw_env);
                            let maybe_func: elmdb::Result<Option<Function<'_, serde_json::Value, Unknown<'static>>>> =
                                JS_HOOKS.with(|m| {
                                    let map = m.borrow();
                                    let Some((_, fref)) = map.get(&js_key) else {
                                        return Ok(None);
                                    };
                                    let func = fref
                                        .borrow_back(&js_env)
                                        .map_err(|e| ElmdbError::new(ErrorCode::HookAborted, e.reason.clone()))?;
                                    Ok(Some(func))
                                });
                            match maybe_func? {
                                None => Ok(None),
                                Some(func) => {
                                    if async_hook {
                                        return Err(async_callback_error());
                                    }
                                    let calling_back = exit::CallingBack::new(address);
                                    let call_res = call_js_hook_sync(&js_env, func, payload);
                                    drop(calling_back);
                                    if let Some(refused) = hook_health.refusal("Database.beforeCommit") {
                                        return Err(refused);
                                    }
                                    let ret = call_res?;
                                    let ret = match check_not_thenable(&js_env, ret) {
                                        ThenableCheck::Value(v) => v,
                                        ThenableCheck::AsyncForbidden => {
                                            return Err(ElmdbError::new(
                                                ErrorCode::AsyncCallbackForbidden,
                                                "beforeCommit hooks must be synchronous (Promises and async callbacks are forbidden)",
                                            ));
                                        }
                                        ThenableCheck::JsThrown(raw_exc, e) => {
                                            if let Some(refused) = hook_health.refusal("Database.beforeCommit") {
                                                return Err(refused);
                                            }
                                            return Err(extract_hook_error_value(js_env.raw(), raw_exc, e));
                                        }
                                    };
                                    // Re-check handle health AFTER `.then` inspection too: a hostile `.then` getter
                                    // can trigger and swallow a nested panic before returning a wire batch!
                                    if let Some(refused) = hook_health.refusal("Database.beforeCommit") {
                                        return Err(refused);
                                    }
                                    let vtype = ret
                                        .get_type()
                                        .map_err(|e| extract_and_clear_hook_error(&js_env, e))?;
                                    if matches!(vtype, ValueType::Undefined | ValueType::Null) {
                                        Ok(None)
                                    } else {
                                        wire_bytes(js_env.raw(), ret.raw()).map(Some).map_err(|e| {
                                            ElmdbError::new(
                                                ErrorCode::InvalidArgument,
                                                format!(
                                                    "beforeCommit hook must return void/null or Uint8Array wire batch: {}",
                                                    e.reason
                                                ),
                                            )
                                        })
                                    }
                                }
                            }
                        }
                    };

                    maybe_frame
                }),
            );

            let engine_hook_id = match register_res {
                Ok(id) => id,
                Err(err) => {
                    let _ = JS_HOOKS.try_with(|m| m.borrow_mut().remove(&js_key));
                    return Err(to_js(err));
                }
            };

            self.js_hooks.borrow_mut().push((engine_hook_id, js_key));
            Ok(engine_hook_id as f64)
        })
    }

    #[napi]
    pub fn unregister_before_commit(&self, hook_id: f64) -> Result<bool, Code> {
        self.health.guarded("Database.unregisterBeforeCommit", || {
            let id = whole("hookId", Some(hook_id), 1.0)?.expect("present");
            let removed = self.inner.unregister_before_commit(id);
            let mut hooks = self.js_hooks.borrow_mut();
            if let Some(pos) = hooks.iter().position(|(eid, _)| *eid == id) {
                let (_, js_key) = hooks.remove(pos);
                let _ = JS_HOOKS.try_with(|m| m.borrow_mut().remove(&js_key));
            }
            Ok(removed)
        })
    }

    /// Reads one entity row by external ID with all `EntityRef`s resolved in a single pinned MVCC snapshot.
    #[napi(ts_return_type = "Row | null")]
    pub fn get(
        &self,
        env: Env,
        #[napi(ts_arg_type = "string")] ext_id: napi::JsString<'_>,
    ) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.get", || {
            let ext_id = strict_str(ext_id)?;
            let row = match self.with_active_read_view(|view| view.get_canonical_row_resolved(&ext_id)) {
                Some(res) => res.map_err(to_js)?,
                None => self.inner.get_canonical_row_resolved(&ext_id).map_err(to_js)?,
            };
            canonical_row_opt_to_js(&env, row.as_ref())
        })
    }

    /// Reads a single field of `extId` via O(log F) `FieldDir` binary search without decoding sibling fields.
    /// Returns `undefined` when the entity or field is absent, and `null` when the field value is explicitly `null`.
    #[napi(ts_return_type = "unknown")]
    pub fn get_field(
        &self,
        env: Env,
        #[napi(ts_arg_type = "string")] ext_id: napi::JsString<'_>,
        #[napi(ts_arg_type = "string")] field_name: napi::JsString<'_>,
    ) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.getField", || {
            let ext_id = strict_str(ext_id)?;
            let field_name = strict_str(field_name)?;
            let val = match self.with_active_read_view(|view| view.get_field(&ext_id, &field_name)) {
                Some(res) => res.map_err(to_js)?,
                None => self.inner.get_field(&ext_id, &field_name).map_err(to_js)?,
            };
            canonical_value_opt_to_js(&env, val.as_ref())
        })
    }

    /// Lists outgoing, incoming, or both-direction relations for `extId`, optionally filtered by `relKind` and `targetId`.
    #[napi(ts_return_type = "Array<RelationRow>")]
    pub fn get_edges(
        &self,
        env: Env,
        #[napi(ts_arg_type = "string")] ext_id: napi::JsString<'_>,
        #[napi(ts_arg_type = "string | null | undefined")] rel_kind: Option<napi::JsString<'_>>,
        #[napi(ts_arg_type = "string | null | undefined")] dir: Option<napi::JsString<'_>>,
        #[napi(ts_arg_type = "string | null | undefined")] target_id: Option<napi::JsString<'_>>,
    ) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.getEdges", || {
            let ext_id = strict_str(ext_id)?;
            let rel_kind = strict_opt_str(rel_kind)?;
            let dir = strict_opt_str(dir)?;
            let target_id = strict_opt_str(target_id)?;
            let d = parse_edge_dir(dir.as_deref())?;
            let out = match self.with_active_read_view(|view| {
                view.get_canonical_edges_resolved_filtered(&ext_id, rel_kind.as_deref(), d, target_id.as_deref())
            }) {
                Some(res) => res.map_err(to_js)?,
                None => self
                    .inner
                    .get_canonical_edges_resolved_filtered(&ext_id, rel_kind.as_deref(), d, target_id.as_deref())
                    .map_err(to_js)?,
            };
            canonical_edges_to_js(&env, &out)
        })
    }

    /// Executes a `QuerySpec` synchronously on a pinned lock-free MVCC read snapshot.
    #[napi(ts_return_type = "QueryAnswer")]
    pub fn query(
        &self,
        env: Env,
        #[napi(ts_arg_type = "QuerySpec")] spec: Unknown<'_>,
    ) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.query", || {
            let parsed = parse_query_spec_js(&env, spec)?;
            let answer = match self
                .with_active_read_view(|view| view.execute_query_spec_canonical(&parsed, ExecBudgets::default()))
            {
                Some(res) => res.map_err(to_js)?,
                None => self.inner.execute_query_spec_canonical(&parsed, ExecBudgets::default()).map_err(to_js)?,
            };
            canonical_answer_to_js_code(&env, &answer)
        })
    }

    /// Executes a `QuerySpec` off-thread on Node's libuv worker pool.
    #[napi(ts_return_type = "Promise<QueryAnswer>")]
    pub fn query_async(
        &self,
        env: Env,
        #[napi(ts_arg_type = "QuerySpec")] spec: Unknown<'_>,
        #[napi(ts_arg_type = "QueryAsyncOptions | undefined | null")] options: Option<Strict<QueryAsyncOptions<'_>>>,
    ) -> Result<AsyncTask<Job<CanonicalQueryAnswer, Unknown<'static>>>, Code> {
        self.health.guarded("Database.queryAsync", || {
            self.inner.check_async_query().map_err(to_js)?;
            let parsed = parse_query_spec_js(&env, spec)?;
            let signal = options
                .and_then(|Strict(options)| options.signal)
                .filter(|signal| !matches!(signal.get_type(), Ok(ValueType::Null | ValueType::Undefined)));
            let cancel = signal.map(|signal| Cancel::on(&env, signal)).transpose()?;
            let flag = cancel.as_ref().map(Cancel::flag);
            let job = Job::new(
                self.inner.again(),
                self.health.clone(),
                "Database.queryAsync",
                move |db| {
                    let cancel = flag.as_deref();
                    if cancel.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
                        return Err(ElmdbError::new(ErrorCode::Cancelled, "query cancelled"));
                    }
                    db.execute_query_spec_canonical(&parsed, ExecBudgets { cancel, ..ExecBudgets::default() })
                },
                jobs::canonical_answer,
            );
            Ok(AsyncTask::new(job.cancelled_by(cancel)))
        })
    }

    // -----------------------------------------------------------------------
    // Sans-I/O Live Query Watch Hub
    // -----------------------------------------------------------------------

    #[napi]
    pub fn register_watch(
        &self,
        env: Env,
        #[napi(ts_arg_type = "QuerySpec")] spec: Unknown<'_>,
        #[napi(ts_arg_type = "WatchPolicyOptions | undefined | null")] policy: Option<Strict<WatchPolicyOptions>>,
        now_ms: Option<f64>,
    ) -> Result<WatchRegistration, Code> {
        self.health.guarded("Database.registerWatch", || {
            self.forbid_inside_read_view("registerWatch")?;
            let parsed = parse_query_spec_js(&env, spec)?;
            let pol = parse_watch_policy(policy)?;
            let now = whole("nowMs", now_ms, 0.0)?.unwrap_or_else(now_unix_ms);
            let (wid, ans) = self.inner.register_query_watch_canonical(&parsed, pol, now).map_err(to_js)?;
            let answer = canonical_answer_to_js_code(&env, &ans)?;
            Ok(WatchRegistration { watch_id: wid.0 as f64, answer })
        })
    }

    #[napi]
    pub fn rerun_watch(
        &self,
        env: Env,
        watch_id: f64,
        #[napi(ts_arg_type = "QuerySpec")] spec: Unknown<'_>,
        now_ms: Option<f64>,
        cost_ms: Option<f64>,
    ) -> Result<WatchRerun, Code> {
        self.health.guarded("Database.rerunWatch", || {
            self.forbid_inside_read_view("rerunWatch")?;
            let id = WatchId(whole("watchId", Some(watch_id), 1.0)?.expect("present"));
            let parsed = parse_query_spec_js(&env, spec)?;
            let now = whole("nowMs", now_ms, 0.0)?.unwrap_or_else(now_unix_ms);
            let cost = whole("costMs", cost_ms, 0.0)?;
            let (ans, changed) = self.inner.rerun_query_watch_canonical(id, &parsed, now, cost).map_err(to_js)?;
            let answer = canonical_answer_to_js_code(&env, &ans)?;
            Ok(WatchRerun { answer, changed })
        })
    }

    /// Reruns a registered watch using its stored canonical query spec (zero JS QuerySpec re-parse).
    /// Without `costMs`, this run is timed. The next one waits a multiple of the cost.
    #[napi]
    pub fn rerun_stored_watch(
        &self,
        env: Env,
        watch_id: f64,
        now_ms: Option<f64>,
        cost_ms: Option<f64>,
    ) -> Result<WatchRerun, Code> {
        self.health.guarded("Database.rerunStoredWatch", || {
            self.forbid_inside_read_view("rerunStoredWatch")?;
            let id = WatchId(whole("watchId", Some(watch_id), 1.0)?.expect("present"));
            let now = whole("nowMs", now_ms, 0.0)?.unwrap_or_else(now_unix_ms);
            let cost = whole("costMs", cost_ms, 0.0)?;
            let (ans, changed) = self.inner.rerun_registered_watch(id, now, cost).map_err(to_js)?;
            let answer = canonical_answer_to_js_code(&env, &ans)?;
            Ok(WatchRerun { answer, changed })
        })
    }

    /// Single-crossing watch drain: claims the next due watch and executes its stored query in one
    /// N-API call when `expectedWatchCount` matches the database's active watch count.
    #[napi(
        ts_return_type = "{ kind: 'ownerFilter' } | { kind: 'idle'; nextWakeDelayMs: number | null; settled: boolean } | { kind: 'ran'; watchId: number; answer: QueryAnswer; changed: boolean; costMs: number } | { kind: 'error'; watchId: number; error: { code: string; message: string; path?: string; declaredBy?: string } }"
    )]
    pub fn drain_due_watch(
        &self,
        env: Env,
        now_ms: Option<f64>,
        elapsed_turn_ms: Option<f64>,
        expected_watch_count: Option<f64>,
    ) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.drainDueWatch", || {
            self.forbid_inside_read_view("drainDueWatch")?;
            let now = whole("nowMs", now_ms, 0.0)?.unwrap_or_else(now_unix_ms);
            let elapsed = whole("elapsedTurnMs", elapsed_turn_ms, 0.0)?.unwrap_or(0);
            let expected = whole("expectedWatchCount", expected_watch_count, 0.0)?.map(|n| n as usize);
            let raw_env = env.raw();
            let obj = raw_obj(raw_env).map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?;
            let set_raw = |k: &str, v: napi::sys::napi_value| -> Result<(), Code> {
                set_own_prop_utf8(raw_env, obj, k, v)
                    .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))
            };
            let str_raw = |s: &str| -> Result<napi::sys::napi_value, Code> {
                raw_utf8_str(raw_env, s).map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))
            };
            match self.inner.drain_due_watch(now, elapsed, expected) {
                elmdb::DrainDueWatch::NeedsOwnerFilter => {
                    set_raw("kind", str_raw("ownerFilter")?)?;
                }
                elmdb::DrainDueWatch::Idle { next_wake_delay_ms, settled } => {
                    set_raw("kind", str_raw("idle")?)?;
                    let delay_val = match next_wake_delay_ms {
                        Some(d) => raw_f64(raw_env, d as f64)
                            .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?,
                        None => raw_null(raw_env)
                            .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?,
                    };
                    set_raw("nextWakeDelayMs", delay_val)?;
                    set_raw(
                        "settled",
                        raw_bool(raw_env, settled)
                            .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?,
                    )?;
                }
                elmdb::DrainDueWatch::Ran { watch_id, answer, changed, cost_ms } => {
                    set_raw("kind", str_raw("ran")?)?;
                    set_raw(
                        "watchId",
                        raw_f64(raw_env, watch_id.0 as f64)
                            .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?,
                    )?;
                    let ans_js = canonical_answer_to_js_code(&env, &answer)?;
                    set_raw("answer", ans_js.raw())?;
                    set_raw(
                        "changed",
                        raw_bool(raw_env, changed)
                            .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?,
                    )?;
                    set_raw(
                        "costMs",
                        raw_f64(raw_env, cost_ms as f64)
                            .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?,
                    )?;
                }
                elmdb::DrainDueWatch::WatchError { watch_id, error } => {
                    set_raw("kind", str_raw("error")?)?;
                    set_raw(
                        "watchId",
                        raw_f64(raw_env, watch_id.0 as f64)
                            .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?,
                    )?;
                    let err_obj =
                        raw_obj(raw_env).map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?;
                    set_own_prop_utf8(raw_env, err_obj, "code", str_raw(error.code.as_str())?)
                        .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?;
                    set_own_prop_utf8(raw_env, err_obj, "message", str_raw(&error.message)?)
                        .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?;
                    if let Some(ref p) = error.path {
                        set_own_prop_utf8(raw_env, err_obj, "path", str_raw(p)?)
                            .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?;
                    }
                    if let Some(ref d) = error.declared_by {
                        set_own_prop_utf8(raw_env, err_obj, "declaredBy", str_raw(d)?)
                            .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?;
                    }
                    set_raw("error", err_obj)?;
                }
            }
            // SAFETY: `obj` was made just above in `raw_env`.
            unsafe { Unknown::from_napi_value(raw_env, obj) }
                .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))
        })
    }

    #[napi]
    pub fn unregister_watch(&self, watch_id: f64) -> Result<bool, Code> {
        self.health.guarded("Database.unregisterWatch", || {
            let id = WatchId(whole("watchId", Some(watch_id), 1.0)?.expect("present"));
            Ok(self.inner.unregister_watch(id))
        })
    }

    #[napi]
    pub fn catch_up_cross_process(&self, now_ms: Option<f64>) -> Result<Vec<f64>, Code> {
        self.health.guarded("Database.catchUpCrossProcess", || {
            self.forbid_inside_read_view("catchUpCrossProcess")?;
            let now = whole("nowMs", now_ms, 0.0)?.unwrap_or_else(now_unix_ms);
            let dirty = self.inner.catch_up_cross_process(now).map_err(to_js)?;
            Ok(dirty.into_iter().map(|id| id.0 as f64).collect())
        })
    }

    #[napi(ts_return_type = "WatchTick")]
    pub fn tick_watches(&self, env: Env, now_ms: Option<f64>) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.tickWatches", || {
            let now = whole("nowMs", now_ms, 0.0)?.unwrap_or_else(now_unix_ms);
            let t = self.inner.tick_watches(now);
            let raw_env = env.raw();
            let map_e = |e: napi::Error| napi::Error::new(Code::from(ErrorCode::Internal), e.reason);
            let obj = raw_obj(raw_env).map_err(map_e)?;
            let due_arr = raw_arr(raw_env, &t.due_ids, |e, id| raw_f64(e, id.0 as f64)).map_err(map_e)?;
            set_own_prop_utf8(raw_env, obj, "dueIds", due_arr).map_err(map_e)?;
            let delay_val = match t.next_wake_delay_ms {
                Some(d) => raw_f64(raw_env, d as f64).map_err(map_e)?,
                None => raw_null(raw_env).map_err(map_e)?,
            };
            set_own_prop_utf8(raw_env, obj, "nextWakeDelayMs", delay_val).map_err(map_e)?;
            set_own_prop_utf8(raw_env, obj, "settled", raw_bool(raw_env, t.settled).map_err(map_e)?).map_err(map_e)?;
            // SAFETY: `obj` was made just above in `raw_env`.
            unsafe { Unknown::from_napi_value(raw_env, obj) }.map_err(map_e)
        })
    }

    #[napi]
    pub fn next_due_watch(&self, now_ms: Option<f64>, elapsed_turn_ms: Option<f64>) -> Result<NextDueWatch, Code> {
        self.health.guarded("Database.nextDueWatch", || {
            let now = whole("nowMs", now_ms, 0.0)?.unwrap_or_else(now_unix_ms);
            let elapsed = whole("elapsedTurnMs", elapsed_turn_ms, 0.0)?.unwrap_or(0);
            let nd = self.inner.next_due_watch(now, elapsed);
            Ok(NextDueWatch {
                watch_id: nd.watch_id.map(|id| id.0 as f64),
                next_wake_delay_ms: nd.next_wake_delay_ms.map(|d| d as f64),
                settled: nd.settled,
            })
        })
    }

    #[napi]
    pub fn begin_watch_run(&self, watch_id: f64) -> Result<bool, Code> {
        self.health.guarded("Database.beginWatchRun", || {
            let id = WatchId(whole("watchId", Some(watch_id), 1.0)?.expect("present"));
            Ok(self.inner.begin_watch_run(id))
        })
    }

    #[napi]
    pub fn abort_watch_run(&self, watch_id: f64, requeue_dirty: bool, now_ms: Option<f64>) -> Result<bool, Code> {
        self.health.guarded("Database.abortWatchRun", || {
            let id = WatchId(whole("watchId", Some(watch_id), 1.0)?.expect("present"));
            let now = whole("nowMs", now_ms, 0.0)?.unwrap_or_else(now_unix_ms);
            Ok(self.inner.abort_watch_run(id, requeue_dirty, now))
        })
    }

    #[napi]
    pub fn caught_up(&self, now_ms: Option<f64>, soon: Option<bool>) -> Result<bool, Code> {
        self.health.guarded("Database.caughtUp", || {
            let now = whole("nowMs", now_ms, 0.0)?.unwrap_or_else(now_unix_ms);
            Ok(self.inner.caught_up(now, soon.unwrap_or(false)))
        })
    }

    #[napi]
    pub fn watches_settled(&self) -> Result<bool, Code> {
        self.health.guarded("Database.watchesSettled", || Ok(self.inner.watches_settled()))
    }

    #[napi]
    pub fn stop_watches(&self) -> Result<(), Code> {
        self.health.unrefused("Database.stopWatches", || {
            self.forbid_inside_read_view("stopWatches")?;
            self.inner.stop_watches();
            Ok(())
        })
    }

    /// Executes a synchronous read-only closure watch callback inside ONE zero-hop tracked
    /// snapshot (`hardwood::Db::read_tracked`) and stores its exact read ranges under `watch_id`.
    #[napi(ts_return_type = "{ value: unknown; readSeq: number }")]
    pub fn read_tracked_watch(
        &self,
        env: &Env,
        watch_id: f64,
        #[napi(ts_arg_type = "() => unknown")] callback: Callback<'_, (), Unknown<'_>>,
    ) -> napi::Result<Unknown<'static>> {
        let callback = callback.0;
        self.health.guarded_raw(env, "Database.readTrackedWatch", || {
            let wid = whole("watchId", Some(watch_id), 1.0).map_err(|e| code_err_to_raw(env, e))?.expect("required");
            let raw_env = env.raw();
            self.async_checker.check(env, callback.to_unknown())?;
            let raw_fn = callback.raw();
            let db_key = self.read_view_key();
            let mut thrown_raw_exc: Option<napi::sys::napi_value> = None;
            let mut thrown_js: Option<napi::Error> = None;
            let outcome = self.inner.read_tracked_watch(wid, |view| {
                thrown_raw_exc = None;
                thrown_js = None;
                let _guard = ActiveReadViewGuard::push(db_key, view);
                self.invoke_sync_js_callback(
                    "Database.readTrackedWatch",
                    raw_env,
                    raw_fn,
                    &mut thrown_raw_exc,
                    &mut thrown_js,
                )
            });
            match outcome {
                Ok((value, read_seq)) => {
                    let obj = raw_obj(raw_env)?;
                    set_own_prop_utf8(raw_env, obj, "value", value.raw())?;
                    let read_seq_f = js_safe_seq_f64(read_seq).map_err(|e| code_err_to_raw(env, to_js(e)))?;
                    set_own_prop_utf8(raw_env, obj, "readSeq", raw_f64(raw_env, read_seq_f)?)?;
                    // SAFETY: `obj` is a freshly constructed JS object in `raw_env`.
                    unsafe { Unknown::from_napi_value(raw_env, obj) }
                }
                Err(elmdb_err) => {
                    if elmdb_err.code == ErrorCode::Cancelled
                        && let Some(raw_exc) = thrown_raw_exc
                    {
                        // SAFETY: `raw_exc` was taken from `raw_env` as its pending exception, during this call.
                        let _ = unsafe { napi::sys::napi_throw(raw_env, raw_exc) };
                        Err(napi::Error::from_status(napi::Status::PendingException))
                    } else if elmdb_err.code == ErrorCode::Cancelled
                        && let Some(js_err) = thrown_js
                    {
                        Err(js_err)
                    } else {
                        Err(to_js_error_raw(env, elmdb_err))
                    }
                }
            }
        })
    }

    /// Returns `true` iff any range observed by tracked watch `watch_id` may have changed since
    /// its last tracked snapshot. Reads the journal only after a commit that another process or handle made.
    #[napi]
    pub fn tracked_watch_changed(&self, watch_id: f64) -> Result<bool, Code> {
        self.health.guarded("Database.trackedWatchChanged", || {
            self.forbid_inside_read_view("trackedWatchChanged")?;
            let wid = whole("watchId", Some(watch_id), 1.0)?.expect("required");
            self.inner.tracked_watch_changed(wid).map_err(to_js)
        })
    }

    /// Asks `trackedWatchChanged` about every watch in `watchIds` with one call. `commit` is read before the check, so
    /// what another process commits meanwhile is never taken for something these watches have seen.
    #[napi]
    pub fn tracked_watches_changed(
        &self,
        env: Env,
        #[napi(ts_arg_type = "ReadonlyArray<number>")] watch_ids: Unknown<'_>,
    ) -> Result<TrackedWatchCheck, Code> {
        self.health.guarded("Database.trackedWatchesChanged", || {
            self.forbid_inside_read_view("trackedWatchesChanged")?;
            self.inner.forbid_inside_txn("trackedWatchesChanged").map_err(to_js)?;
            let watch_ids =
                extract_bounded_array(env.raw(), watch_ids.raw(), MAX_JS_JSON_NODES, "watchIds", |raw_env, raw_id| {
                    let id = finite_number(raw_env, raw_id, "watchIds must be whole numbers")?;
                    Ok(whole("watchIds", Some(id), 1.0)?.expect("required"))
                })?;
            let commit = js_safe_seq_f64(self.inner.last_commit().map_err(to_js)?).map_err(to_js)?;
            let mut changed = Vec::new();
            for watch_id in watch_ids {
                if self.inner.tracked_watch_changed(watch_id).map_err(to_js)? {
                    changed.push(watch_id as f64);
                }
            }
            Ok(TrackedWatchCheck { changed, commit })
        })
    }

    /// Releases the tracked read ranges recorded for closure watch `watch_id`.
    #[napi]
    pub fn unregister_tracked_watch(&self, watch_id: f64) -> Result<bool, Code> {
        self.health.guarded("Database.unregisterTrackedWatch", || {
            let wid = whole("watchId", Some(watch_id), 1.0)?.expect("required");
            Ok(self.inner.unregister_tracked_watch(wid))
        })
    }

    // -----------------------------------------------------------------------
    // Maintenance, Integrity, Backup, Dump, Close
    // -----------------------------------------------------------------------

    #[napi]
    pub fn drive_background_work(&self, max_entities: Option<f64>) -> Result<bool, Code> {
        self.health.guarded("Database.driveBackgroundWork", || {
            self.forbid_inside_read_view("driveBackgroundWork")?;
            let max = whole("maxEntities", max_entities, 1.0)?.unwrap_or(1024) as usize;
            self.inner.drive_background_work(max).map_err(to_js)
        })
    }

    #[napi]
    pub fn sync(&self) -> Result<(), Code> {
        self.health.guarded("Database.sync", || {
            self.forbid_inside_read_view("sync")?;
            self.inner.sync().map_err(to_js)
        })
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn sync_async(&self) -> Result<AsyncTask<Job<(), ()>>, Code> {
        self.health.guarded("Database.syncAsync", || {
            self.inner.forbid_inside_txn("syncAsync").map_err(to_js)?;
            Ok(AsyncTask::new(Job::new(
                self.inner.again(),
                self.health.clone(),
                "Database.syncAsync",
                |db| db.sync(),
                jobs::nothing,
            )))
        })
    }

    #[napi]
    pub fn flush(&self) -> Result<(), Code> {
        self.health.guarded("Database.flush", || {
            self.forbid_inside_read_view("flush")?;
            self.inner.flush().map_err(to_js)
        })
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn flush_async(&self) -> Result<AsyncTask<Job<(), ()>>, Code> {
        self.health.guarded("Database.flushAsync", || {
            self.inner.forbid_inside_txn("flushAsync").map_err(to_js)?;
            Ok(AsyncTask::new(Job::new(
                self.inner.again(),
                self.health.clone(),
                "Database.flushAsync",
                |db| db.flush(),
                jobs::nothing,
            )))
        })
    }

    #[napi(ts_return_type = "CheckReport")]
    pub fn check(
        &self,
        env: Env,
        #[napi(ts_arg_type = "string | null | undefined")] index_name: Option<napi::JsString<'_>>,
    ) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.check", || {
            self.forbid_inside_read_view("check")?;
            let index_name = strict_opt_str(index_name)?;
            let rep = self.inner.check(index_name.as_deref()).map_err(to_js)?;
            to_js_json(&env, &rep)
        })
    }

    #[napi(ts_return_type = "Promise<CheckReport>")]
    pub fn check_async(
        &self,
        #[napi(ts_arg_type = "string | null | undefined")] index_name: Option<napi::JsString<'_>>,
    ) -> Result<AsyncTask<Job<serde_json::Value, Unknown<'static>>>, Code> {
        self.health.guarded("Database.checkAsync", || {
            self.inner.forbid_inside_txn("checkAsync").map_err(to_js)?;
            let index_name = strict_opt_str(index_name)?;
            Ok(AsyncTask::new(Job::new(
                self.inner.again(),
                self.health.clone(),
                "Database.checkAsync",
                move |db| {
                    let rep = db.check(index_name.as_deref())?;
                    serde_json::to_value(&rep)
                        .map_err(|e| ElmdbError::new(ErrorCode::Internal, format!("serialize check report: {e}")))
                },
                jobs::value,
            )))
        })
    }

    #[napi]
    pub fn rebuild(
        &self,
        #[napi(ts_arg_type = "string | null | undefined")] index_name: Option<napi::JsString<'_>>,
    ) -> Result<(), Code> {
        self.health.guarded("Database.rebuild", || {
            self.forbid_inside_read_view("rebuild")?;
            let index_name = strict_opt_str(index_name)?;
            self.inner.rebuild(index_name.as_deref()).map_err(to_js)
        })
    }

    /// As `rebuild`, on a worker thread. It writes, so other writes wait for it.
    #[napi(ts_return_type = "Promise<void>")]
    pub fn rebuild_async(
        &self,
        #[napi(ts_arg_type = "string | null | undefined")] index_name: Option<napi::JsString<'_>>,
    ) -> Result<AsyncTask<Job<(), ()>>, Code> {
        self.health.guarded("Database.rebuildAsync", || {
            self.inner.forbid_inside_txn("rebuildAsync").map_err(to_js)?;
            let index_name = strict_opt_str(index_name)?;
            Ok(AsyncTask::new(Job::new(
                self.inner.again(),
                self.health.clone(),
                "Database.rebuildAsync",
                move |db| db.rebuild(index_name.as_deref()),
                jobs::nothing,
            )))
        })
    }

    #[napi(ts_return_type = "DatabaseStats")]
    pub fn stats(&self, env: Env) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.stats", || {
            self.forbid_inside_read_view("stats")?;
            let st = self.inner.stats().map_err(to_js)?;
            to_js_json(&env, &st)
        })
    }

    #[napi(ts_return_type = "Array<IndexStatus>")]
    pub fn index_status(&self, env: Env) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.indexStatus", || {
            self.forbid_inside_read_view("indexStatus")?;
            let st = self.inner.index_status().map_err(to_js)?;
            to_js_json(&env, &st)
        })
    }

    #[napi]
    pub fn backup(
        &self,
        #[napi(ts_arg_type = "string")] target_dir: napi::JsString<'_>,
        overwrite_backup: Option<bool>,
    ) -> Result<(), Code> {
        self.health.guarded("Database.backup", || {
            self.forbid_inside_read_view("backup")?;
            let target_dir = strict_str(target_dir)?;
            let mode = if overwrite_backup.unwrap_or(false) { BackupInto::Backups } else { BackupInto::New };
            self.inner.backup_into(&target_dir, mode).map_err(to_js)
        })
    }

    #[napi(ts_return_type = "Promise<void>")]
    pub fn backup_async(
        &self,
        #[napi(ts_arg_type = "string")] target_dir: napi::JsString<'_>,
        overwrite_backup: Option<bool>,
    ) -> Result<AsyncTask<Job<(), ()>>, Code> {
        self.health.guarded("Database.backupAsync", || {
            self.inner.forbid_inside_txn("backupAsync").map_err(to_js)?;
            let target_dir = strict_str(target_dir)?;
            let mode = if overwrite_backup.unwrap_or(false) { BackupInto::Backups } else { BackupInto::New };
            Ok(AsyncTask::new(Job::new(
                self.inner.again(),
                self.health.clone(),
                "Database.backupAsync",
                move |db| db.backup_into(&target_dir, mode),
                jobs::nothing,
            )))
        })
    }

    #[napi(ts_return_type = "DumpReport")]
    pub fn dump(
        &self,
        env: Env,
        #[napi(ts_arg_type = "string")] target_file: napi::JsString<'_>,
    ) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.dump", || {
            self.forbid_inside_read_view("dump")?;
            let target_file = strict_str(target_file)?;
            let rep = elmdb::dump::dump(&self.inner, &target_file).map_err(to_js)?;
            to_js_json(&env, &rep)
        })
    }

    // -----------------------------------------------------------------------
    // v3 Hardwood Durability, Replacement, Change Feed, Cursors, Wake
    // -----------------------------------------------------------------------

    #[napi(ts_return_type = "'durable' | 'not_yet' | 'lost'")]
    pub fn durable(&self, seq: f64) -> Result<String, Code> {
        self.health.guarded("Database.durable", || {
            self.forbid_inside_read_view("durable")?;
            let seq = whole("seq", Some(seq), 0.0)?.expect("present");
            let state = self.inner.durable(seq).map_err(to_js)?;
            Ok(match state {
                Durability::Durable => "durable".to_owned(),
                Durability::NotYet => "not_yet".to_owned(),
                Durability::Lost => "lost".to_owned(),
            })
        })
    }

    #[napi(
        ts_return_type = "Promise<{ readonly state: 'durable'; readonly durableSeq: number } | { readonly state: 'lost' }>"
    )]
    pub fn wait_durable(&self, env: Env, seq: f64) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.waitDurable", || {
            self.inner.forbid_inside_txn("waitDurable").map_err(to_js)?;
            let seq = whole("seq", Some(seq), 0.0)?.expect("present");
            let (deferred, promise) = env
                .create_deferred::<Unknown<'static>, _>()
                .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?;
            self.inner.wait_durable_async(
                seq,
                Box::new(move |res| {
                    deferred.resolve(move |env| match res {
                        Ok(WaitDurableOutcome::Durable { durable_seq }) => match seq_to_js_safe(durable_seq) {
                            Ok(safe) => {
                                let raw_env = env.raw();
                                let obj = raw_obj(raw_env)?;
                                set_own_prop_utf8(raw_env, obj, "state", raw_utf8_str(raw_env, "durable")?)?;
                                set_own_prop_utf8(raw_env, obj, "durableSeq", raw_u64(raw_env, safe)?)?;
                                // SAFETY: `obj` was made just above in `raw_env`.
                                unsafe { Unknown::from_napi_value(raw_env, obj) }
                            }
                            Err(hw_err) => {
                                let err = elmdb::hardwood_error_to_elmdb(hw_err);
                                Err(code_err_to_raw(&env, to_js(err)))
                            }
                        },
                        Ok(WaitDurableOutcome::Lost) => {
                            let raw_env = env.raw();
                            let obj = raw_obj(raw_env)?;
                            set_own_prop_utf8(raw_env, obj, "state", raw_utf8_str(raw_env, "lost")?)?;
                            // SAFETY: `obj` was made just above in `raw_env`.
                            unsafe { Unknown::from_napi_value(raw_env, obj) }
                        }
                        Err(hw_err) => {
                            let err = elmdb::hardwood_error_to_elmdb(hw_err);
                            Err(code_err_to_raw(&env, to_js(err)))
                        }
                    });
                }),
            );
            let raw = promise.raw();
            // SAFETY: `raw` is the promise just created on `env`.
            unsafe { Unknown::from_napi_value(env.raw(), raw) }
                .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))
        })
    }

    #[napi]
    pub fn replace_with(&self, #[napi(ts_arg_type = "string")] source_dir: napi::JsString<'_>) -> Result<(), Code> {
        self.health.guarded("Database.replaceWith", || {
            self.forbid_inside_read_view("replaceWith")?;
            let dir = strict_str(source_dir)?;
            self.inner.replace_with(&dir).map_err(to_js)
        })
    }

    #[napi]
    pub fn clear(&self) -> Result<(), Code> {
        self.health.guarded("Database.clear", || {
            self.forbid_inside_read_view("clear")?;
            self.inner.clear().map_err(to_js)
        })
    }

    #[napi]
    pub fn reset(&self) -> Result<(), Code> {
        self.health.guarded("Database.reset", || {
            self.forbid_inside_read_view("reset")?;
            self.inner.reset().map_err(to_js)
        })
    }

    #[napi]
    pub fn replaced_elsewhere(&self) -> Result<Option<f64>, Code> {
        self.health.guarded("Database.replacedElsewhere", || {
            self.forbid_inside_read_view("replacedElsewhere")?;
            match self.inner.replaced_elsewhere().map_err(to_js)? {
                Some(epoch) => Ok(Some(js_safe_seq_f64(epoch).map_err(to_js)?)),
                None => Ok(None),
            }
        })
    }

    #[napi]
    pub fn adopt_replacement(&self, epoch: f64) -> Result<bool, Code> {
        self.health.guarded("Database.adoptReplacement", || {
            self.forbid_inside_read_view("adoptReplacement")?;
            let epoch = whole("epoch", Some(epoch), 0.0)?.expect("present");
            self.inner.adopt_replacement(epoch).map_err(to_js)
        })
    }

    #[napi(
        ts_return_type = "{ ids: string[]; sequences: number[]; destroyed: string[]; done: boolean; next: { sequence: number; key?: string }; complete: boolean }"
    )]
    pub fn changed_since(
        &self,
        env: Env,
        #[napi(ts_arg_type = "readonly string[]")] types: Unknown<'_>,
        #[napi(ts_arg_type = "{ sequence: number; key?: string }")] position: Unknown<'_>,
        limit: f64,
    ) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.changedSince", || {
            let limit = whole("limit", Some(limit), 1.0)?.expect("present") as usize;
            let mut budget = MAX_JS_JSON_NODES;
            let types_val = js_to_strict_json(env.raw(), types.raw(), 0, &mut budget)?;
            let type_names: Vec<String> = match types_val {
                serde_json::Value::Array(arr) => arr
                    .into_iter()
                    .map(|v| match v {
                        serde_json::Value::String(s) => Ok(s),
                        _ => Err(bad_arg("changedSince types must be an array of strings")),
                    })
                    .collect::<Result<Vec<_>, Code>>()?,
                _ => return Err(bad_arg("changedSince types must be an array of strings")),
            };
            let pos_val = js_to_strict_json(env.raw(), position.raw(), 0, &mut budget)?;
            let pos = parse_changed_position(&pos_val)?;
            let refs: Vec<&str> = type_names.iter().map(String::as_str).collect();
            let page = match self.with_active_read_view(|view| view.changed_since(&refs, &pos, limit)) {
                Some(res) => res.map_err(to_js)?,
                None => self.inner.changed_since(&refs, &pos, limit).map_err(to_js)?,
            };
            let seqs: Vec<f64> = page
                .sequences
                .iter()
                .map(|&s| {
                    let u = seq_to_js_safe(s).map_err(|e| to_js(elmdb::hardwood_error_to_elmdb(e)))?;
                    js_safe_seq_f64(u).map_err(to_js)
                })
                .collect::<Result<Vec<_>, Code>>()?;
            let next_seq_u =
                seq_to_js_safe(page.next.sequence).map_err(|e| to_js(elmdb::hardwood_error_to_elmdb(e)))?;
            let next_seq = js_safe_seq_f64(next_seq_u).map_err(to_js)?;
            let raw_env = env.raw();
            let map_e = |e: napi::Error| napi::Error::new(Code::from(ErrorCode::Internal), e.reason);
            let next_obj = raw_obj(raw_env).map_err(map_e)?;
            set_own_prop_utf8(raw_env, next_obj, "sequence", raw_f64(raw_env, next_seq).map_err(map_e)?)
                .map_err(map_e)?;
            if let Some(ref k) = page.next.key {
                set_own_prop_utf8(raw_env, next_obj, "key", raw_utf8_str(raw_env, k).map_err(map_e)?).map_err(map_e)?;
            }
            let out = raw_obj(raw_env).map_err(map_e)?;
            set_own_prop_utf8(
                raw_env,
                out,
                "ids",
                raw_arr(raw_env, &page.ids, |e, s| raw_utf8_str(e, s)).map_err(map_e)?,
            )
            .map_err(map_e)?;
            set_own_prop_utf8(
                raw_env,
                out,
                "sequences",
                raw_arr(raw_env, &seqs, |e, &f| raw_f64(e, f)).map_err(map_e)?,
            )
            .map_err(map_e)?;
            set_own_prop_utf8(
                raw_env,
                out,
                "destroyed",
                raw_arr(raw_env, &page.destroyed, |e, s| raw_utf8_str(e, s)).map_err(map_e)?,
            )
            .map_err(map_e)?;
            set_own_prop_utf8(raw_env, out, "done", raw_bool(raw_env, page.done).map_err(map_e)?).map_err(map_e)?;
            set_own_prop_utf8(raw_env, out, "next", next_obj).map_err(map_e)?;
            set_own_prop_utf8(raw_env, out, "complete", raw_bool(raw_env, page.complete).map_err(map_e)?)
                .map_err(map_e)?;
            // SAFETY: `out` was made just above in `raw_env`.
            unsafe { Unknown::from_napi_value(raw_env, out) }.map_err(map_e)
        })
    }

    #[napi(
        ts_return_type = "{ position: { sequence: number; key?: string } | 'thisCommit'; pass?: number | 'thisCommit'; version: number; nativePin: number; rev: number } | null"
    )]
    pub fn read_cursor_raw(
        &self,
        env: Env,
        #[napi(ts_arg_type = "string")] name: napi::JsString<'_>,
    ) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.readCursorRaw", || {
            let name = strict_str(name)?;
            let cur_opt = match self.with_active_read_view(|view| view.read_cursor(&name)) {
                Some(res) => res.map_err(to_js)?,
                None => self.inner.read_cursor(&name).map_err(to_js)?,
            };
            let raw_env = env.raw();
            let map_e = |e: napi::Error| napi::Error::new(Code::from(ErrorCode::Internal), e.reason);
            let Some(cur) = cur_opt else {
                let n = raw_null(raw_env).map_err(map_e)?;
                // SAFETY: `n` was made just above in `raw_env`.
                return unsafe { Unknown::from_napi_value(raw_env, n) }.map_err(map_e);
            };
            let raw = stored_cursor_to_raw(raw_env, &cur, self.inner.pending_commit_seq())?;
            // SAFETY: `raw` was made just above in `raw_env`.
            unsafe { Unknown::from_napi_value(raw_env, raw) }.map_err(map_e)
        })
    }

    /// Read identity for typed cursors, including absence. Null outside a write unit.
    #[napi]
    pub fn cursor_read_receipt(
        &self,
        #[napi(ts_arg_type = "string")] name: napi::JsString<'_>,
    ) -> Result<Option<f64>, Code> {
        self.health.guarded("Database.cursorReadReceipt", || {
            let name = strict_str(name)?;
            self.inner.cursor_read_receipt(&name).map(js_safe_seq_f64).transpose().map_err(to_js)
        })
    }

    #[napi(
        ts_return_type = "{ position: { sequence: number; key?: string } | 'thisCommit'; pass?: number | 'thisCommit'; version: number; nativePin: number; rev: number }"
    )]
    pub fn advance_cursor_raw(
        &self,
        env: Env,
        #[napi(ts_arg_type = "string")] name: napi::JsString<'_>,
        expected_native_pin: Option<f64>,
        expected_rev: Option<f64>,
        #[napi(
            ts_arg_type = "{ position: { sequence: number; key?: string } | 'thisCommit' | 'readsFrom'; pass?: number | 'thisCommit' | 'readsFrom'; version: number }"
        )]
        spec: Unknown<'_>,
        read_receipt: Option<f64>,
    ) -> Result<Unknown<'static>, Code> {
        self.health.guarded("Database.advanceCursorRaw", || {
            self.forbid_inside_read_view("advanceCursorRaw")?;
            let name = strict_str(name)?;
            // Typed tokens expire with their native savepoint. Reject one
            // before resolving its provisional revision or evaluating input getters.
            let receipt = whole("readReceipt", read_receipt, 0.0)?;
            if let Some(id) = receipt {
                self.inner.check_cursor_read(&name, id).map_err(to_js)?;
            }
            let expected = match (expected_native_pin, expected_rev) {
                (Some(pin_f), Some(rev_f)) => {
                    let pin = whole("expectedNativePin", Some(pin_f.abs()), 0.0)?.expect("present");
                    let id = whole("expectedRev", Some(rev_f.abs()), 0.0)?.expect("present");
                    let pending = (rev_f < 0.0).then_some(id);
                    let rev_u = if pending.is_some() {
                        self.inner.resolve_pending_cursor_receipt(id).map_err(to_js)?
                    } else {
                        id
                    };
                    // A pending pin uses the same opaque receipt as its revision.
                    // Reject mismatched pairs and guessed numeric pending sequences.
                    let pin_u = match (pin_f < 0.0, self.inner.pending_commit_seq()) {
                        (true, Some(seq)) if pending == Some(pin) => seq,
                        (false, seq) if seq != Some(pin) => pin,
                        _ => return Err(to_js(ElmdbError::new(ErrorCode::CursorMoved, "invalid cursor pin receipt"))),
                    };
                    let pin_seq = js_safe_to_seq(pin_u).map_err(|e| to_js(elmdb::hardwood_error_to_elmdb(e)))?;
                    Some(elmdb::CursorReceipt::from_raw(
                        StoredCursorValue {
                            position: ChangedPosition::at(pin_seq),
                            pass: None,
                            version: 0,
                            native_pin: pin_seq,
                            rev: rev_u,
                        },
                        pending,
                    ))
                }
                (None, None) => None,
                _ => return Err(bad_arg("expectedNativePin and expectedRev must both be provided or both omitted")),
            };
            let mut budget = MAX_JS_JSON_NODES;
            let spec_val = js_to_strict_json(env.raw(), spec.raw(), 0, &mut budget)?;
            let parsed = parse_cursor_advance_spec(&spec_val)?;
            // An input getter can advance and reset even an absent slot.
            if let Some(id) = receipt {
                self.inner.check_cursor_read(&name, id).map_err(to_js)?;
            }
            let stored = self.inner.advance_cursor(&name, expected.as_ref(), &parsed).map_err(to_js)?;
            let raw_env = env.raw();
            let raw = stored_cursor_to_raw(raw_env, &stored, self.inner.pending_commit_seq())?;
            // SAFETY: `raw` was made just above in `raw_env`.
            unsafe { Unknown::from_napi_value(raw_env, raw) }
                .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))
        })
    }

    #[napi]
    pub fn reset_cursor(&self, #[napi(ts_arg_type = "string")] name: napi::JsString<'_>) -> Result<bool, Code> {
        self.health.guarded("Database.resetCursor", || {
            self.forbid_inside_read_view("resetCursor")?;
            let name = strict_str(name)?;
            self.inner.reset_cursor(&name).map_err(to_js)
        })
    }

    #[napi]
    pub fn register_found_elsewhere(
        &self,
        #[napi(ts_arg_type = "() => void")] callback: Callback<'_, (), ()>,
    ) -> Result<f64, Code> {
        self.health.guarded("Database.registerFoundElsewhere", || {
            self.forbid_inside_read_view("registerFoundElsewhere")?;
            // Build a weak (unref'd) TSFN so an active `onFoundElsewhere` listener never keeps
            // Node.js's event loop alive on natural process exit (`exit.test.mjs`).
            let tsfn: ThreadsafeFunction<(), (), (), Status, false, true> = callback
                .0
                .build_threadsafe_function()
                .callee_handled::<false>()
                .weak::<true>()
                .build()
                .map_err(|e| napi::Error::new(Code::from(ErrorCode::Internal), e.reason))?;
            let id = self
                .inner
                .on_found_elsewhere(Arc::new(move |_seq| {
                    let _ = tsfn.call((), ThreadsafeFunctionCallMode::NonBlocking);
                }))
                .map_err(to_js)?;
            self.found_elsewhere_subs.borrow_mut().push(id);
            Ok(id as f64)
        })
    }

    #[napi]
    pub fn unregister_found_elsewhere(&self, sub_id: f64) -> Result<bool, Code> {
        self.health.unrefused("Database.unregisterFoundElsewhere", || {
            let id = whole("subId", Some(sub_id), 1.0)?.expect("present");
            self.found_elsewhere_subs.borrow_mut().retain(|&existing| existing != id);
            Ok(self.inner.off_found_elsewhere(id))
        })
    }

    #[napi]
    pub fn changed_elsewhere(&self) -> Result<bool, Code> {
        self.health.guarded("Database.changedElsewhere", || {
            self.forbid_inside_read_view("changedElsewhere")?;
            self.inner.changed_elsewhere().map_err(to_js)
        })
    }

    #[napi]
    pub fn close(&self) -> Result<(), Code> {
        self.health.unrefused("Database.close", || {
            self.forbid_inside_read_view("close")?;
            let close_res = self.inner.close();
            let rejected_in_scope =
                matches!(&close_res, Err(e) if matches!(e.code, ErrorCode::InvalidArgument | ErrorCode::ReadOnly));
            if !rejected_in_scope {
                let subs = std::mem::take(&mut *self.found_elsewhere_subs.borrow_mut());
                for id in subs {
                    let _ = self.inner.off_found_elsewhere(id);
                }
                let hooks = std::mem::take(&mut *self.js_hooks.borrow_mut());
                for (engine_id, js_key) in hooks {
                    let _ = self.inner.unregister_before_commit(engine_id);
                    let _ = JS_HOOKS.try_with(|m| m.borrow_mut().remove(&js_key));
                }
            }
            close_res.map_err(to_js)
        })
    }
}
