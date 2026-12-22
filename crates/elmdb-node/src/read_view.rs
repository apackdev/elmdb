use crate::*;

std::thread_local! {
    /// Active zero-hop `elmdb::ReadView` pointers scoped to synchronous JS `db.read()` /
    /// `db.transact(fn, { readOnly: true })` frames on this JS thread.
    static ACTIVE_READ_VIEWS: RefCell<Vec<(usize, *const ())>> = const { RefCell::new(Vec::new()) };
}

pub(crate) struct ActiveReadViewGuard {
    db_key: usize,
}

impl ActiveReadViewGuard {
    pub(crate) fn push(db_key: usize, view: &elmdb::ReadView<'_, '_>) -> Self {
        let ptr = std::ptr::from_ref(view).cast::<()>();
        ACTIVE_READ_VIEWS.with(|stack| stack.borrow_mut().push((db_key, ptr)));
        Self { db_key }
    }
}

impl Drop for ActiveReadViewGuard {
    fn drop(&mut self) {
        let _ = ACTIVE_READ_VIEWS.try_with(|stack| {
            if let Ok(mut s) = stack.try_borrow_mut()
                && let Some(pos) = s.iter().rposition(|(k, _)| *k == self.db_key)
            {
                s.remove(pos);
            }
        });
    }
}

impl Database {
    pub(crate) fn read_view_key(&self) -> usize {
        std::ptr::from_ref(&*self.inner) as usize
    }

    pub(crate) fn has_active_read_view(&self) -> bool {
        let key = self.read_view_key();
        ACTIVE_READ_VIEWS.with(|stack| stack.borrow().iter().any(|(k, _)| *k == key))
    }

    pub(crate) fn forbid_inside_read_view(&self, op: &str) -> Result<(), Code> {
        if self.has_active_read_view() {
            return Err(to_js(ElmdbError::new(
                ErrorCode::ReadOnly,
                format!("cannot call {op} inside a read-only snapshot scope"),
            )));
        }
        Ok(())
    }

    pub(crate) fn with_active_read_view<R>(&self, f: impl FnOnce(&elmdb::ReadView<'_, '_>) -> R) -> Option<R> {
        let key = self.read_view_key();
        let ptr =
            ACTIVE_READ_VIEWS.with(|stack| stack.borrow().iter().rev().find(|(k, _)| *k == key).map(|(_, p)| *p))?;
        // SAFETY: `ptr` was pushed by an active `Database::read_scoped` frame on this thread and
        // is guaranteed valid until its `ActiveReadViewGuard` drops when `read_scoped` unwinds/returns.
        let view: &elmdb::ReadView<'_, '_> = unsafe { &*ptr.cast::<elmdb::ReadView<'_, '_>>() };
        Some(f(view))
    }
}
