/// Cooperative heap accounting and cancellation shared by ordered scans,
/// row hydration and the canonical value decoder.
pub struct ScanBudget<'a> {
    heap_used: Option<&'a mut usize>,
    max_heap_bytes: usize,
    cancel: Option<&'a std::sync::atomic::AtomicBool>,
    values_left: usize,
}

impl<'a> ScanBudget<'a> {
    #[inline]
    pub const fn unbounded() -> Self {
        Self::for_values(usize::MAX)
    }

    /// No limit but that on how many values are decoded with it
    pub(crate) const fn for_values(max: usize) -> Self {
        Self { heap_used: None, max_heap_bytes: usize::MAX, cancel: None, values_left: max }
    }

    #[inline]
    pub fn new(
        heap_used: &'a mut usize,
        max_heap_bytes: usize,
        cancel: Option<&'a std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self { heap_used: Some(heap_used), max_heap_bytes, cancel, values_left: usize::MAX }
    }

    #[inline]
    pub fn check_cancel(&self) -> crate::Result<()> {
        if let Some(flag) = self.cancel
            && flag.load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(crate::ElmdbError::new(crate::ErrorCode::Cancelled, "query cancelled"));
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn count_value(&mut self) -> crate::Result<()> {
        self.values_left = self.values_left.checked_sub(1).ok_or_else(|| {
            let message = format!("a batch holds at most {} values", crate::MAX_WIRE_BATCH_VALUES);
            crate::ElmdbError::new(crate::ErrorCode::ResourceLimit, message)
        })?;
        Ok(())
    }

    #[inline]
    pub fn charge(&mut self, bytes: usize) -> crate::Result<()> {
        self.check_cancel()?;
        if let Some(used) = self.heap_used.as_deref_mut() {
            let next = used.checked_add(bytes).ok_or_else(|| {
                crate::ElmdbError::new(crate::ErrorCode::ResourceLimit, "query allocation size overflow")
            })?;
            if next > self.max_heap_bytes {
                return Err(crate::ElmdbError::new(
                    crate::ErrorCode::ResourceLimit,
                    format!("query exceeded heap budget ({} B)", self.max_heap_bytes),
                ));
            }
            *used = next;
        }
        Ok(())
    }

    /// Bytes currently owned by this query. An unbounded scan does not keep a ledger.
    pub fn used(&self) -> usize {
        self.heap_used.as_deref().copied().unwrap_or(0)
    }

    /// How many more bytes this query may own.
    pub fn left(&self) -> usize {
        self.heap_used.as_deref().map_or(usize::MAX, |used| self.max_heap_bytes.saturating_sub(*used))
    }

    /// Return a previous charge once its allocation is no longer live.
    pub fn release(&mut self, bytes: usize) {
        if let Some(used) = self.heap_used.as_deref_mut() {
            *used -= bytes;
        }
    }

    /// Keep scratch live while the callback owns it. Charges for the decoded
    /// result survive the callback when scratch is released.
    pub fn with_scratch<T>(
        &mut self,
        bytes: usize,
        decode: impl FnOnce(&mut Self) -> crate::Result<T>,
    ) -> crate::Result<T> {
        self.charge(bytes)?;
        let result = decode(self);
        self.release(bytes);
        result
    }

    /// Keep the wire reader's bounded initial allocation for unbudgeted input.
    pub(crate) fn collection_capacity<T>(&mut self, count: usize) -> crate::Result<usize> {
        if self.heap_used.is_none() {
            return Ok(count.min(256));
        }
        self.charge(count.saturating_mul(size_of::<T>()))?;
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CanonicalValue, ErrorCode, decode_value_budgeted, encode_value};

    #[test]
    fn cancellation_is_checked_before_reserving_collection_slots() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let cancel = AtomicBool::new(false);
        let mut used = 0;
        let mut budget = ScanBudget::new(&mut used, 300, Some(&cancel));
        assert_eq!(budget.collection_capacity::<u8>(300).unwrap(), 300);
        cancel.store(true, Ordering::Relaxed);
        assert_eq!(budget.collection_capacity::<u8>(1).unwrap_err().code, ErrorCode::Cancelled);
        assert_eq!(budget.used(), 300);
        assert_eq!(ScanBudget::unbounded().collection_capacity::<u8>(300).unwrap(), 256);
    }

    #[test]
    fn collection_slots_and_scratch_share_one_limit() {
        let value = CanonicalValue::Object(vec![(
            "a".to_owned(),
            CanonicalValue::Array(vec![CanonicalValue::Bool(false); 301]),
        )]);
        let mut bytes = Vec::new();
        encode_value(&value, &mut bytes);
        let retained = size_of::<(String, CanonicalValue)>() + 1 + 301 * size_of::<CanonicalValue>();
        let peak = bytes.len() + retained;
        let mut used = 0;
        let mut budget = ScanBudget::new(&mut used, peak, None);
        let decode = |b: &mut ScanBudget<'_>| decode_value_budgeted(&bytes, b);
        assert_eq!(budget.with_scratch(bytes.len(), decode).unwrap(), (value, bytes.len()));
        assert_eq!(budget.used(), retained);
        budget.release(retained);
        assert_eq!(budget.with_scratch(bytes.len() + 1, decode).unwrap_err().code, ErrorCode::ResourceLimit);
        assert_eq!(budget.used(), size_of::<(String, CanonicalValue)>() + 1);
        assert_eq!(budget.left(), peak - budget.used());
        assert_eq!(ScanBudget::unbounded().left(), usize::MAX);
        assert_eq!(budget.charge(usize::MAX).unwrap_err().code, ErrorCode::ResourceLimit);
    }
}
