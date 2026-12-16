use super::*;
use elmdb_engine::row::{decode_spilled_blob_budgeted, decode_spilled_extra_budgeted};

/// All staged rows and spills share one allowance until the caller takes
/// ownership and charges the retained output to the query.
pub(super) struct HydrationBatch<'a> {
    schema: &'a CompiledSchema,
    budget: ScanBudget<'a>,
    previews: Option<&'a BTreeMap<FieldId, u16>>,
    rows: FxHashMap<EntityKey, PackedRow>,
    spills: Vec<Spill>,
}

struct Spill {
    key: [u8; 10],
    entity: EntityKey,
    field: FieldId,
    len: usize,
    preview: Option<u16>,
}

impl<'a> HydrationBatch<'a> {
    pub(super) fn new<'ctx: 'a, R: KvRead>(
        ctx: &ExecCtx<'ctx, R>,
        used: &'a mut usize,
        previews: Option<&'a BTreeMap<FieldId, u16>>,
        count: usize,
    ) -> Self {
        Self {
            schema: ctx.schema,
            budget: ScanBudget::new(used, ctx.remaining_heap(), ctx.budgets.cancel),
            previews,
            rows: FxHashMap::with_capacity_and_hasher(count, Default::default()),
            spills: Vec::new(),
        }
    }

    pub(super) fn add(
        &mut self,
        entity: EntityKey,
        raw: &[u8],
        fields: Option<&FieldMask>,
        include_extra: bool,
        cursor_field: Option<FieldId>,
    ) -> Result<()> {
        let view = PackedRowRef::parse(raw)?;
        let ty = view.header().type_id;
        let preview_for = |field| {
            self.previews.and_then(|fields| {
                if Some(field) == cursor_field {
                    return None;
                }
                fields.get(&field).copied().or_else(|| {
                    let name = &self.schema.type_by_id(ty)?.field_by_id(field)?.name;
                    fields.get(&self.schema.query_field(name)?).copied()
                })
            })
        };
        let (row, need_extra, blobs) = view.decode_projected_budgeted(
            include_extra,
            fields.is_none(),
            |fid| cursor_field == Some(fid) || fields.is_none_or(|fm| self.schema.projects_field(ty, fm, fid)),
            &preview_for,
            &mut self.budget,
        )?;
        if need_extra {
            self.spills.push(Spill {
                key: blob_key(entity, EXTRA_BLOB_FIELD_ID),
                entity,
                field: EXTRA_BLOB_FIELD_ID,
                len: 0,
                preview: None,
            });
        }
        for (field, len) in blobs {
            let preview = preview_for(field);
            self.spills.push(Spill { key: blob_key(entity, field), entity, field, len, preview });
        }
        self.rows.insert(entity, row);
        Ok(())
    }

    pub(super) fn finish<R: KvRead>(mut self, txn: &R, dbs: &SystemDbs) -> Result<FxHashMap<EntityKey, PackedRow>> {
        if !self.spills.is_empty() {
            self.spills.sort_unstable_by_key(|s| s.key);
            let keys: Vec<_> = self.spills.iter().map(|s| s.key).collect();
            txn.get_many_with(dbs.blobs, &keys, |idx, opt_raw| -> Result<()> {
                let spill = &self.spills[idx];
                let raw = opt_raw.ok_or_else(|| {
                    ElmdbError::new(ErrorCode::Corrupted, format!("missing spilled blob for field {:?}", spill.field))
                })?;
                let row = self.rows.get_mut(&spill.entity).expect("spills belong to a staged row");
                if spill.field == EXTRA_BLOB_FIELD_ID {
                    decode_spilled_extra_budgeted(raw, &mut row.extra, &mut self.budget)?;
                } else {
                    let value = decode_spilled_blob_budgeted(spill.len, raw, spill.preview, &mut self.budget)?;
                    row.fields.insert(spill.field, value);
                }
                Ok(())
            })?;
        }
        Ok(self.rows)
    }
}
