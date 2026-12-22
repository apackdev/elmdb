//! Measurement must refuse incorrect answers even when row counts and value lengths stay the same.
#[path = "support/reads.rs"]
mod reads;

use std::panic::{AssertUnwindSafe, catch_unwind};

use elmdb::{CanonicalValue, EntityTarget, WireOp};

#[test]
fn read_measurements_reject_a_wrong_middle_value_without_a_size_change() {
    let messages = reads::Messages::new(1_000);
    for workload in messages.workloads() {
        workload.assert_answer(&messages.db, messages.rows);
    }
    messages
        .db
        .execute_batch(&[WireOp::Patch {
            target: EntityTarget::ExternalId("Message-00000742".to_owned()),
            fields: vec![("title".to_owned(), CanonicalValue::String("message 000".to_owned()))],
        }])
        .unwrap();
    for workload in messages.workloads() {
        assert!(
            catch_unwind(AssertUnwindSafe(|| workload.assert_answer(&messages.db, messages.rows))).is_err(),
            "{} must refuse the altered fixture before it measures anything",
            workload.name
        );
    }
    std::hint::black_box(&messages.directory);
}
