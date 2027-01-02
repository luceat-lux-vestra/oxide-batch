//! ADR-0020 schema baseline compatibility and fail-closed rejection checks.

#![cfg(feature = "postgres")]

#[test]
fn adr_0020_verify_schema_baseline_rejects_mismatch() {
    assert!(oxide_batch::verify_schema_baseline(1, "v0.8.0-m8-r1").is_ok());
    assert!(oxide_batch::verify_schema_baseline(2, "v0.8.0-m8-r1").is_err());
    assert!(oxide_batch::verify_schema_baseline(1, "preview-schema-1").is_err());
    assert!(oxide_batch::verify_schema_baseline(1, "v0.8.0-m8-r0").is_err());
}
