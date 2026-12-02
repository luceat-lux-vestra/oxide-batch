#!/usr/bin/env python3
"""Negative controls for the dependency-update policy registry."""

from __future__ import annotations

import copy
import datetime as dt
import importlib.util
import tempfile
import unittest
from pathlib import Path

MODULE_PATH = Path(__file__).with_name("validate_dependency_update_policy.py")
SPEC = importlib.util.spec_from_file_location("dependency_update_policy", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
policy = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(policy)


def valid_document(reviewed_at: dt.date | None = None) -> dict:
    reviewed_at = reviewed_at or dt.date.today()
    return {
        "schema": "oxide-batch/dependency-update-policy/v1",
        "policy": "EG-DEP-001",
        "owner": "oxide-batch#718",
        "reviewed_at": reviewed_at.isoformat(),
        "timezone": "Asia/Seoul",
        "entries": [
            {
                "id": "fixture",
                "source": "test fixture",
                "source_paths": ["tracked.txt"],
                "strategy": "REVIEWED_FREEZE",
                "authority": "upstream releases",
                "mechanism": "verified immutable artifact",
                "owner": "oxide-batch#718",
                "validation": "test gate",
                "provenance": {
                    "version": "test-version",
                    "artifacts": {
                        "linux": {
                            "url": "https://example.invalid/tool.tar.gz",
                            "sha256": "a" * 64,
                        }
                    },
                },
                "revisit": {
                    "constraint": "EVIDENCE",
                    "review_by": (reviewed_at + dt.timedelta(days=policy.MAX_FREEZE_DAYS)).isoformat(),
                    "rationale": "bounded compatibility evidence",
                    "evidence": "fixture evidence",
                    "trigger": "new stable release",
                },
            }
        ],
    }


class DependencyUpdatePolicyTests(unittest.TestCase):
    def validate(self, document: dict, today: dt.date | None = None) -> list[str]:
        today = today or dt.date.fromisoformat(document["reviewed_at"])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "tracked.txt").write_text("fixture")
            return policy.validate_document(document, root, today)

    def test_valid_finite_freeze_passes(self) -> None:
        self.assertEqual(self.validate(valid_document()), [])

    def test_resolves_structured_provenance(self) -> None:
        document = valid_document()
        self.assertEqual(policy.resolve_value(document, "fixture", "version"), "test-version")
        self.assertEqual(
            policy.resolve_value(document, "fixture", "sha256", artifact="linux"),
            "a" * 64,
        )

    def test_expired_freeze_fails(self) -> None:
        document = valid_document()
        reviewed_at = dt.date.fromisoformat(document["reviewed_at"])
        errors = self.validate(
            document,
            today=reviewed_at + dt.timedelta(days=policy.MAX_FREEZE_DAYS + 1),
        )
        self.assertTrue(any("expired" in error for error in errors), errors)

    def test_freeze_longer_than_ninety_days_fails(self) -> None:
        document = valid_document()
        reviewed_at = dt.date.fromisoformat(document["reviewed_at"])
        document["entries"][0]["revisit"]["review_by"] = (
            reviewed_at + dt.timedelta(days=policy.MAX_FREEZE_DAYS + 1)
        ).isoformat()
        errors = self.validate(document)
        self.assertTrue(any("maximum is 90" in error for error in errors), errors)

    def test_future_review_date_fails(self) -> None:
        document = valid_document()
        reviewed_at = dt.date.fromisoformat(document["reviewed_at"])
        errors = self.validate(document, today=reviewed_at - dt.timedelta(days=1))
        self.assertTrue(any("cannot be in the future" in error for error in errors), errors)

    def test_missing_source_path_fails(self) -> None:
        document = valid_document()
        document["entries"][0]["source_paths"] = ["missing.txt"]
        errors = self.validate(document)
        self.assertTrue(any("does not exist" in error for error in errors), errors)

    def test_duplicate_entry_id_fails(self) -> None:
        document = valid_document()
        document["entries"].append(copy.deepcopy(document["entries"][0]))
        errors = self.validate(document)
        self.assertTrue(any("duplicates" in error for error in errors), errors)

    def test_versioned_arm_runner_label_provenance_passes(self) -> None:
        document = valid_document()
        document["entries"][0]["provenance"] = {"label": "ubuntu-26.04-arm"}
        self.assertEqual(self.validate(document), [])

    def test_non_versioned_arm_runner_label_provenance_fails(self) -> None:
        document = valid_document()
        document["entries"][0]["provenance"] = {"label": "ubuntu-latest-arm"}
        errors = self.validate(document)
        self.assertTrue(
            any("versioned GitHub-hosted Ubuntu Arm64 label" in error for error in errors),
            errors,
        )

    def test_freeze_requires_concrete_constraint(self) -> None:
        for value in (None, "PROVIDER_GAP", [], ""):
            with self.subTest(value=value):
                document = valid_document()
                document["entries"][0]["revisit"]["constraint"] = value
                self.assertTrue(
                    any("revisit.constraint" in error for error in self.validate(document))
                )

    def test_update_pr_has_no_freeze_revisit(self) -> None:
        document = valid_document()
        entry = document["entries"][0]
        entry["strategy"] = "UPDATE_PR"
        self.assertTrue(any("only valid for REVIEWED_FREEZE" in error
                            for error in self.validate(document)))
        del entry["revisit"]
        self.assertEqual(self.validate(document), [])

    def test_postgres_matrix_ownership_matches_literal_images(self) -> None:
        document = valid_document()
        images = {
            "15": "postgres:15@sha256:" + "a" * 64,
            "18": "postgres:18@sha256:" + "b" * 64,
        }
        expression = (
            "postgres:${{ matrix.postgres }}@sha256:${{ "
            "matrix.postgres == '15' && '" + "a" * 64 + "' || "
            "matrix.postgres == '18' && '" + "b" * 64 + "' || 'unsupported' }}"
        )
        entry = document["entries"][0]
        entry["provenance"] = {"images": images, "image": expression}
        self.assertEqual(self.validate(document), [])
        for invalid in (expression.replace("a" * 64, "c" * 64),
                        expression.replace("'unsupported'", "'latest'"),
                        "${{ matrix.image }}", None):
            with self.subTest(invalid=invalid):
                entry["provenance"]["image"] = invalid
                self.assertTrue(any("provenance.image" in error
                                    for error in self.validate(document)))
        entry["provenance"]["image"] = expression
        entry["provenance"]["images"]["18"] = None
        self.assertTrue(any("provenance.image" in error
                            for error in self.validate(document)))

    def test_invalid_artifact_checksum_fails(self) -> None:
        document = valid_document()
        document["entries"][0]["provenance"]["artifacts"]["linux"]["sha256"] = "bad"
        errors = self.validate(document)
        self.assertTrue(any("64 lowercase hex" in error for error in errors), errors)


if __name__ == "__main__":
    unittest.main()
