"""Kiểm tra dữ liệu thô bằng JSON Schema, tách bản ghi lỗi sang quarantine."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path

from jsonschema import Draft202012Validator

SCHEMAS_DIR = Path(os.environ.get("SCHEMAS_DIR", Path(__file__).resolve().parent.parent / "schemas"))


@dataclass
class ValidationResult:
    valid: list[dict] = field(default_factory=list)
    # Mỗi phần tử: {"errors": [...], "record": <bản ghi thô>}
    invalid: list[dict] = field(default_factory=list)

    @property
    def total(self) -> int:
        return len(self.valid) + len(self.invalid)

    @property
    def invalid_ratio(self) -> float:
        return len(self.invalid) / self.total if self.total else 0.0


@lru_cache
def load_validator(source: str) -> Draft202012Validator:
    schema = json.loads((SCHEMAS_DIR / f"{source}.schema.json").read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def validate_records(source: str, records: list[dict]) -> ValidationResult:
    validator = load_validator(source)
    result = ValidationResult()
    for record in records:
        errors = [
            f"{'/'.join(map(str, err.absolute_path)) or '<root>'}: {err.message}"
            for err in validator.iter_errors(record)
        ]
        if errors:
            result.invalid.append({"errors": errors, "record": record})
        else:
            result.valid.append(record)
    return result
