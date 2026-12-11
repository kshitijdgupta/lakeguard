"""Guardrail policy loaded from Python or YAML."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

DEFAULT_PII_COLUMNS = (
    "email",
    "ssn",
    "phone",
    "phone_number",
    "credit_card",
    "credit_card_number",
    "address",
    "date_of_birth",
    "dob",
)


class GuardrailPolicy(BaseModel):
    """Thresholds and switches for the five guardrails.

    Defaults are strict: destructive DDL, unpartitioned overwrites, breaking
    column removals, and PII exposure into public tables are blocked. Data
    contract failures discovered only after execution roll the table back to
    the pre-mutation snapshot.
    """

    max_blast_score: int = 50
    block_destructive_ddl: bool = True
    block_unpartitioned_overwrite: bool = True
    block_column_removals: bool = True
    block_pii_exposure: bool = True
    pii_column_names: list[str] = Field(default_factory=lambda: list(DEFAULT_PII_COLUMNS))
    sandbox_catalog: str = "lakeguard_sandbox"
    sandbox_schema: str = "dry_run"
    enable_sandbox: bool = True
    enable_rollback: bool = True
    audit_dir: str | None = None
    mlflow_tracing: bool = False

    @classmethod
    def from_yaml(cls, path: str | Path) -> GuardrailPolicy:
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
        if not isinstance(data, dict):
            raise ValueError(f"Policy file must be a mapping: {path}")
        return cls.model_validate(data)

    def pii_names(self) -> set[str]:
        return {name.lower() for name in self.pii_column_names}


def policy_from_mapping(data: dict[str, Any] | None) -> GuardrailPolicy:
    if not data:
        return GuardrailPolicy()
    return GuardrailPolicy.model_validate(data)
