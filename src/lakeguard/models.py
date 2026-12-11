"""Shared result types for guardrail decisions and audit events."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

Outcome = Literal["allowed", "blocked", "rolled_back", "error"]
VerdictStatus = Literal["pass", "fail", "skip"]


class GuardrailVerdict(BaseModel):
    """One guardrail's decision for a single proposal."""

    name: Literal[
        "schema_contract",
        "sandbox",
        "blast_radius",
        "rollback",
        "audit",
    ]
    status: VerdictStatus
    detail: str


class RollbackTrace(BaseModel):
    """Time-travel snapshot and restore trace."""

    enabled: bool = True
    attempted: bool = False
    success: bool = False
    versions: dict[str, int] = Field(default_factory=dict)
    delta_sql: list[str] = Field(default_factory=list)
    tables: list[str] = Field(default_factory=list)
    detail: str = ""


class BlastSummary(BaseModel):
    """Downstream impact summary computed before execution."""

    operations: list[str] = Field(default_factory=list)
    tables_written: list[str] = Field(default_factory=list)
    tables_read: list[str] = Field(default_factory=list)
    downstream: list[str] = Field(default_factory=list)
    dropped_columns: list[str] = Field(default_factory=list)
    score: int = 0
    blocked: bool = False
    reasons: list[str] = Field(default_factory=list)


class GuardResult(BaseModel):
    """Full result of a check or run."""

    outcome: Outcome
    intent: str = ""
    language: str = "sql"
    statement: str = ""
    diff: str = ""
    verdicts: list[GuardrailVerdict] = Field(default_factory=list)
    blast: BlastSummary = Field(default_factory=BlastSummary)
    rollback: RollbackTrace = Field(default_factory=RollbackTrace)
    violations: list[str] = Field(default_factory=list)
    audit_path: str | None = None
    latency_ms: float = 0.0

    @property
    def blocked(self) -> bool:
        return self.outcome in {"blocked", "rolled_back", "error"}

    def verdict(self, name: str) -> GuardrailVerdict | None:
        for item in self.verdicts:
            if item.name == name:
                return item
        return None
