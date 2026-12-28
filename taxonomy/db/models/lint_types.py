"""Result types shared by model lint producers and consumers."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .lint import LintFix


@dataclass(frozen=True, slots=True)
class LintIssue:
    """A lint message with optional codes, resolution guidance, and a deterministic fix."""

    message: str
    code: str | None = None
    fix: LintFix | None = None
    subcode: str | None = None
    hint: str | None = None

    def __post_init__(self) -> None:
        if self.subcode is not None and (not self.subcode or ":" in self.subcode):
            raise ValueError(f"invalid lint subcode {self.subcode!r}")

    @property
    def qualified_code(self) -> str | None:
        if self.code is not None and self.subcode is not None:
            return f"{self.code}:{self.subcode}"
        return self.code

    def __str__(self) -> str:
        if self.hint:
            return f"{self.message}\n    Hint: {self.hint}"
        return self.message

    def with_code(self, code: str) -> LintIssue:
        # Subcodes are scoped to the registered lint so their printed label can
        # be used as an IgnoreLint. Preserve explicit codes on legacy results.
        if self.code is not None and self.subcode is None:
            return self
        return replace(self, code=code)

    def with_message(self, message: str) -> LintIssue:
        return replace(self, message=message)


LintResult = str | LintIssue
