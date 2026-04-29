"""Compatibility checking between schema versions.

Determines whether a schema change is backward-compatible (new readers
can handle old data), forward-compatible (old readers can handle new
data), fully compatible, or breaking.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from .versioned_events import EventSchema


class CompatibilityLevel(Enum):
    BACKWARD = "backward"    # new reader can read old data
    FORWARD = "forward"      # old reader can read new data
    FULL = "full"            # both
    BREAKING = "breaking"    # neither


@dataclass
class CompatibilityResult:
    level: CompatibilityLevel
    issues: list[str]


class CompatibilityChecker:
    """Check compatibility between two schema versions."""

    def check(self, old_schema: EventSchema, new_schema: EventSchema) -> CompatibilityResult:
        """Determine compatibility level between old and new schema.

        Rules:
        - Adding a field with a default -> BACKWARD compatible
        - Adding a required field without default -> BREAKING
        - Removing a field -> FORWARD compatible but BACKWARD breaking
        - Renaming a field -> BREAKING (old name disappears)
        - Changing a field type -> BREAKING
        - No changes -> FULL
        """
        issues: list[str] = []
        backward_ok = True
        forward_ok = True

        old_fields = set(old_schema.fields.keys())
        new_fields = set(new_schema.fields.keys())

        added = new_fields - old_fields
        removed = old_fields - new_fields
        common = old_fields & new_fields

        # Check added fields
        for f in sorted(added):
            if f in new_schema.defaults:
                issues.append(
                    f"Added field '{f}' with default={new_schema.defaults[f]!r} (backward-compatible)"
                )
                # Old readers won't know about this field -> forward breaks
                forward_ok = False
            elif f in new_schema.required_fields:
                issues.append(
                    f"Added required field '{f}' without default (BREAKING)"
                )
                backward_ok = False
                forward_ok = False
            else:
                # Optional field without explicit default — still backward compatible
                issues.append(
                    f"Added optional field '{f}' (backward-compatible)"
                )
                forward_ok = False

        # Check removed fields
        for f in sorted(removed):
            issues.append(
                f"Removed field '{f}' (forward-compatible for old readers, backward-breaking)"
            )
            backward_ok = False

        # Check type changes on common fields
        for f in sorted(common):
            if old_schema.fields[f] != new_schema.fields[f]:
                issues.append(
                    f"Changed type of '{f}': {old_schema.fields[f]} -> {new_schema.fields[f]} (BREAKING)"
                )
                backward_ok = False
                forward_ok = False

        # Determine overall level
        if not issues:
            return CompatibilityResult(level=CompatibilityLevel.FULL, issues=["No changes"])

        if backward_ok and forward_ok:
            level = CompatibilityLevel.FULL
        elif backward_ok and not forward_ok:
            level = CompatibilityLevel.BACKWARD
        elif not backward_ok and forward_ok:
            level = CompatibilityLevel.FORWARD
        else:
            level = CompatibilityLevel.BREAKING

        return CompatibilityResult(level=level, issues=issues)
