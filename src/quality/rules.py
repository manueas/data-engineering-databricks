"""Composable Data Quality rules for Lakehouse gates and WAP audits."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

from src.config.settings import validate_sql_identifier


def validate_table_fqn(table_fqn: str) -> str:
    """Validate each dot-separated part of a catalog.schema.table FQN."""
    parts = table_fqn.split(".")
    if len(parts) != 3:
        raise ValueError(f"Expected 3-part table FQN, got '{table_fqn}'")
    return ".".join(validate_sql_identifier(part, label="table_fqn_part") for part in parts)


@dataclass(frozen=True)
class QualityRuleResult:
    """Outcome of evaluating a single DataQualityRule."""

    rule_name: str
    table_fqn: str
    passed: bool
    severity: str
    records_checked: int
    failed_records: int
    details: str
    metric_value: float = 0.0


class DataQualityRule(ABC):
    """Abstract base class for Spark-backed Data Quality rules."""

    def __init__(self, name: str, severity: str = "ERROR") -> None:
        if severity not in {"ERROR", "WARNING"}:
            raise ValueError(f"Invalid severity '{severity}'; expected ERROR or WARNING")
        self.name = name
        self.severity = severity

    @abstractmethod
    def evaluate(self, spark: Any, table_fqn: str) -> QualityRuleResult:
        """Evaluate the rule against the target Unity Catalog table."""


class RowCountRule(DataQualityRule):
    """Ensure a table has at least `min_rows` records."""

    def __init__(self, min_rows: int = 1, severity: str = "ERROR") -> None:
        super().__init__(name=f"row_count_gte_{min_rows}", severity=severity)
        self.min_rows = min_rows

    def evaluate(self, spark: Any, table_fqn: str) -> QualityRuleResult:
        safe_fqn = validate_table_fqn(table_fqn)
        row = spark.sql(f"SELECT COUNT(*) AS cnt FROM {safe_fqn}").first()  # noqa: S608 # nosec B608
        total = int(row["cnt"]) if row else 0
        passed = total >= self.min_rows
        return QualityRuleResult(
            rule_name=self.name,
            table_fqn=safe_fqn,
            passed=passed,
            severity=self.severity,
            records_checked=total,
            failed_records=0 if passed else 1,
            details=f"row_count={total} (min={self.min_rows})",
            metric_value=float(total),
        )


class SchemaRule(DataQualityRule):
    """Ensure all expected columns exist on the target table."""

    def __init__(self, expected_columns: tuple[str, ...], severity: str = "ERROR") -> None:
        super().__init__(name="schema_contract", severity=severity)
        self.expected_columns = expected_columns

    def evaluate(self, spark: Any, table_fqn: str) -> QualityRuleResult:
        safe_fqn = validate_table_fqn(table_fqn)
        actual_cols = set(spark.table(safe_fqn).columns)
        missing = [col for col in self.expected_columns if col not in actual_cols]
        passed = len(missing) == 0
        return QualityRuleResult(
            rule_name=self.name,
            table_fqn=safe_fqn,
            passed=passed,
            severity=self.severity,
            records_checked=len(self.expected_columns),
            failed_records=len(missing),
            details="all columns present" if passed else f"missing={','.join(missing)}",
            metric_value=float(len(missing)),
        )


class NullRatioRule(DataQualityRule):
    """Ensure null ratio of `column` does not exceed `max_null_ratio`."""

    def __init__(self, column: str, max_null_ratio: float = 0.0, severity: str = "ERROR") -> None:
        safe_col = validate_sql_identifier(column, label="column")
        super().__init__(name=f"null_ratio_{safe_col}", severity=severity)
        self.column = safe_col
        self.max_null_ratio = max_null_ratio

    def evaluate(self, spark: Any, table_fqn: str) -> QualityRuleResult:
        safe_fqn = validate_table_fqn(table_fqn)
        sql = (
            f"SELECT COUNT(*) AS total_cnt, "  # noqa: S608 # nosec B608
            f"SUM(CASE WHEN {self.column} IS NULL THEN 1 ELSE 0 END) AS null_cnt "
            f"FROM {safe_fqn}"
        )
        row = spark.sql(sql).first()
        total = int(row["total_cnt"]) if row else 0
        null_cnt = int(row["null_cnt"] or 0) if row else 0
        ratio = (null_cnt / total) if total > 0 else 0.0
        passed = ratio <= self.max_null_ratio
        return QualityRuleResult(
            rule_name=self.name,
            table_fqn=safe_fqn,
            passed=passed,
            severity=self.severity,
            records_checked=total,
            failed_records=null_cnt,
            details=f"null_ratio={ratio:.4f} (max={self.max_null_ratio:.4f})",
            metric_value=ratio,
        )


class UniquenessRule(DataQualityRule):
    """Ensure composite or single primary key has zero duplicate rows."""

    def __init__(self, key_columns: tuple[str, ...], severity: str = "ERROR") -> None:
        safe_cols = tuple(validate_sql_identifier(c, label="key_column") for c in key_columns)
        super().__init__(name=f"uniqueness_{'_'.join(safe_cols)}", severity=severity)
        self.key_columns = safe_cols

    def evaluate(self, spark: Any, table_fqn: str) -> QualityRuleResult:
        safe_fqn = validate_table_fqn(table_fqn)
        cols_csv = ", ".join(self.key_columns)
        sql = (
            f"SELECT COUNT(*) AS dup_groups FROM ("  # noqa: S608 # nosec B608
            f"SELECT {cols_csv} FROM {safe_fqn} GROUP BY {cols_csv} HAVING COUNT(*) > 1"
            f") t"
        )
        row = spark.sql(sql).first()
        dup_groups = int(row["dup_groups"]) if row else 0
        passed = dup_groups == 0
        return QualityRuleResult(
            rule_name=self.name,
            table_fqn=safe_fqn,
            passed=passed,
            severity=self.severity,
            records_checked=1,
            failed_records=dup_groups,
            details=f"duplicate_key_groups={dup_groups}",
            metric_value=float(dup_groups),
        )


class RangeRule(DataQualityRule):
    """Ensure numeric values stay within [min_value, max_value]."""

    def __init__(
        self,
        column: str,
        min_value: float | None = None,
        max_value: float | None = None,
        severity: str = "ERROR",
    ) -> None:
        safe_col = validate_sql_identifier(column, label="column")
        super().__init__(name=f"range_{safe_col}", severity=severity)
        self.column = safe_col
        self.min_value = min_value
        self.max_value = max_value

    def evaluate(self, spark: Any, table_fqn: str) -> QualityRuleResult:
        safe_fqn = validate_table_fqn(table_fqn)
        predicates: list[str] = []
        if self.min_value is not None:
            predicates.append(f"{self.column} < {float(self.min_value)}")
        if self.max_value is not None:
            predicates.append(f"{self.column} > {float(self.max_value)}")
        condition = " OR ".join(predicates) if predicates else "1 = 0"
        sql = (
            f"SELECT COUNT(*) AS total_cnt, "  # noqa: S608 # nosec B608
            f"SUM(CASE WHEN {self.column} IS NOT NULL "
            f"AND ({condition}) THEN 1 ELSE 0 END) AS bad_cnt "
            f"FROM {safe_fqn}"
        )
        row = spark.sql(sql).first()
        total = int(row["total_cnt"]) if row else 0
        bad = int(row["bad_cnt"] or 0) if row else 0
        passed = bad == 0
        return QualityRuleResult(
            rule_name=self.name,
            table_fqn=safe_fqn,
            passed=passed,
            severity=self.severity,
            records_checked=total,
            failed_records=bad,
            details=f"out_of_range={bad} bounds=[{self.min_value}, {self.max_value}]",
            metric_value=float(bad),
        )


class DomainRule(DataQualityRule):
    """Ensure categorical values belong to an allowed set."""

    def __init__(
        self,
        column: str,
        allowed_values: tuple[str, ...],
        allow_null: bool = False,
        severity: str = "ERROR",
    ) -> None:
        safe_col = validate_sql_identifier(column, label="column")
        super().__init__(name=f"domain_{safe_col}", severity=severity)
        self.column = safe_col
        self.allowed_values = allowed_values
        self.allow_null = allow_null

    def evaluate(self, spark: Any, table_fqn: str) -> QualityRuleResult:
        safe_fqn = validate_table_fqn(table_fqn)
        quoted = ", ".join("'" + v.replace("'", "''") + "'" for v in self.allowed_values)
        null_clause = "" if self.allow_null else f"{self.column} IS NULL OR "
        sql = (
            f"SELECT COUNT(*) AS total_cnt, "  # noqa: S608 # nosec B608
            f"SUM(CASE WHEN {null_clause}{self.column} "
            f"NOT IN ({quoted}) THEN 1 ELSE 0 END) AS bad_cnt "
            f"FROM {safe_fqn}"
        )
        row = spark.sql(sql).first()
        total = int(row["total_cnt"]) if row else 0
        bad = int(row["bad_cnt"] or 0) if row else 0
        return QualityRuleResult(
            rule_name=self.name,
            table_fqn=safe_fqn,
            passed=bad == 0,
            severity=self.severity,
            records_checked=total,
            failed_records=bad,
            details=f"invalid_domain_values={bad}",
            metric_value=float(bad),
        )


class ReferentialIntegrityRule(DataQualityRule):
    """Ensure every foreign key value exists in the target dimension table."""

    def __init__(
        self,
        column: str,
        ref_table_fqn: str,
        ref_column: str,
        allow_null: bool = False,
        severity: str = "ERROR",
    ) -> None:
        safe_col = validate_sql_identifier(column, label="column")
        safe_ref_col = validate_sql_identifier(ref_column, label="ref_column")
        safe_ref_table = validate_table_fqn(ref_table_fqn)
        name = f"fk_{safe_col}_to_{safe_ref_table.split('.')[-1]}"
        super().__init__(name=name, severity=severity)
        self.column = safe_col
        self.ref_table_fqn = safe_ref_table
        self.ref_column = safe_ref_col
        self.allow_null = allow_null

    def evaluate(self, spark: Any, table_fqn: str) -> QualityRuleResult:
        safe_fqn = validate_table_fqn(table_fqn)
        null_filter = f"AND f.{self.column} IS NOT NULL" if self.allow_null else ""
        sql = (
            f"SELECT COUNT(*) AS orphan_cnt FROM {safe_fqn} f "  # noqa: S608 # nosec B608
            f"LEFT ANTI JOIN {self.ref_table_fqn} d "
            f"ON f.{self.column} = d.{self.ref_column} "
            f"WHERE 1=1 {null_filter}"
        )
        row = spark.sql(sql).first()
        orphans = int(row["orphan_cnt"]) if row else 0
        return QualityRuleResult(
            rule_name=self.name,
            table_fqn=safe_fqn,
            passed=orphans == 0,
            severity=self.severity,
            records_checked=1,
            failed_records=orphans,
            details=f"orphan_fk_records={orphans} -> {self.ref_table_fqn}.{self.ref_column}",
            metric_value=float(orphans),
        )
