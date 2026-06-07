"""Data-quality rule engine.

Rules are declared in ``conf/dq_rules.csv`` (not in code) so analysts can add or
tune checks without a redeploy. Each rule is a boolean Spark SQL expression that
a *good* record must satisfy. Records satisfying every rule flow to the clean
silver table; records failing one or more are routed to a quarantine table,
tagged with exactly which rules they broke, for later inspection.
"""
from __future__ import annotations

import csv
import os
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class DQRule:
    rule_name: str
    column: str
    expression: str
    description: str


def load_rules(path: str) -> list[DQRule]:
    """Load DQ rules from a CSV file (rule_name,column,expression,description)."""
    if not os.path.exists(path):
        raise FileNotFoundError(f"DQ rules file not found: {path}")
    with open(path, newline="", encoding="utf-8") as fh:
        rules = [
            DQRule(
                rule_name=row["rule_name"].strip(),
                column=row["column"].strip(),
                expression=row["expression"].strip(),
                description=row["description"].strip(),
            )
            for row in csv.DictReader(fh)
        ]
    if not rules:
        raise ValueError(f"No DQ rules parsed from {path}")
    return rules


def _failure_array(rules: list[DQRule]) -> Column:
    """Build an array column naming every rule the row violates (empty if clean)."""
    flags = [
        F.when(~F.expr(rule.expression), F.lit(rule.rule_name))
        for rule in rules
    ]
    # array_compact drops the NULLs produced by rules that passed.
    return F.array_compact(F.array(*flags))


def split_quarantine(df: DataFrame, rules: list[DQRule]) -> tuple[DataFrame, DataFrame]:
    """Split ``df`` into (clean, quarantined) DataFrames based on ``rules``.

    The quarantined frame keeps the original columns plus ``dq_failures`` (the
    list of broken rule names) and ``quarantined_at`` for auditability.
    """
    tagged = df.withColumn("dq_failures", _failure_array(rules))
    clean = tagged.filter(F.size("dq_failures") == 0).drop("dq_failures")
    quarantined = (
        tagged.filter(F.size("dq_failures") > 0)
        .withColumn("quarantined_at", F.current_timestamp())
    )
    return clean, quarantined
