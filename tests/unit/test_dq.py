"""Unit tests for the CSV-driven DQ rule engine."""
import os

import pytest

from turbine_pipeline.dq import DQRule, load_rules, split_quarantine

pytestmark = pytest.mark.unit

CONF = os.path.join(os.path.dirname(__file__), "..", "..", "conf", "dq_rules.csv")

RULES = [
    DQRule("valid_turbine_id", "turbine_id", "turbine_id BETWEEN 1 AND 15", ""),
    DQRule(
        "power_in_range",
        "power_output",
        "power_output IS NULL OR power_output BETWEEN 0 AND 10",
        "",
    ),
]


def _rows(spark):
    return spark.createDataFrame(
        [
            (1, 3.0),  # clean
            (99, 3.0),  # bad turbine id
            (2, -5.0),  # negative power
            (3, None),  # null power -> still clean (imputed later)
            (42, 50.0),  # fails both rules
        ],
        ["turbine_id", "power_output"],
    )


def test_load_rules_from_project_csv():
    rules = load_rules(os.path.abspath(CONF))
    names = {r.rule_name for r in rules}
    assert "valid_timestamp" in names
    assert "power_output_in_range" in names
    assert all(r.expression for r in rules)


def test_split_routes_clean_and_quarantine(spark):
    clean, quarantined = split_quarantine(_rows(spark), RULES)
    clean_ids = sorted(r.turbine_id for r in clean.collect())
    assert clean_ids == [1, 3]  # null power passes, gets imputed downstream
    assert quarantined.count() == 3
    assert "dq_failures" in quarantined.columns
    assert "quarantined_at" in quarantined.columns


def test_quarantine_records_every_broken_rule(spark):
    _, quarantined = split_quarantine(_rows(spark), RULES)
    failures = {
        row.turbine_id: sorted(row.dq_failures) for row in quarantined.collect()
    }
    assert failures[99] == ["valid_turbine_id"]
    assert failures[2] == ["power_in_range"]
    assert failures[42] == ["power_in_range", "valid_turbine_id"]
