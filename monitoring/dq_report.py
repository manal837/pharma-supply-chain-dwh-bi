"""Data-quality report from the audit tables: processed / valid / invalid / duplicate / missing / quality % / top rejection reasons."""
import sys
import pandas as pd
from ingestion import db
from config import settings


def build(pg=None):
    pg = pg or db.connect()
    summary = pd.read_sql("""
        SELECT domain, count(*) FILTER (WHERE status='SUCCESS') AS loads, sum(rows_read) AS rows_processed, sum(rows_valid) AS valid_rows,
               sum(rows_rejected) AS rejected_rows, sum(rows_duplicate) AS duplicate_rows, sum(rows_warned) AS warning_rows,
               round(100.0 * sum(rows_valid) / NULLIF(sum(rows_raw_new), 0), 3) AS quality_pct
        FROM meta.batch_log WHERE status='SUCCESS' GROUP BY domain ORDER BY domain""", pg)
    reasons = pd.read_sql("SELECT domain, primary_reason AS rejection_reason, count(*) AS rows FROM quarantine.rejected_records GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 20", pg)
    warn = pd.read_sql("""SELECT domain, rule, severity, sum(rows_checked) AS rows_checked, sum(rows_failed) AS rows_failed FROM meta.dq_results
                          GROUP BY 1, 2, 3 HAVING sum(rows_failed) > 0 ORDER BY 5 DESC""", pg)
    rules = pd.read_sql("SELECT domain, count(DISTINCT rule) AS rules_evaluated FROM meta.dq_results GROUP BY 1 ORDER BY 1", pg)
    missing = pd.read_sql("""SELECT domain, column_name, sum(null_count) AS null_count, sum(rows_checked) AS rows_checked,
                             round(100.0 * sum(null_count) / sum(rows_checked), 2) AS null_pct FROM meta.dq_missing GROUP BY 1, 2 HAVING sum(null_count) > 0
                             ORDER BY 3 DESC""", pg)
    qopen = pd.read_sql("SELECT domain, status, count(*) AS rows FROM quarantine.rejected_records GROUP BY 1, 2", pg)
    return dict(summary=summary, reasons=reasons, warnings=warn, rules=rules, missing=missing, quarantine=qopen)


def to_markdown(r):
    t = settings.RULES["dq_min_quality_pct"]
    out = ["# Data quality report", "", f"Quality % = valid rows / new (non-duplicate) raw rows. Alert threshold: {t}%.", "", "## Load summary", r["summary"].to_markdown(index=False), "",
           "## Rules evaluated per domain", r["rules"].to_markdown(index=False), "",
           "## Top rejection reasons (quarantine)", (r["reasons"].to_markdown(index=False) if len(r["reasons"]) else "_No rejected records._"), "",
           "## Rules with failures (reject + warning)", (r["warnings"].to_markdown(index=False) if len(r["warnings"]) else "_No rule produced a failure._"), "",
           "## Missing values (columns with nulls)", r["missing"].to_markdown(index=False), "",
           "_Note: 'None' text values are legitimate categories and are not counted as missing._"]
    return "\n".join(out)


if __name__ == "__main__":
    rep = build(); md = to_markdown(rep)
    settings.ROOT.joinpath("reports").mkdir(exist_ok=True)
    (settings.ROOT / "reports" / "data_quality_report.md").write_text(md)
    print(md[:1500])
