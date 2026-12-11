import sqlite3
from dataclasses import dataclass
import pandas as pd


@dataclass
class ValidationReport:
    valid_records: pd.DataFrame
    rejected_records: pd.DataFrame
    velocity_alerts: pd.DataFrame


class EventPipelineValidator:
    REQUIRED_COLUMNS = {"event_id", "customer_id", "amount_cents", "currency", "timestamp"}
    ALLOWED_CURRENCIES = {"USD", "EUR", "INR", "GBP"}

    def validate_batch(self, df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
        missing_cols = self.REQUIRED_COLUMNS - set(df.columns)
        if missing_cols:
            raise ValueError(f"Schema drift detected. Missing columns: {sorted(missing_cols)}")
        work = df.copy()
        reasons = pd.Series("", index=work.index)
        reasons = reasons.mask(work[list(self.REQUIRED_COLUMNS)].isnull().any(axis=1), reasons + "NULL_FIELD;")
        reasons = reasons.mask(work.duplicated(subset=["event_id"], keep="first"), reasons + "DUPLICATE_EVENT;")
        reasons = reasons.mask(pd.to_numeric(work["amount_cents"], errors="coerce").fillna(-1) <= 0, reasons + "INVALID_AMOUNT;")
        reasons = reasons.mask(~work["currency"].isin(self.ALLOWED_CURRENCIES), reasons + "UNSUPPORTED_CURRENCY;")
        work["rejection_reason"] = reasons.str.strip(";")
        return work[work["rejection_reason"] == ""].drop(columns=["rejection_reason"]).copy(), work[work["rejection_reason"] != ""].copy()

    def load_and_detect_velocity_anomalies(self, valid_df: pd.DataFrame, threshold_events: int = 3) -> pd.DataFrame:
        conn = sqlite3.connect(":memory:")
        valid_df.to_sql("customer_events", conn, index=False, if_exists="replace")
        query = """
        WITH windowed AS (
            SELECT event_id, customer_id, amount_cents, timestamp,
                   COUNT(*) OVER (PARTITION BY customer_id ORDER BY unixepoch(timestamp) RANGE BETWEEN 300 PRECEDING AND CURRENT ROW) AS events_in_5min
            FROM customer_events
        )
        SELECT * FROM windowed WHERE events_in_5min >= ?;
        """
        alerts = pd.read_sql_query(query, conn, params=(threshold_events,))
        conn.close()
        return alerts

    def run(self, raw_df: pd.DataFrame) -> ValidationReport:
        valid, rejected = self.validate_batch(raw_df)
        return ValidationReport(valid, rejected, self.load_and_detect_velocity_anomalies(valid))
