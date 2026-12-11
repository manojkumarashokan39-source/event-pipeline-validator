import pandas as pd
from pipeline.validator import EventPipelineValidator


def test_pipeline_validation():
    raw = pd.DataFrame([
        {"event_id": "e1", "customer_id": "c1", "amount_cents": 1000, "currency": "USD", "timestamp": "2026-12-11T10:00:00Z"},
        {"event_id": "e2", "customer_id": "c1", "amount_cents": 1200, "currency": "USD", "timestamp": "2026-12-11T10:01:00Z"},
        {"event_id": "e3", "customer_id": "c1", "amount_cents": 1500, "currency": "USD", "timestamp": "2026-12-11T10:02:00Z"},
        {"event_id": "e4", "customer_id": "c2", "amount_cents": -500, "currency": "BTC", "timestamp": "2026-12-11T10:03:00Z"},
    ])
    report = EventPipelineValidator().run(raw)
    assert len(report.valid_records) == 3
    assert len(report.rejected_records) == 1
    assert len(report.velocity_alerts) == 1
