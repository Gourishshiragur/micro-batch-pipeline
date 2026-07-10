from pipeline.audit_logger import make_audit_record

def test_audit_record():
    r=make_audit_record("b1","bronze","SUCCESS",10)
    assert r["batch_id"]=="b1"
    assert r["row_count"]==10
    assert r["recorded_at"]
