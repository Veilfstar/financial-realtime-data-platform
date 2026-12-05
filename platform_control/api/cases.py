"""State transitions and append-only audit for synthetic alert review."""

import os
from contextlib import closing
from uuid import NAMESPACE_URL, uuid5

import pymysql
from fastapi import HTTPException


TRANSITIONS = {"OPEN": {"IN_REVIEW"}, "IN_REVIEW": {"CONFIRMED", "DISMISSED"},
               "CONFIRMED": {"CLOSED"}, "DISMISSED": {"CLOSED"}, "CLOSED": set()}


def alert_exists(alert_id):
    with closing(pymysql.connect(host="doris", port=9030, user="financial_reader",
                                 password=os.environ["DORIS_READER_PASSWORD"], database="financial_rt",
                                 connect_timeout=5, read_timeout=10)) as engine, engine.cursor() as cursor:
        cursor.execute("SELECT 1 FROM dwd_fraud_alert_detail WHERE alert_id=%s LIMIT 1", (alert_id,))
        return cursor.fetchone() is not None


def append_action(db, case_id, alert_id, revision, state, actor, reason=None):
    db.execute("INSERT INTO risk.case_action (case_id,revision,actor,action) VALUES (%s,%s,%s,%s)",
               (case_id, revision, actor, state))
    event_id = f"{case_id}:{revision}"
    db.execute("""
        INSERT INTO risk.case_event (event_id,case_id,alert_id,revision,state,reason_code,provenance)
        VALUES (%s,%s,%s,%s,%s,%s,'synthetic_case_review')
    """, (event_id, str(case_id), alert_id, revision, state, reason))


def open_case(db, alert_id, actor):
    if not alert_exists(alert_id):
        raise HTTPException(404, "Alert was not found in the serving warehouse")
    case_id = uuid5(NAMESPACE_URL, f"financial-card-case:{alert_id}")
    created = db.execute("""
        INSERT INTO risk.risk_case (case_id,state,revision) VALUES (%s,'OPEN',0)
        ON CONFLICT DO NOTHING RETURNING case_id
    """, (case_id,)).fetchone()
    if created:
        db.execute("INSERT INTO risk.case_alert_link (alert_id,case_id) VALUES (%s,%s)", (alert_id, case_id))
        append_action(db, case_id, alert_id, 0, "OPEN", actor)
    return read_case(db, case_id)


def read_case(db, case_id):
    row = db.execute("""
        SELECT c.case_id,l.alert_id,c.state,c.revision FROM risk.risk_case c JOIN risk.case_alert_link l USING (case_id)
        WHERE c.case_id=%s
    """, (case_id,)).fetchone()
    if row is None:
        raise HTTPException(404, "Case is not registered")
    return {"case_id": str(row[0]), "alert_id": row[1], "state": row[2], "revision": row[3]}


def transition(db, case_id, state, reason, revision, actor):
    previous = db.execute("SELECT state,revision FROM risk.risk_case WHERE case_id=%s FOR UPDATE",
                          (case_id,)).fetchone()
    if previous is None:
        raise HTTPException(404, "Case is not registered")
    if previous[1] != revision or state not in TRANSITIONS[previous[0]]:
        raise HTTPException(409, "Case revision or transition does not match current state")
    alert_id = read_case(db, case_id)["alert_id"]
    verdict = state in {"CONFIRMED", "DISMISSED"}
    if verdict != bool(reason):
        raise HTTPException(422, "Provide a reason code only for confirmation or dismissal")
    if verdict:
        db.execute("INSERT INTO risk.case_feedback (case_id,verdict,reason_code) VALUES (%s,%s,%s)",
                   (case_id, state, reason))
    db.execute("UPDATE risk.risk_case SET state=%s, revision=revision+1 WHERE case_id=%s", (state, case_id))
    append_action(db, case_id, alert_id, revision + 1, state, actor, reason)
    return read_case(db, case_id)
