"""从持久启动、转移和结果证据独立回放每项操作。"""

from ..control import limits
from ..execution import lifecycle, models
from ..values import digest, json_value
from .authorities import exactly, issue


def merged_events(parts):
    names = ("job-reserved", "job-claimed", "job-transition", "job-done")
    return sorted((item for kind in names for item in parts.get(kind, ())), key=lambda item: item["ordinal"])


def replay(row, parts, attempts):
    state, generation, changed = None, 0, None
    latest = None
    failure = None
    for item in merged_events(parts):
        facts, now = item["facts"], item["at"]
        kind = item["kind"]
        if kind == "job-reserved":
            if state is not None:
                return "duplicate_reservation"
            state = "reserved"
        elif kind == "job-claimed":
            generation += 1
            if state != "reserved" or facts["generation"] != generation or generation > lifecycle.MAX_ATTEMPTS:
                return "claim_order"
            attempt = attempts.get(generation)
            if not attempt or (attempt["worker"], attempt["claimed"], attempt["until"], attempt["fence_hash"]) != (
                item["actor"], now, facts["until"], facts["fence_hash"],
            ):
                return "claim_evidence"
            if not now < attempt["until"] <= row["deadline"]:
                return "claim_scope"
            latest = attempt
            state = "working"
        elif kind == "job-transition":
            target = facts["to"]
            if target == "reserved" and state == "suspended":
                if facts["reason"] != "scope_resumed" or facts["attempts"] != generation:
                    return "resume"
                state, failure = "reserved", None
                changed = now
                continue
            from_suspended = state == "suspended"
            if (state not in lifecycle.ACTIVE + lifecycle.SUSPENDED or state != facts["from"]
                    or facts["attempts"] != generation
                    or target not in {"reserved", "expired", "failed", "stopped", "suspended"}):
                return "transition"
            if target == "suspended":
                # 排队占位直接暂停；正在执行的工作围栏超时时由回收转入暂停并关闭代次。
                if facts["reason"] != "scope_suspended" or state not in lifecycle.ACTIVE:
                    return "suspension"
                if state == "working" and (latest["ended"], latest["outcome"]) != (now, facts["reason"]):
                    return "attempt_close"
            elif state == "working" and (latest["ended"], latest["outcome"]) != (now, facts["reason"]):
                return "attempt_close"
            if target in {"reserved", "failed"}:
                exhausted = generation >= lifecycle.MAX_ATTEMPTS
                if state != "working" or (target == "failed") != exhausted:
                    return "recovery"
                if facts["reason"] == "claim_expired":
                    if latest["until"] > now:
                        return "recovery_time"
                elif facts["reason"] != "worker_yield" or item["actor"] != latest["worker"] or latest["until"] <= now:
                    return "recovery_authority"
            if target == "expired":
                if from_suspended:
                    # 恢复裁定时，授权或时限已失效的暂停工单只能转终态重新申请。
                    if facts["reason"] != "scope_recovery_lapsed":
                        return "expiration"
                elif facts["reason"] not in {"grant_time", "job_deadline"} or now < row["deadline"]:
                    return "expiration"
            elif target == "stopped":
                if facts["reason"] not in {"grant_closed", "peer_closed", "bench_closed", "window_closed", "partner_canceled"}:
                    return "stop_reason"
                expected_actor = row["peer"] if facts["reason"] == "partner_canceled" else "scheduler"
                if item["actor"] != expected_actor:
                    return "stop_authority"
            # 回到排队会清空 failure；暂停占位保留 scope_suspended 作为可核对的处置原因。
            failure = None if target == "reserved" else facts["reason"]
            state = target
        else:
            if (state != "working" or facts["generation"] != generation or now >= latest["until"]
                    or item["actor"] != latest["worker"] or (latest["ended"], latest["outcome"]) != (now, "done")):
                return "completion"
            state = "done"
        changed = now
    if (state, generation, changed) != (row["state"], row["attempts"], row["changed"]) or len(attempts) != generation:
        return "head"
    if failure != row["failure"]:
        return "terminal_reason"
    if state == "working":
        if (row["worker"], row["fence"], row["claim_until"]) != (
            latest["worker"], latest["fence_hash"], latest["until"],
        ) or latest["ended"] is not None:
            return "fence"
    elif any(row[key] is not None for key in ("worker", "fence", "claim_until")):
        return "fence_leak"
    return None


def jobs(db, events):
    holding, totals = {}, {}
    for row in db.execute(
        """SELECT j.*,t.issued,t.until,t.peer AS ticket_peer,t.grant_code AS ticket_grant,
                  r.quota,r.limits,r.operation AS grant_operation,s.bench AS grant_bench,b.parallel,b.adapter
           FROM jobs j JOIN tickets t ON j.ticket=t.nonce JOIN requests r ON r.code=j.grant_code
           JOIN slots s ON s.code=r.slot JOIN benches b ON b.code=j.bench ORDER BY j.number"""
    ):
        label, key, bench = str(row["number"]), row["grant_code"], row["bench"]
        parts = events.get(label, {})
        reserved = exactly(parts, "job-reserved", row["peer"])
        arguments = json_value(row["args"])
        if not reserved or reserved["at"] != row["submitted"] or reserved["facts"] != {
            "grant": key, "ticket": row["ticket"], "args_hash": row["args_hash"],
            "deadline": row["deadline"], "call": row["call"],
        }:
            yield issue("job", label, "reservation")
        if (row["grant_code"], row["peer"], row["bench"], row["operation"]) != (
            row["ticket_grant"], row["ticket_peer"], row["grant_bench"], row["grant_operation"],
        ) or not row["issued"] <= row["submitted"] < row["deadline"] <= row["until"]:
            yield issue("job", label, "scope")
        if arguments != models.normalize(row["adapter"], row["operation"], arguments) or digest(arguments) != row["args_hash"]:
            yield issue("job", label, "input")
        limits.authorize_args(row["operation"], json_value(row["limits"]), arguments)
        attempts = {attempt["generation"]: attempt for attempt in db.execute(
            "SELECT * FROM attempts WHERE job=? ORDER BY generation", (row["number"],)
        )}
        error = replay(row, parts, attempts)
        if error:
            yield issue("job", label, error)
        ended = exactly(parts, "job-done")
        if row["state"] == "done":
            computed = models.evaluate(row["adapter"], row["operation"], arguments)
            if (not ended or ended["facts"].get("result_hash") != digest(computed) or row["result"] is None
                    or json_value(row["result"]) != computed or row["failure"] is not None):
                yield issue("job", label, "result")
        elif row["result"] is not None or ended:
            yield issue("job", label, "unexpected_result")
        if row["state"] in lifecycle.ACTIVE:
            holding[bench] = holding.get(bench, 0) + 1
            if holding[bench] > row["parallel"]:
                yield issue("bench", bench, "capacity")
        totals[key] = totals.get(key, 0) + 1
        if totals[key] > row["quota"]:
            yield issue("grant", key, "quota")


def alerts(db, events):
    for row in db.execute("SELECT a.*,j.state,j.failure,j.changed FROM alerts a JOIN jobs j ON j.number=a.job"):
        number = str(row["ordinal"])
        parts = events.get(number, {})
        opened = (row["state"] == "failed" and row["reason"] == row["failure"] and row["opened"] == row["changed"])
        if not opened:
            yield issue("alert", number, "job")
        take = exactly(parts, "alert-assigned")
        close = exactly(parts, "alert-resolved")
        if bool(take) != bool(row["assigned"]) or (take and (take["actor"], take["at"] >= row["opened"]) != (row["assigned"], True)):
            yield issue("alert", number, "assignment")
        if bool(close) != (row["resolved"] is not None) or close and (
            close["actor"], close["at"], close["facts"].get("note"), close["facts"].get("job")
        ) != (row["assigned"], row["resolved"], row["resolution"], row["job"]):
            yield issue("alert", number, "resolution")
    missing = db.execute("""SELECT j.number FROM jobs j LEFT JOIN alerts a ON j.number=a.job
                            WHERE j.state='failed' AND a.job IS NULL""")
    for row in missing:
        yield issue("job", str(row["number"]), "missing_alert")


def references(db, events):
    for row in db.execute("SELECT * FROM idempotence ORDER BY peer,reference"):
        subject = row["peer"] + "/" + row["reference"]
        cached = exactly(events.get(subject, {}), "request-committed", row["peer"])
        if not cached or cached["at"] != row["submitted"] or (
            cached["facts"]["incoming"], cached["facts"]["result_hash"]
        ) != (row["incoming"], digest(json_value(row["result"]))):
            yield issue("reference", subject, "replay_binding")


def suspensions(db, events):
    """独立回放暂停轮次、失败归属、有限诊断许可和自检结果。"""
    from ..execution import suspension as policy

    scopes = {}
    for row in db.execute("SELECT * FROM suspensions ORDER BY round"):
        label = f"{row['bench']}/{row['operation']}"
        scopes[row["round"]] = label
        parts = events.get(label, {})
        openings = [item for item in parts.get("scope-suspended", ())
                    if item["facts"].get("round") == row["round"]]
        opened = openings[0] if len(openings) == 1 else None
        if not opened or opened["at"] != row["opened"]:
            yield issue("suspension", label, "opening")
            continue
        held_events = [item for item in parts.get("scope-jobs-held", ())
                       if item["facts"].get("round") == row["round"]]
        held = held_events[0] if len(held_events) == 1 else None
        recoveries = [item for item in parts.get("scope-recovered", ())
                      if item["facts"].get("round") == row["round"]]
        failures = db.execute("SELECT * FROM scope_failures WHERE round=? ORDER BY job", (row["round"],)).fetchall()
        if len(failures) != opened["facts"].get("failures") or len(failures) < policy.FAILURE_LIMIT:
            yield issue("suspension", label, "failure_count")
        for failure in failures:
            job = db.execute("SELECT * FROM jobs WHERE number=?", (failure["job"],)).fetchone()
            if (job is None or job["state"] != "failed" or job["bench"] != row["bench"]
                    or job["operation"] != row["operation"] or failure["seen"] != job["changed"]):
                yield issue("suspension", label, "failure_attribution")
        if not held:
            yield issue("suspension", label, "held_event")
        else:
            # 本轮暂停生效那一刻被转为 suspended 的工单（按轮次开启时刻界定，不混入其他轮次）。
            suspended_numbers = [
                item["number"] for item in db.execute(
                    """SELECT j.number FROM jobs j JOIN journal e ON e.subject=CAST(j.number AS TEXT)
                       WHERE j.bench=? AND j.operation=? AND e.kind='job-transition'
                         AND json_extract(e.facts,'$.to')='suspended' AND e.at=?
                       ORDER BY j.number""",
                    (row["bench"], row["operation"], row["opened"]),
                ).fetchall()
            ]
            if held["facts"].get("suspended") != suspended_numbers:
                yield issue("suspension", label, "held_disposition")
        if row["recovered"] is None:
            if not db.execute(
                "SELECT 1 FROM suspensions WHERE bench=? AND operation=? AND recovered IS NULL",
                (row["bench"], row["operation"]),
            ).fetchone():
                yield issue("suspension", label, "active_state")
        else:
            recovered = recoveries[0] if len(recoveries) == 1 else None
            if (not recovered or recovered["at"] != row["recovered"]
                    or recovered["actor"] != row["approver"]):
                yield issue("suspension", label, "recovery")
            else:
                passed = db.execute(
                    "SELECT ordinal FROM diagnostics WHERE round=? AND passed=1", (row["round"],)
                ).fetchall()
                if not any(item["ordinal"] == recovered["facts"].get("diagnosis") for item in passed):
                    yield issue("suspension", label, "recovery_diagnosis")
    # 每条失败记录都必须源自真实 failed 工单，归属轮次必须存在。
    for failure in db.execute("SELECT * FROM scope_failures ORDER BY job"):
        job = db.execute("SELECT state,changed FROM jobs WHERE number=?", (failure["job"],)).fetchone()
        if job is None or job["state"] != "failed" or failure["seen"] != job["changed"]:
            yield issue("scope_failure", str(failure["job"]), "source")
        if failure["round"] is not None and failure["round"] not in scopes:
            yield issue("scope_failure", str(failure["job"]), "round")
    # 一轮暂停同时至多一张生效许可；许可和自检都要有对应事件且相互绑定。
    for permit in db.execute("SELECT * FROM diagnosis_permits ORDER BY nonce"):
        label = scopes.get(permit["round"], str(permit["round"]))
        parts = events.get(label, {})
        issued = [item for item in parts.get("diagnosis-permitted", ())
                  if item["facts"].get("permit") == permit["nonce"]]
        if len(issued) != 1 or issued[0]["actor"] != permit["peer"] or issued[0]["at"] != permit["opened"]:
            yield issue("permit", label, "issue")
        if not permit["opened"] < permit["until"] <= permit["opened"] + policy.PERMIT_SECONDS:
            yield issue("permit", label, "window")
        if db.execute(
            "SELECT count(*) FROM diagnosis_permits WHERE round=? AND closed IS NULL AND until>?",
            (permit["round"], permit["opened"]),
        ).fetchone()[0] > 1:
            yield issue("permit", label, "concurrent")
    for report in db.execute("SELECT * FROM diagnostics ORDER BY ordinal"):
        label = scopes.get(report["round"], str(report["round"]))
        parts = events.get(label, {})
        run = [item for item in parts.get("diagnosis-run", ())
               if item["facts"].get("ordinal") == report["ordinal"]]
        if len(run) != 1 or run[0]["actor"] != report["peer"] or run[0]["at"] != report["at"]:
            yield issue("diagnosis", str(report["ordinal"]), "run")
        permit = db.execute("SELECT * FROM diagnosis_permits WHERE nonce=?", (report["permit"],)).fetchone()
        if (not permit or permit["round"] != report["round"] or permit["peer"] != report["peer"]
                or permit["closed"] != report["at"] or permit["check_kind"] != report["kind"]):
            yield issue("diagnosis", str(report["ordinal"]), "permit")
        stored = json_value(report["output"])
        if stored.get("kind") != report["kind"] or bool(stored.get("passed")) != bool(report["passed"]):
            yield issue("diagnosis", str(report["ordinal"]), "output")
