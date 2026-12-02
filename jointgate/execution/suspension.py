"""按联调台与操作维度的局部暂停、有限诊断和带审批的恢复。

暂停只针对确有多次独立失败的一类合成操作，同一联调台上的其他操作照常办理。
每一轮暂停独立编号：诊断许可和自检结果都绑定本轮，旧报告或晚到的旧工作结果
不能解除本轮暂停，一次通过也不会扩大到同台的其他范围。
"""

import secrets

from ..control import approvals, directory
from ..values import hexadecimal, human, ident, integer, json_bytes, object_value, refuse
from . import lifecycle, models

# 同一范围累计两次无归属的独立失败即触发值班暂停规则。
FAILURE_LIMIT = 2
# 一次有限诊断许可最长 60 秒，且一轮暂停同时只允许一张未关闭许可。
PERMIT_SECONDS = 60


def active_round(db, bench, operation):
    return db.execute(
        "SELECT * FROM suspensions WHERE bench=? AND operation=? AND recovered IS NULL ORDER BY round DESC LIMIT 1",
        (bench, operation),
    ).fetchone()


def admission_blocked(db, bench, operation):
    """新办件准入：返回当前生效的暂停轮次，没有则为 None。"""
    return active_round(db, bench, operation)


def held_jobs(db, round_row):
    return db.execute(
        "SELECT * FROM jobs WHERE bench=? AND operation=? AND state IN ('reserved','working') ORDER BY number",
        (round_row["bench"], round_row["operation"]),
    ).fetchall()


def suspend_held(db, journal, now, round_row):
    """暂停生效时对已经占位的工单给出明确处置：排队工单和围栏已超时的在飞工单
    一并转为暂停终态并释放位置；围栏仍有效的在飞工作不被打断，按原围栏继续。"""
    stopped = []
    for slot in held_jobs(db, round_row):
        if slot["state"] == "reserved" or (
            slot["state"] == "working" and slot["claim_until"] <= now
        ):
            lifecycle.transition(db, journal, now, slot, "suspended", "scope_suspended")
            stopped.append(slot["number"])
    return stopped


# 同一工作重领（多个执行代次）、工作器主动交回和合作方取消是不同事实：
# 只有围栏超时耗尽产生的独立失败才计入值班暂停规则，主动交回耗尽不暂停正常操作。
SUSPENSION_REASONS = frozenset({"claim_expired"})


def record_failure(db, journal, now, slot):
    """登记一次独立失败并按值班规则裁定是否开启新一轮暂停。

    同一工作的重领（多个执行代次）、工作器主动交回和合作方取消都不会进入暂停计数，
    因此不会把正常操作连带暂停。
    """
    if slot["failure"] not in SUSPENSION_REASONS:
        return None
    bench, operation = slot["bench"], slot["operation"]
    seen = db.execute("INSERT OR IGNORE INTO scope_failures(job,bench,operation,seen) VALUES(?,?,?,?)",
                      (slot["number"], bench, operation, now)).rowcount
    current = active_round(db, bench, operation)
    if current is not None:
        if seen:
            db.execute("UPDATE scope_failures SET round=? WHERE job=?", (current["round"], slot["number"]))
        return None
    unattributed = db.execute(
        "SELECT count(*) FROM scope_failures WHERE bench=? AND operation=? AND round IS NULL",
        (bench, operation),
    ).fetchone()[0]
    if unattributed < FAILURE_LIMIT:
        return None
    cursor = db.execute(
        "INSERT INTO suspensions(bench,operation,opened,trigger_job) VALUES(?,?,?,?)",
        (bench, operation, now, slot["number"]),
    )
    round_row = db.execute("SELECT * FROM suspensions WHERE round=?", (cursor.lastrowid,)).fetchone()
    db.execute("UPDATE scope_failures SET round=? WHERE bench=? AND operation=? AND round IS NULL",
               (round_row["round"], bench, operation))
    journal.record(db, now, "scheduler", "scope-suspended", f"{bench}/{operation}",
                   {"round": round_row["round"], "bench": bench, "operation": operation,
                    "trigger_job": slot["number"], "failures": unattributed})
    stopped = suspend_held(db, journal, now, round_row)
    journal.record(db, now, "scheduler", "scope-jobs-held", f"{bench}/{operation}",
                   {"round": round_row["round"], "suspended": stopped})
    return round_row


def scope_row(db, raw):
    object_value(raw, ("bench", "operation"))
    bench = directory.bench(db, raw["bench"])
    operation = ident(raw["operation"], "联调操作")
    if operation not in models.supported(bench["adapter"]):
        refuse("operation", "联调台不提供该操作")
    return bench, operation


def round_row(db, number):
    row = db.execute("SELECT * FROM suspensions WHERE round=?",
                     (integer(number, "暂停轮次", 1),)).fetchone()
    if row is None:
        refuse("unknown", "没有对应的暂停轮次")
    return row


def safety_for_scope(db, peer, bench_row):
    directory.role(peer, "safety")
    if peer.org == bench_row["org"]:
        refuse("role", "诊断须由资源机构以外的独立安全复核员办理")


def open_permit(db, peer, now, raw, journal):
    bench_row, operation = scope_row(db, raw)
    safety_for_scope(db, peer, bench_row)
    current = active_round(db, bench_row["code"], operation)
    if current is None:
        refuse("scope_open", "该范围当前没有生效中的暂停，无需诊断许可")
    existing = db.execute(
        "SELECT * FROM diagnosis_permits WHERE round=? AND closed IS NULL AND until>? ORDER BY opened DESC",
        (current["round"], now),
    ).fetchone()
    if existing is not None:
        refuse("permit_open", "本轮暂停已有一张生效中的有限诊断许可")
    nonce = secrets.token_hex(32)
    until = now + PERMIT_SECONDS
    kind = models.SELF_CHECK_KINDS[bench_row["adapter"]][0]
    db.execute(
        "INSERT INTO diagnosis_permits(nonce,round,peer,opened,until,check_kind) VALUES(?,?,?,?,?,?)",
        (nonce, current["round"], peer.code, now, until, kind),
    )
    journal.record(db, now, peer.code, "diagnosis-permitted", f"{bench_row['code']}/{operation}",
                   {"round": current["round"], "permit": nonce, "until": until, "check": kind})
    return {"round": current["round"], "permit": nonce, "until": until, "check": kind,
            "bench": bench_row["code"], "operation": operation}


def usable_permit(db, peer, now, nonce):
    value = hexadecimal(nonce)
    permit = db.execute("SELECT * FROM diagnosis_permits WHERE nonce=?", (value,)).fetchone()
    if permit is None:
        refuse("unknown", "诊断许可不存在")
    if permit["peer"] != peer.code:
        refuse("permit_identity", "诊断许可只限领取的安全复核员使用")
    if permit["closed"] is not None or now >= permit["until"]:
        refuse("permit_closed", "诊断许可已使用或已到期")
    return permit


def run_check(db, peer, now, raw, journal):
    directory.role(peer, "safety")
    object_value(raw, ("permit",))
    permit = usable_permit(db, peer, now, raw["permit"])
    current = round_row(db, permit["round"])
    if current["recovered"] is not None:
        refuse("scope_open", "本轮暂停已经恢复，许可不能再用于诊断")
    bench_row = directory.bench(db, current["bench"])
    if permit["check_kind"] not in models.SELF_CHECK_KINDS[bench_row["adapter"]]:
        refuse("diagnosis", "许可未约定可运行的合成自检")
    report = models.self_check(bench_row["adapter"], permit["check_kind"])
    cursor = db.execute(
        "INSERT INTO diagnostics(round,permit,peer,kind,passed,at,output) VALUES(?,?,?,?,?,?,?)",
        (current["round"], permit["nonce"], peer.code, permit["check_kind"], int(report["passed"]),
         now, json_bytes(report)),
    )
    db.execute("UPDATE diagnosis_permits SET closed=? WHERE nonce=?", (now, permit["nonce"]))
    journal.record(db, now, peer.code, "diagnosis-run", f"{current['bench']}/{current['operation']}",
                   {"round": current["round"], "permit": permit["nonce"], "ordinal": cursor.lastrowid,
                    "check": permit["check_kind"], "passed": bool(report["passed"]),
                    "result_hash": report["result_hash"]})
    return {"diagnosis": cursor.lastrowid, "round": current["round"], "passed": report["passed"],
            "check": permit["check_kind"], "report": report}


def current_pass(db, round_number):
    return db.execute(
        "SELECT * FROM diagnostics WHERE round=? AND passed=1 ORDER BY ordinal DESC LIMIT 1",
        (round_number,),
    ).fetchone()


def recover(db, peer, now, raw, journal):
    object_value(raw, ("round", "note"))
    current = round_row(db, raw["round"])
    bench_row = directory.bench(db, current["bench"])
    directory.role(peer, "steward")
    if peer.org != bench_row["org"]:
        refuse("role", "恢复审批须由联调台所属资源方的资源复核员办理")
    note = human(raw["note"], "恢复审批说明")
    if current["recovered"] is not None:
        refuse("scope_closed", "本轮暂停已经恢复")
    passed = current_pass(db, current["round"])
    if passed is None:
        refuse("diagnosis", "本轮暂停缺少有效的通过诊断，不能恢复")
    # 恢复只作用于本轮暂停的同一范围；诊断轮次不匹配时直接拒绝，旧报告无法复用。
    db.execute("UPDATE suspensions SET recovered=?,approver=?,note=? WHERE round=?",
               (now, peer.code, note, current["round"]))
    journal.record(db, now, peer.code, "scope-recovered", f"{current['bench']}/{current['operation']}",
                   {"round": current["round"], "diagnosis": passed["ordinal"], "note": note})
    revived, expired = release_held(db, journal, now, current)
    return {"round": current["round"], "bench": current["bench"], "operation": current["operation"],
            "recovered": now, "resumed": revived, "reapply": expired,
            "diagnosis": passed["ordinal"]}


def release_held(db, journal, now, current):
    """恢复后处置被暂停占位的工单：仍然符合当前资格的回到排队继续，
    授权或时限已失效的进入终态，只能由合作方重新申请。"""
    revived, expired = [], []
    rows = db.execute(
        "SELECT * FROM jobs WHERE bench=? AND operation=? AND state='suspended' ORDER BY number",
        (current["bench"], current["operation"]),
    ).fetchall()
    for slot in rows:
        grant = approvals.request(db, slot["grant_code"])
        if approvals.base_issue(grant, now) or slot["deadline"] <= now:
            lifecycle.transition(db, journal, now, slot, "expired", "scope_recovery_lapsed")
            expired.append(slot["number"])
        else:
            lifecycle.resume(db, journal, now, slot)
            revived.append(slot["number"])
    return revived, expired


def state_view(db, peer, now, raw, journal):
    object_value(raw, optional=("after", "limit", "bench", "operation", "state"))
    directory.role(peer, "steward", "safety")
    after, size = integer(raw.get("after", 0), "页起点"), integer(raw.get("limit", 20), "页长", 1, 40)
    where, values = ["s.round>?"], [after]
    if "bench" in raw:
        where.append("s.bench=?")
        values.append(ident(raw["bench"], "联调台"))
    if "operation" in raw:
        where.append("s.operation=?")
        values.append(ident(raw["operation"], "联调操作"))
    choice = raw.get("state", "all")
    if choice not in {"open", "recovered", "all"}:
        refuse("value", "暂停状态不在允许选项中")
    if choice == "open":
        where.append("s.recovered IS NULL")
    elif choice == "recovered":
        where.append("s.recovered IS NOT NULL")
    rows = db.execute(
        f"""SELECT s.*,b.org AS bench_org FROM suspensions s
            JOIN benches b ON b.code=s.bench
            WHERE {' AND '.join(where)} ORDER BY s.round LIMIT ?""", (*values, size + 1),
    ).fetchall()
    items = []
    for row in rows[:size]:
        # 资源复核员只看本机构联调台；独立安全复核员只看资源机构以外的范围。
        if peer.role == "steward" and peer.org != row["bench_org"]:
            continue
        if peer.role == "safety" and peer.org == row["bench_org"]:
            continue
        failures = db.execute(
            "SELECT job,seen FROM scope_failures WHERE round=? ORDER BY job", (row["round"],)
        ).fetchall()
        checks = db.execute(
            "SELECT ordinal,kind,passed,at FROM diagnostics WHERE round=? ORDER BY ordinal", (row["round"],)
        ).fetchall()
        held = db.execute(
            "SELECT count(*) FROM jobs WHERE bench=? AND operation=? AND state='suspended'",
            (row["bench"], row["operation"]),
        ).fetchone()[0]
        items.append({name: row[name] for name in
                      ("round", "bench", "operation", "opened", "recovered", "trigger_job", "approver", "note")}
                     | {"failures": [dict(item) for item in failures],
                        "diagnostics": [dict(item) for item in checks], "held": held})
    return {"items": items, "next": rows[size - 1]["round"] if len(rows) > size else None}
