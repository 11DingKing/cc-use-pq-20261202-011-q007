"""局部暂停、有限诊断和带审批恢复的本地合成工作回放。

用同一联调台上的两类操作回放：多次独立超时失败只暂停确有疑点的一类操作，
同台另一类操作照常办理；诊断只运行约定的合成自检，恢复只认本轮有效结果。
"""

from jointgate.execution import worker

from support import Case


class Suspension(Case):
    def setup_scope(self, bench="sample-one", parallel=2, window_quota=12, grant_ends=800):
        self.bench = bench
        if bench != "sample-one":
            self.gate.local("add-bench", {"bench": bench, "org": "lab", "adapter": "sample-cell",
                                          "title": "宽台", "parallel": parallel})
        self.trial.window(bench=bench, operations=["read-sensors", "compare-batch"],
                          quota=window_quota, ends=self.now + 900)
        self.call("request-grant", {"grant": "g-read", "window": "morning", "operation": "read-sensors",
                                    "starts": self.now, "ends": self.now + grant_ends, "quota": 10,
                                    "purpose": "读样本"}, "pilot")
        self.call("request-grant", {"grant": "g-compare", "window": "morning", "operation": "compare-batch",
                                    "starts": self.now, "ends": self.now + grant_ends, "quota": 4,
                                    "purpose": "比批次"}, "pilot")
        for grant in ("g-read", "g-compare"):
            self.trial.approve(grant)
        self.compare_args = {"baseline": "baseline", "trial": "trial-alpha", "metric": "weight", "tolerance": 5}

    def timeout_failure(self, call, grant="g-read"):
        """领取并让围栏三次超时，返回 failed 工单号。"""
        ticket = self.trial.ticket(grant)
        job = self.trial.reserve(ticket, call)
        for _ in range(3):
            self.claim()
            self.advance(15)
        self.assertEqual(self.gate.local("sweep", {})["failed"], 1)
        return job["number"]

    def open_round(self):
        first = self.timeout_failure("failure-one")
        self.assertEqual(self.call("scope-state", {}, "reviewer")["items"], [])
        second = self.timeout_failure("failure-two")
        scopes = self.call("scope-state", {"state": "open"}, "reviewer")["items"]
        self.assertEqual(len(scopes), 1)
        self.assertEqual((scopes[0]["bench"], scopes[0]["operation"]), (self.bench, "read-sensors"))
        self.assertEqual([f["job"] for f in scopes[0]["failures"]], [first, second])
        return scopes[0]["round"]

    def diagnose(self, round_number, actor="reviewer"):
        permit = self.call("open-diagnosis",
                           {"bench": self.bench, "operation": "read-sensors"}, actor)
        self.assertEqual(permit["round"], round_number)
        return self.call("run-diagnosis", {"permit": permit["permit"]}, actor)

    def test_two_independent_timeout_failures_suspend_only_that_operation(self):
        self.setup_scope()
        round_number = self.open_round()
        # 受影响范围的新办件被拒，同台另一类操作照常办理。
        ticket = self.trial.ticket("g-read")
        with self.rejected("scope_suspended"):
            self.trial.reserve(ticket, "blocked-new")
        other = self.trial.reserve(self.trial.ticket("g-compare"), "compare-ok", self.compare_args)
        worker.once(self.gate, "other-worker")
        self.assertEqual(self.state(other["number"])["state"], "done")
        # 工作器领取跳过暂停范围，没有可领的排队工作。
        self.assertIsNone(self.gate.local("claim", {"worker": "idle"})["claim"])
        console = self.gate.local("console", {})["items"][0]
        self.assertEqual(console["suspended_scopes"],
                         [{"operation": "read-sensors", "round": round_number, "opened": console["suspended_scopes"][0]["opened"]}])
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_single_failure_worker_yield_and_cancel_do_not_suspend(self):
        self.setup_scope()
        # 工作器三次主动交回耗尽：进入 failed 但原因是 worker_yield，不计入暂停。
        ticket = self.trial.ticket("g-read")
        yielded = self.trial.reserve(ticket, "handed-back")
        for _ in range(3):
            claim = self.claim("yield-worker")
            self.gate.local("release-claim", self.attempt(claim))
        self.assertEqual(self.state(yielded["number"])["failure"], "worker_yield")
        # 合作方取消是另一个事实，也不暂停。
        canceled = self.trial.reserve(self.trial.ticket("g-read"), "called-off")
        self.call("cancel-job", {"job": canceled["number"]})
        self.assertEqual(self.state(canceled["number"])["state"], "stopped")
        # 同一关联号的安全重试只返回原工单，不产生新失败。
        self.assertTrue(self.trial.reserve(ticket, "handed-back")["repeated"])
        # 仅一次真实超时失败，不足以触发暂停规则。
        only = self.timeout_failure("one-timeout")
        self.assertEqual(self.call("scope-state", {}, "reviewer")["items"], [])
        with self.trial.database.transaction() as db:
            rows = db.execute("SELECT job FROM scope_failures").fetchall()
        self.assertEqual([row["job"] for row in rows], [only])
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_held_reserved_jobs_get_explicit_disposition_and_recovery_split(self):
        self.setup_scope(bench="wide", parallel=8, grant_ends=800)
        # 短许可用于一个会在暂停期间失效的工单。
        self.call("request-grant", {"grant": "g-short", "window": "morning", "operation": "read-sensors",
                                    "starts": self.now, "ends": self.now + 120, "quota": 3,
                                    "purpose": "短许可"}, "pilot")
        self.trial.approve("g-short")
        first = self.timeout_failure("failure-one")
        # 第二次失败在最后一次围栏超时前先放好两个排队占位。
        second_ticket = self.trial.ticket("g-read")
        second = self.trial.reserve(second_ticket, "failure-two")["number"]
        for _ in range(2):
            self.claim()
            self.advance(15)
        self.claim()  # 第三代，围栏尚未超时
        lasting = self.trial.reserve(self.trial.ticket("g-read"), "lasting-hold")
        lapsing = self.trial.reserve(self.trial.ticket("g-short"), "lapsing-hold")
        self.advance(15)
        self.gate.local("sweep", {})  # 第二个失败落定，暂停生效
        self.assertEqual(self.state(lasting["number"])["state"], "suspended")
        self.assertEqual(self.state(lasting["number"])["failure"], "scope_suspended")
        self.assertEqual(self.state(lapsing["number"])["state"], "suspended")
        # 暂停占位释放并行位置，值班台可查到暂停工单数。
        console = next(item for item in self.gate.local("console", {})["items"] if item["bench"] == "wide")
        self.assertEqual(console["suspended"], 2)
        self.assertEqual(console["waiting"], 0)
        # 合作方仍可明确取消自己的暂停占位工单。
        self.assertEqual(self.call("cancel-job", {"job": lasting["number"]})["state"], "stopped")
        # 越过短许可截止后恢复：长许可工单继续，短许可工单只能重新申请。
        self.trial.clock.now = self.start + 150
        round_number = self.call("scope-state", {"state": "open"}, "reviewer")["items"][0]["round"]
        diagnosis = self.diagnose(round_number)
        recovery = self.call("recover-scope", {"round": round_number, "note": "批准恢复"}, "keeper")
        self.assertEqual(recovery["resumed"], [])  # lasting 已被合作方取消
        self.assertEqual(recovery["reapply"], [lapsing["number"]])
        self.assertEqual(self.state(lapsing["number"])["state"], "expired")
        self.assertEqual(self.state(lapsing["number"])["failure"], "scope_recovery_lapsed")
        receipt = self.call("job-receipt", {"job": lapsing["number"]})
        self.assertEqual(receipt["receipt"]["status"], "expired")
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_working_job_whose_fence_expires_under_suspension_is_held_and_revives(self):
        self.setup_scope(bench="wide", parallel=8)
        self.timeout_failure("failure-one")
        second = self.trial.reserve(self.trial.ticket("g-read"), "failure-two")
        for _ in range(2):
            self.claim()
            self.advance(15)
        self.claim()  # 第三代工作中
        in_flight = self.trial.reserve(self.trial.ticket("g-read"), "in-flight")
        flying = self.claim("fly-worker")
        self.assertEqual(flying["job"], in_flight["number"])
        self.advance(15)
        self.gate.local("sweep", {})  # 第二个失败落定，暂停；在飞工作围栏同时超时
        self.assertEqual(self.state(in_flight["number"])["state"], "suspended")
        self.assertEqual(self.state(in_flight["number"])["failure"], "scope_suspended")
        # 晚到的旧工作结果不能提交，也不能解除暂停。
        with self.rejected("claim_stale"):
            self.finish(flying)
        self.assertEqual(len(self.call("scope-state", {"state": "open"}, "reviewer")["items"]), 1)
        round_number = self.call("scope-state", {"state": "open"}, "reviewer")["items"][0]["round"]
        self.diagnose(round_number)
        recovery = self.call("recover-scope", {"round": round_number, "note": "恢复"}, "keeper")
        self.assertEqual(recovery["resumed"], [in_flight["number"]])
        self.assertEqual(self.state(in_flight["number"])["state"], "reserved")
        claim = self.claim("rescue-worker")
        self.assertEqual(claim["job"], in_flight["number"])
        self.finish(claim)
        self.assertEqual(self.state(in_flight["number"])["state"], "done")
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_revived_job_returns_to_queue_and_is_claimable_after_recovery(self):
        self.setup_scope(bench="wide", parallel=8)
        self.timeout_failure("failure-one")
        ticket = self.trial.ticket("g-read")
        second = self.trial.reserve(ticket, "failure-two")["number"]
        for _ in range(2):
            self.claim()
            self.advance(15)
        self.claim()
        held = self.trial.reserve(self.trial.ticket("g-read"), "held-job")
        self.advance(15)
        self.gate.local("sweep", {})
        self.assertEqual(self.state(held["number"])["state"], "suspended")
        round_number = self.call("scope-state", {"state": "open"}, "reviewer")["items"][0]["round"]
        diagnosis = self.diagnose(round_number)
        recovery = self.call("recover-scope", {"round": round_number, "note": "恢复"}, "keeper")
        self.assertEqual(recovery["resumed"], [held["number"]])
        self.assertEqual(self.state(held["number"])["state"], "reserved")
        self.assertIsNone(self.state(held["number"])["failure"])
        claim = self.claim("rescue-worker")
        self.assertEqual(claim["job"], held["number"])
        self.finish(claim)
        self.assertEqual(self.state(held["number"])["state"], "done")
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_diagnosis_permit_is_single_limited_and_runs_only_agreed_self_check(self):
        self.setup_scope()
        round_number = self.open_round()
        # 非独立安全方不能领取诊断许可。
        with self.rejected("role"):
            self.call("open-diagnosis", {"bench": "sample-one", "operation": "read-sensors"}, "keeper")
        with self.rejected("role"):
            self.call("open-diagnosis", {"bench": "sample-one", "operation": "read-sensors"}, "pilot")
        # 未暂停的范围不能开许可。
        with self.rejected("scope_open"):
            self.call("open-diagnosis", {"bench": "sample-one", "operation": "compare-batch"}, "reviewer")
        permit = self.call("open-diagnosis", {"bench": "sample-one", "operation": "read-sensors"}, "reviewer")
        self.assertEqual(permit["check"], "synthetic-readback")
        self.assertEqual(permit["until"] - self.now, 60)
        # 一轮同时只允许一张生效许可。
        self.trial.add("reviewer-two", "safety-office", "safety")
        with self.rejected("permit_open"):
            self.call("open-diagnosis", {"bench": "sample-one", "operation": "read-sensors"}, "reviewer-two")
        # 自检不接受额外参数，只运行内置合成自检。
        with self.rejected("shape"):
            self.call("run-diagnosis", {"permit": permit["permit"], "args": {"injected": True}}, "reviewer")
        diagnosis = self.call("run-diagnosis", {"permit": permit["permit"]}, "reviewer")
        self.assertTrue(diagnosis["passed"])
        self.assertEqual(diagnosis["report"]["kind"], "synthetic-readback")
        # 许可一次性，重复使用被拒。
        with self.rejected("permit_closed"):
            self.call("run-diagnosis", {"permit": permit["permit"]}, "reviewer")
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_recovery_requires_current_round_passing_diagnosis_and_approval(self):
        self.setup_scope()
        round_number = self.open_round()
        # 没有通过诊断不能恢复。
        permit = self.call("open-diagnosis", {"bench": "sample-one", "operation": "read-sensors"}, "reviewer")
        with self.rejected("diagnosis"):
            self.call("recover-scope", {"round": round_number, "note": "无诊断恢复"}, "keeper")
        self.call("run-diagnosis", {"permit": permit["permit"]}, "reviewer")
        # 安全复核员不能审批恢复，须资源方 steward。
        with self.rejected("role"):
            self.call("recover-scope", {"round": round_number, "note": "越权"}, "reviewer")
        recovery = self.call("recover-scope", {"round": round_number, "note": "审批恢复"}, "keeper")
        self.assertEqual(recovery["recovered"], self.now)
        # 恢复后新办件重新受理。
        new_job = self.trial.reserve(self.trial.ticket("g-read"), "back-to-business")
        self.assertEqual(new_job["state"], "reserved")
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_old_report_and_late_results_do_not_lift_a_later_round(self):
        self.setup_scope(bench="wide", parallel=8)
        # 第一轮暂停并恢复。
        self.open_round()
        first = self.diagnose(1)
        self.call("recover-scope", {"round": 1, "note": "一轮恢复"}, "keeper")
        # 晚到的旧工作结果在新一轮暂停期间不能解除暂停。
        self.timeout_failure("failure-three")
        ticket = self.trial.ticket("g-read")
        fourth = self.trial.reserve(ticket, "failure-four")["number"]
        for _ in range(2):
            self.claim()
            self.advance(15)
        flying = self.claim()
        self.advance(15)
        self.gate.local("sweep", {})  # 第二轮暂停开启
        self.assertEqual(self.call("scope-state", {"state": "open"}, "reviewer")["items"][0]["round"], 2)
        # 旧围栏完成被拒，且不会改变暂停状态。
        with self.rejected("claim_stale"):
            self.finish(flying)
        self.assertEqual(len(self.call("scope-state", {"state": "open"}, "reviewer")["items"]), 1)
        # 第一轮的通过诊断不能解除第二轮。
        with self.rejected("diagnosis"):
            self.call("recover-scope", {"round": 2, "note": "拿旧报告"}, "keeper")
        view = next(i for i in self.call("scope-state", {"state": "all"}, "reviewer")["items"] if i["round"] == 2)
        self.assertEqual(view["diagnostics"], [])
        # 一次通过不会扩大到同台另一范围：compare-batch 始终可办。
        other = self.trial.reserve(self.trial.ticket("g-compare"), "still-open", self.compare_args)
        self.assertEqual(other["state"], "reserved")
        # 第二轮必须用本轮新诊断恢复。
        second = self.diagnose(2)
        self.assertNotEqual(first["diagnosis"], second["diagnosis"])
        self.call("recover-scope", {"round": 2, "note": "二轮恢复"}, "keeper")
        self.assertEqual(self.call("scope-state", {"state": "open"}, "reviewer")["items"], [])
        self.assertTrue(self.gate.local("inspect", {})["ok"])

    def test_scope_state_visibility_and_trace_record_the_round_binding(self):
        self.setup_scope()
        round_number = self.open_round()
        # 资源方 steward 看不到外台暂停，独立安全方可以。
        self.trial.add("inside-safety", "lab", "safety")
        self.assertEqual(self.call("scope-state", {}, "inside-safety")["items"], [])
        visible = self.call("scope-state", {}, "reviewer")["items"]
        self.assertEqual(visible[0]["round"], round_number)
        self.assertIsNone(visible[0]["recovered"])
        diagnosis = self.diagnose(round_number)
        self.call("recover-scope", {"round": round_number, "note": "恢复"}, "keeper")
        recovered = self.call("scope-state", {"state": "recovered"}, "reviewer")["items"][0]
        self.assertEqual(recovered["approver"], "keeper")
        self.assertEqual([d["ordinal"] for d in recovered["diagnostics"]], [diagnosis["diagnosis"]])
        # 工单追踪能关联到本轮暂停。
        failed = self.call("job-list", {"state": "failed"})["items"][0]["number"]
        trace = self.gate.local("trace-job", {"job": failed})
        self.assertEqual([s["round"] for s in trace["suspensions"]], [round_number])
        self.assertTrue(self.gate.local("inspect", {})["ok"])
