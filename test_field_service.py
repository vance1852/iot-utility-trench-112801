"""现场联调服务的台账、盖沟裁决与窗口答复测试。"""

import json
from pathlib import Path
from threading import Thread
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from field_service import FieldServer, FieldState, load_site


def replay(trace="fixtures/shift.ndjson"):
    state = FieldState(load_site("fixtures/site.json"))
    for line in Path(trace).read_text(encoding="utf-8").splitlines():
        envelope = json.loads(line)
        state.ingest(envelope["device"], envelope["event"], envelope["payload"],
                     origin="feed", cursor=envelope["cursor"])
    return state


def base_state():
    """一套坐标关系已说清、净距与试验齐备的台账，供合成场景使用。"""
    state = FieldState(load_site("fixtures/site.json"))
    good = {"water_surface_mm": [250, 260], "power_surface_mm": [600, 620]}
    events = [
        ("survey", "stake", {"station": "old", "mark": "A", "mm": 0}),
        ("survey", "stake", {"station": "old", "mark": "B", "mm": 18000}),
        ("survey", "stake", {"station": "new", "mark": "A", "mm": 1000}),
        ("survey", "stake", {"station": "new", "mark": "B", "mm": 19004}),
        ("survey", "section", {"station": "new", "segment": "S1", "rev": "r2",
                               "mm": [1000, 9000], **good}),
        ("survey", "section", {"station": "new", "segment": "S2", "rev": "r2",
                               "mm": [9000, 19004], **good}),
        ("survey", "section", {"station": "new", "segment": "S3", "rev": "r2",
                               "mm": [19004, 26300], **good}),
        ("water", "try", {"id": "W1", "rev": "r2",
                          "ends": ["A", "M", "B", "C"], "ok": True}),
        ("power", "try", {"id": "P1", "rev": "r2",
                          "ends": ["A", "M", "B", "C"], "ok": True}),
    ]
    for device, event, payload in events:
        state.ingest(device, event, payload)
    return state


def cover_of(state, cid):
    return state.covers[cid]


class ShiftReplayTests(unittest.TestCase):
    """整班回放：坐标、净距、盖沟、脱机归属与逐户答复。"""

    @classmethod
    def setUpClass(cls):
        cls.state = replay()

    def test_stakes_reconcile_across_stations(self):
        # 重叠标桩 A、B 说清新旧坐标关系后，旧站断面认领到 S1
        self.assertEqual(self.state.marks_common["A"], 1000)
        self.assertEqual(self.state.marks_common["B"], 19004)
        self.assertEqual(self.state.marks_common["M"], 9000)
        self.assertEqual(self.state.marks_common["C"], 26300)
        self.assertEqual(self.state.sections["S1"]["mm_common"], [1000.0, 9000.0])
        self.assertEqual(self.state.unlocated, [])

    def test_clearance_pending_listed_for_supervisor(self):
        # S2 净距最坏 300mm < 310mm，仅在有利解释下合格 → 待复测
        supervisor = self.state.supervisor()
        pending = {item["segment"]: item for item in supervisor["pending_resurvey"]}
        self.assertIn("S2", pending)
        pair = next(p for p in pending["S2"]["pairs"].values()
                    if set(p["providers"]) == {"water", "power"})
        self.assertEqual((pair["worst_mm"], pair["best_mm"], pair["required_mm"]),
                         (300, 360, 310))
        self.assertEqual(pending["S2"]["span_mm"], [9000.0, 19004.0])
        # M 已封闭，S2 复测只能走 B、C 路径，且确定可用
        self.assertTrue(pending["S2"]["schedulable"])
        access = pending["S2"]["access"]["J2"]
        by_path = {tuple(p["openings"]): p["available"] for p in access}
        self.assertEqual(by_path, {("M",): False, ("B", "C"): True})
        self.assertEqual(supervisor["violated"], [])
        self.assertEqual(supervisor["uncover"], [])

    def test_cover_requests_first_come_not_both(self):
        # CV1 共同证据齐全、不封死取证口 → 批准；CV3 与 CV1 共同封死
        # J2/J3 仅剩的取证口，且当时 S3 还缺连续试验 → 驳回
        cv1, cv3 = cover_of(self.state, "CV1"), cover_of(self.state, "CV3")
        self.assertEqual(cv1["decision"], "approved")
        self.assertEqual(cv3["decision"], "rejected")
        self.assertTrue(any("取证口" in reason for reason in cv3["reasons"]))
        self.assertTrue(any("连续试验" in reason for reason in cv3["reasons"]))

    def test_offline_cover_attributed_by_readback_and_confirm(self):
        # 脱机期间的盖沟由器具读回 + 班组实物确认归属到 CV1
        cv1 = cover_of(self.state, "CV1")
        self.assertEqual(cv1["state"], "covered")
        self.assertTrue(cv1["tool_cover"] and cv1["field_confirm"])
        self.assertEqual(self.state.openings["M"], "sealed")
        # S1 净距已证实，不构成揭开核查
        self.assertEqual(self.state.uncover, [])

    def test_window_answers_per_household(self):
        h1 = self.state.window_answer("H1")
        self.assertEqual(h1["providers"]["water"]["status"], "issued_valid")
        self.assertEqual(h1["providers"]["power"]["status"], "pending")
        self.assertIn("只待另一专业", h1["household"])
        # H1 水的接头在 S2，窗口能看到 S2 净距待复测的注记
        self.assertTrue(any("待复测" in note
                            for note in h1["providers"]["water"]["notes"]))
        h2 = self.state.window_answer("H2")
        self.assertEqual(h2["providers"]["water"]["status"], "ready")
        self.assertEqual(h2["providers"]["water"]["basis"]["tries"], ["W2"])
        h3 = self.state.window_answer("H3")
        self.assertEqual(h3["providers"]["telecom"]["status"], "ready")

    def test_earlier_arrangements_traceable(self):
        # H2 水在调线后、补证前的申请被记下"同一专业也要暂停"
        answers = [row for row in self.state.journal
                   if row["kind"] == "decision" and row.get("decision") == "answer"]
        h2_early = next(row for row in answers
                        if row["customer"] == "H2" and row["provider"] == "water")
        self.assertEqual(h2_early["status"], "blocked")
        self.assertTrue(any("调线" in item for item in h2_early["missing"]))
        h3_apply = next(row for row in answers
                        if row["customer"] == "H3" and row["provider"] == "telecom")
        self.assertEqual(h3_apply["status"], "ready")
        # 调线影响记入台账：J3 是 H2 一户的末段
        change = self.state.line_changes[0]
        self.assertEqual(change["joint"], "J3")
        self.assertEqual(change["affected_customers"], ["H2"])
        self.assertEqual(change["scope"], "end")
        # H1 的核发当时依据齐全
        issued = self.state.issued[0]
        self.assertEqual(issued["id"], "H1-W")
        self.assertEqual(issued["check"], "valid")


class SectionLocationTests(unittest.TestCase):
    """断面认领：重叠标桩说清坐标关系，才能判断证明了哪条支路。"""

    def test_section_waits_for_overlapping_stakes(self):
        state = FieldState(load_site("fixtures/site.json"))
        state.ingest("survey", "stake", {"station": "old", "mark": "A", "mm": 0})
        state.ingest("survey", "stake", {"station": "old", "mark": "B", "mm": 18000})
        state.ingest("survey", "stake", {"station": "new", "mark": "A", "mm": 1000})
        # 只有一个重叠标桩，旧站断面换算不了，先入待澄清队列
        state.ingest("survey", "section",
                     {"station": "old", "segment": "S1", "rev": "r1", "mm": [0, 8000],
                      "water_surface_mm": [250, 265], "power_surface_mm": [590, 610]})
        self.assertEqual(len(state.pending_sections), 1)
        self.assertNotIn("S1", state.sections)
        # 第二个重叠标桩到站后，暂存断面自动重审并认领
        state.ingest("survey", "stake", {"station": "new", "mark": "B", "mm": 19004})
        self.assertEqual(state.pending_sections, [])
        self.assertEqual(state.sections["S1"]["mm_common"], [1000.0, 9000.0])

    def test_conflicting_section_quarantined(self):
        state = base_state()
        state.ingest("survey", "section",
                     {"station": "new", "segment": "S2", "rev": "r2",
                      "mm": [1000, 9000],
                      "water_surface_mm": [250, 260], "power_surface_mm": [600, 620]})
        self.assertEqual(len(state.unlocated), 1)
        self.assertIn("标桩", state.unlocated[0]["reason"])
        # 原 S2 断面不被顶掉
        self.assertEqual(state.sections["S2"]["mm"], [9000, 19004])


class CoverRuleTests(unittest.TestCase):
    """盖沟：共同证据、取证口、脱机归属与揭开核查。"""

    def test_cover_requires_clearance_and_tries(self):
        state = FieldState(load_site("fixtures/site.json"))
        for args in [
            ("survey", "stake", {"station": "new", "mark": "A", "mm": 1000}),
            ("survey", "stake", {"station": "new", "mark": "B", "mm": 19004}),
        ]:
            state.ingest(*args)
        # 无断面 → 驳回
        state.ingest("crew", "cover_request",
                     {"id": "C1", "segment": "S1", "blocks": ["M"]})
        self.assertEqual(cover_of(state, "C1")["decision"], "rejected")
        # 有断面但净距只在有利解释下合格 → 仍驳回
        state.ingest("survey", "section",
                     {"station": "new", "segment": "S1", "rev": "r2",
                      "mm": [1000, 9000],
                      "water_surface_mm": [220, 245], "power_surface_mm": [545, 580]})
        state.ingest("water", "try",
                     {"id": "W1", "rev": "r2", "ends": ["A", "M"], "ok": True})
        state.ingest("power", "try",
                     {"id": "P1", "rev": "r2", "ends": ["A", "M"], "ok": True})
        state.ingest("crew", "cover_request",
                     {"id": "C2", "segment": "S1", "blocks": ["M"]})
        self.assertEqual(cover_of(state, "C2")["decision"], "rejected")
        self.assertTrue(any("待复测" in r for r in cover_of(state, "C2")["reasons"]))

    def test_simultaneous_requests_cannot_both_pass(self):
        first, second = base_state(), base_state()
        first.ingest("crew", "cover_request",
                     {"id": "CV1", "segment": "S1", "blocks": ["M"]})
        first.ingest("crew", "cover_request",
                     {"id": "CV3", "segment": "S3", "blocks": ["B"]})
        self.assertEqual(cover_of(first, "CV1")["decision"], "approved")
        self.assertEqual(cover_of(first, "CV3")["decision"], "rejected")
        # 单独提交 CV3 本可批准：是 CV1 改变了 S3 还能用的接入方案
        second.ingest("crew", "cover_request",
                      {"id": "CV3", "segment": "S3", "blocks": ["B"]})
        self.assertEqual(cover_of(second, "CV3")["decision"], "approved")

    def test_unconfirmed_opening_not_schedulable(self):
        state = base_state()
        state.ingest("crew", "cover_request",
                     {"id": "CV1", "segment": "S1", "blocks": ["M"]})
        state.ingest("tool", "accepted", {"id": "CV1"})
        state.ingest("tool", "offline", {"boot": 7})
        # 脱机期间是否已盖未知：M 不能作为确定可用的补测路径
        self.assertEqual(state.openings["M"], "unconfirmed")
        # 再申请封 B 会把 J2/J3 仅剩路径也堵上 → 驳回
        state.ingest("crew", "cover_request",
                     {"id": "CV3", "segment": "S3", "blocks": ["B"]})
        self.assertEqual(cover_of(state, "CV3")["decision"], "rejected")

    def test_unrequested_cover_over_unverified_clearance_unearths(self):
        state = base_state()
        # 把 S2 改成净距待复测
        state.ingest("survey", "section_resurvey",
                     {"station": "new", "segment": "S2", "rev": "r2", "marker": "B",
                      "mm": [9000, 19004],
                      "water_surface_mm": [220, 245],
                      "power_surface_mm": [545, 580]})
        # 脱机期间发生了查无申请的盖沟，读回加实物确认后落实
        state.ingest("tool", "offline", {"boot": 9})
        state.ingest("tool", "online", {"boot": 9, "last": "CX9"})
        state.ingest("tool", "tool_cover",
                     {"id": "CX9", "segment": "S2", "blocks": ["M"]})
        state.ingest("crew", "field_confirm",
                     {"id": "CX9", "marker": "M", "cover": "closed"})
        self.assertEqual(cover_of(state, "CX9")["state"], "covered")
        self.assertEqual(state.openings["M"], "sealed")
        uncover = state.uncover[0]
        self.assertEqual(uncover["segment"], "S2")
        self.assertEqual(uncover["clearance"], "pending")
        self.assertEqual(uncover["providers"], ["power", "water"])
        self.assertEqual(uncover["span_mm"], [9000.0, 19004.0])
        alarms = [row["alarm"] for row in state.journal if row["kind"] == "alarm"]
        self.assertIn("cover_without_request", alarms)


class ServiceWindowTests(unittest.TestCase):
    """送用核发、调线返工与逐户答复。"""

    def test_issued_needs_review_after_line_change(self):
        state = FieldState(load_site("fixtures/site.json"))
        good = {"water_surface_mm": [250, 260], "power_surface_mm": [600, 620]}
        for device, event, payload in [
            ("survey", "stake", {"station": "new", "mark": "A", "mm": 1000}),
            ("survey", "stake", {"station": "new", "mark": "B", "mm": 19004}),
            ("survey", "section", {"station": "new", "segment": "S2", "rev": "r1",
                                   "mm": [9000, 19004], **good}),
            ("survey", "section", {"station": "new", "segment": "S3", "rev": "r2",
                                   "mm": [19004, 26300], **good}),
            ("water", "try", {"id": "W1", "rev": "r1",
                              "ends": ["A", "M", "B"], "ok": True}),
            ("crew", "join", {"provider": "water", "joint": "J3", "rev": "r1",
                              "port": "B", "customer": "H2"}),
            ("window", "issued", {"id": "H2-W", "customer": "H2",
                                  "provider": "water", "basis": "W1"}),
        ]:
            state.ingest(device, event, payload)
        self.assertEqual(state.window_answer("H2")["providers"]["water"]["status"],
                         "issued_valid")
        # 调线把已试验的接头移到新图另一段：旧接头失效，核发需复核
        state.ingest("crew", "line_change",
                     {"joint": "J3", "rev": "r2", "from": "S2", "to": "S3"})
        water = state.window_answer("H2")["providers"]["water"]
        self.assertEqual(water["status"], "issued_review")
        self.assertTrue(any("调线" in item for item in water["missing"]))
        self.assertEqual(state.line_changes[0]["issued_to_review"], ["H2-W"])
        # 补新图接头，但旧核发依据 W1 不覆盖 S3 → 仍需复核并补试验
        state.ingest("crew", "join", {"provider": "water", "joint": "J3",
                                      "rev": "r2", "port": "C", "customer": "H2"})
        water = state.window_answer("H2")["providers"]["water"]
        self.assertEqual(water["status"], "issued_review")
        self.assertTrue(any("连续试验" in item for item in water["missing"]))
        # 试验端恢复后补证 S3 → 具备重新核发的条件
        state.ingest("water", "try", {"id": "W2", "rev": "r2",
                                      "ends": ["B", "C"], "ok": True})
        water = state.window_answer("H2")["providers"]["water"]
        self.assertEqual(water["status"], "issued_review")  # 旧依据是 W1，需换新核发
        self.assertEqual(water["missing"], [])
        self.assertEqual(water["basis"]["tries"], ["W2"])

    def test_shared_branch_rework_touches_multiple_households(self):
        state = base_state()
        state.ingest("crew", "line_change",
                     {"joint": "J1", "rev": "r2", "from": "S1", "to": "S1"})
        change = state.line_changes[0]
        self.assertEqual(change["affected_customers"], ["H1", "H2"])
        self.assertEqual(change["scope"], "shared")

    def test_failed_retry_lifts_coverage(self):
        state = base_state()
        state.ingest("water", "try", {"id": "W1", "rev": "r2",
                                      "ends": ["A", "M", "B", "C"], "ok": False})
        self.assertEqual(state.coverage["water"], set())
        state.ingest("water", "try", {"id": "W2", "rev": "r2",
                                      "ends": ["B", "C"], "ok": True})
        self.assertEqual(state.coverage["water"], {"S3"})


class HttpApiTests(unittest.TestCase):
    """HTTP 入口：上报、翻页台账与窗口查询。"""

    def setUp(self):
        self.state = base_state()
        self.server = FieldServer(0, self.state)
        self.thread = Thread(target=self.server.serve_forever, args=(0.01,),
                             daemon=True)
        self.thread.start()
        self.root = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        self.server.shutdown()
        self.thread.join(timeout=2)
        self.server.server_close()

    def get(self, path):
        with urlopen(self.root + path, timeout=2) as response:
            return json.load(response)

    def post(self, message):
        request = Request(self.root + "/report", method="POST",
                          data=json.dumps(message).encode())
        with urlopen(request, timeout=2) as response:
            return response.status, json.load(response)

    def test_report_then_query_window(self):
        status, body = self.post({"device": "crew", "event": "join", "payload": {
            "provider": "water", "joint": "J3", "rev": "r2", "port": "C",
            "customer": "H2"}})
        self.assertEqual(status, 202)
        answer = self.get("/window/H2")
        self.assertEqual(answer["providers"]["water"]["status"], "ready")
        self.assertIn("只待另一专业", answer["household"])

    def test_cover_request_returns_decision(self):
        status, body = self.post({"device": "crew", "event": "cover_request",
                                  "payload": {"id": "CV1", "segment": "S1",
                                              "blocks": ["M"]}})
        self.assertEqual(status, 202)
        decision = next(d for d in body["decisions"] if d.get("decision") == "cover")
        self.assertEqual(decision["verdict"], "approved")
        covers = self.get("/covers")["covers"]
        self.assertEqual(covers[0]["decision"], "approved")

    def test_journal_paginates_and_rejects_bad_input(self):
        first = self.get("/events?limit=5")
        self.assertEqual(len(first["events"]), 5)
        rest = self.get(f"/events?after={first['after']}")
        self.assertEqual([r["seq"] for r in first["events"] + rest["events"]],
                         list(range(1, self.state.seq + 1)))
        with self.assertRaises(HTTPError) as error:
            self.post({"device": "stranger", "event": "join", "payload": {}})
        self.assertEqual(error.exception.code, 400)
        error.exception.close()
        with self.assertRaises(HTTPError) as error:
            self.post({"device": "crew", "event": "teleport", "payload": {}})
        self.assertEqual(error.exception.code, 400)
        error.exception.close()
        with self.assertRaises(HTTPError) as error:
            urlopen(self.root + "/window/H9", timeout=2)
        self.assertEqual(error.exception.code, 404)
        error.exception.close()

    def test_supervisor_endpoint(self):
        self.state.ingest("survey", "section_resurvey",
                          {"station": "new", "segment": "S2", "rev": "r2",
                           "marker": "B", "mm": [9000, 19004],
                           "water_surface_mm": [220, 245],
                           "power_surface_mm": [545, 580]})
        supervisor = self.get("/supervisor")
        self.assertEqual([i["segment"] for i in supervisor["pending_resurvey"]],
                         ["S2"])
        self.assertEqual(supervisor["openings"]["M"]["state"], "open")


if __name__ == "__main__":
    unittest.main()
