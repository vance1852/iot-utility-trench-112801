"""现场联调服务：汇总班组上报的施工与实测，给窗口每户的下一步答复。

共沟施工里各班组自带探测仪、定位杆和试验端。本服务把设备回放或窗口
POST 来的消息汇入一本台账，并据此答复：

- 分段号与标桩：盖沟申请的分段和封堵口必须对得上现场标桩；
- 里程换算：定位杆换基站后，只有重叠标桩说清新旧坐标关系，断面观测
  才能认领到具体支路，说不清的入待澄清队列，补齐标桩后重审；
- 净距：按测得外壁范围叠加两个专业的误差，区分 已证实/待复测/不合格；
  打压等试验证明的是压力区间，不能代替同沟净距的现场测量；
- 盖沟：共同证据齐全且不封死任何接头仅剩的取证口才批准；脱机期间的
  实报盖沟须器具读回加班组实物确认才算数；确认前开口状态未知，不能
  作为确定可用的补测路径；已覆盖未证实净距的区段列入揭开核查；
- 送用：只按已有连续试验和实际到户连接逐户核发；调线返工后旧接头按
  现行图重报，早前告知商户的安排留在台账里可追查。

仅依赖标准库。
"""

import argparse
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from threading import Event, Lock, Thread
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

PROVIDER_LABEL = {"water": "水", "power": "电", "telecom": "通信"}

STATUS_SUMMARY = {
    "ready": "可完成该项接入",
    "issued_valid": "已核发，依据仍有效",
    "issued_review": "已核发，需复核",
    "blocked": "同一专业也要暂停",
    "pending": "待现场上报",
}

NEXT_STEP = {
    "ready": "可核发该项送用条件",
    "issued_valid": "按已核发条件送用",
    "issued_review": "先复核早前核发，再定下一步",
    "blocked": "待补证后再申请",
    "pending": "待班组上报到户连接",
}


def load_site(path):
    """读取场地、分段、接入路径与商户约定。"""
    return Site(json.loads(Path(path).read_text(encoding="utf-8")))


class Site:
    """材料表：分段、开口路径、专业要求、商户接头和图版。"""

    def __init__(self, data):
        self.segments = {name: tuple(ends) for name, ends in data["segments"].items()}
        self.access_paths = {joint: [list(path) for path in paths]
                             for joint, paths in data["access_paths"].items()}
        self.providers = data["providers"]
        self.customers = data["customers"]
        self.drawing = data["drawing"]
        self.channels = set(data["device_channels"])
        self.revs = list(self.drawing)  # 图版先后按材料表顺序
        self.joint_customers = defaultdict(set)
        for customer, joints in self.customers.items():
            for joint in joints:
                self.joint_customers[joint].add(customer)
        self.marks = sorted({mark for ends in self.segments.values() for mark in ends})

    def segment_between(self, a, b):
        """按端点标桩找回分段号。"""
        for name, ends in self.segments.items():
            if set(ends) == {a, b}:
                return name
        return None

    def segment_of(self, joint, rev):
        return self.drawing.get(rev, {}).get(joint)


def pair_gap(range_a, range_b):
    """两个专业外壁测得范围叠加后的净距区间（最坏, 最好）。"""
    a0, a1 = range_a
    b0, b1 = range_b
    if a1 <= b0:
        return b0 - a1, b1 - a0
    if b1 <= a0:
        return a0 - b1, a1 - b0
    return 0, max(a1, b1) - min(a0, b0)


def clearance_verdict(worst, best, required):
    """误差叠加后的净距结论：已证实 / 待复测 / 不合格。"""
    if worst >= required:
        return "verified"
    if best >= required:
        return "pending"
    return "violated"


class FieldState:
    """现场台账：把消息折算成桩号、净距、覆盖、接头、盖沟与核发。"""

    def __init__(self, site):
        self.site = site
        self.seq = 0
        self.journal = []
        self.lock = Lock()
        # 标桩与坐标
        self.stakes = defaultdict(dict)   # 基站 -> 标桩 -> 里程 mm
        self.station_order = []
        self.current_station = None
        self.marks_common = {}            # 现行坐标系下标桩/开口里程
        self.pending_sections = []        # 坐标关系未清、待重审的断面
        # 断面与净距
        self.sections = {}                # 分段 -> 最新已认领断面
        self.section_history = defaultdict(list)
        self.unlocated = []               # 认领失败的断面
        self.clearance = {}               # 分段 -> 净距结论
        # 试验与接头
        self.tries = []
        self.coverage = defaultdict(set)  # 专业 -> 已覆盖分段
        self.joins = []
        joints = set()
        for rev_map in site.drawing.values():
            joints |= set(rev_map)
        self.joint_rev = {joint: site.revs[0] for joint in joints}
        self.line_changes = []
        # 盖沟
        self.covers = {}
        self.cover_order = []
        self.openings = {}                # 开口 -> open / unconfirmed / sealed
        self.tool_online = True
        self.uncover = []
        # 窗口
        self.issued = []
        self.applies = []

    # ---- 台账 ----

    def emit(self, kind, **entry):
        self.seq += 1
        row = {"seq": self.seq, "kind": kind, **entry}
        self.journal.append(row)
        return row

    def ingest(self, device, event, payload, origin="report", cursor=None):
        """收入一条现场消息，返回本次新增的台账条目。"""
        with self.lock:
            before = self.seq
            self.emit("report", device=device, event=event, payload=payload,
                      origin=origin, cursor=cursor)
            handler = getattr(self, f"on_{event}", None)
            if handler is None:
                self.emit("note", text=f"未处理的消息类型 {device}/{event}")
            else:
                handler(device, payload)
            return self.journal[before:]

    # ---- 标桩与坐标 ----

    def on_stake(self, device, p):
        station, mark, mm = p["station"], p["mark"], p["mm"]
        if station not in self.stakes:
            self.station_order.append(station)
        self.stakes[station][mark] = mm
        self.current_station = station
        self.rebuild_common()
        self.retry_pending_sections()

    def transform_offsets(self, station):
        """重叠标桩给出的基站到现行坐标系的平移样本。"""
        current = self.current_station
        if station == current:
            return {mark: 0 for mark in self.stakes.get(station, ())}
        common = set(self.stakes.get(station, ())) & set(self.stakes.get(current, ()))
        return {mark: self.stakes[current][mark] - self.stakes[station][mark]
                for mark in common}

    def tolerance(self, station):
        """重叠标桩之间的最大分歧，作为里程比对容差。"""
        offsets = self.transform_offsets(station)
        if len(offsets) < 2:
            return 0.0
        values = sorted(offsets.values())
        return float(values[-1] - values[0])

    def to_common(self, station, mm):
        """把某基站里程换算到现行坐标系；重叠标桩不足时返回 None。"""
        if station == self.current_station:
            return float(mm)
        offsets = self.transform_offsets(station)
        if len(offsets) < 2:
            return None
        anchor = min(offsets, key=lambda mark: abs(self.stakes[station][mark] - mm))
        return float(mm + offsets[anchor])

    def rebuild_common(self):
        """以现行基站的标桩为底，叠上可换算的旧站标桩和断面开口。"""
        fresh = dict(self.stakes.get(self.current_station, {}))
        for station in self.station_order:
            if station == self.current_station:
                continue
            if len(self.transform_offsets(station)) < 2:
                continue
            for mark, mm in self.stakes[station].items():
                mapped = self.to_common(station, mm)
                if mapped is not None:
                    fresh.setdefault(mark, mapped)
        for mark, mm in self.marks_common.items():
            fresh.setdefault(mark, mm)  # 断面补出的开口里程保留
        self.marks_common = fresh

    # ---- 断面与净距 ----

    def on_section(self, device, p):
        self.place_section(p, resurvey=False)

    def on_section_resurvey(self, device, p):
        self.place_section(p, resurvey=True)

    def place_section(self, p, resurvey, retried=False):
        segment, station = p["segment"], p["station"]
        lo, hi = p["mm"]
        surfaces = {key[:-len("_surface_mm")]: value for key, value in p.items()
                    if key.endswith("_surface_mm")}
        record = {"segment": segment, "station": station, "mm": [lo, hi],
                  "rev": p.get("rev"), "surfaces": surfaces,
                  "marker": p.get("marker"), "resurvey": resurvey,
                  "report_seq": self.seq}
        if segment not in self.site.segments:
            self.quarantine(record, f"分段号 {segment} 不在现行图上，与现场标桩对不上")
            return
        marker = p.get("marker")
        if resurvey and marker and self.openings.get(marker) == "sealed":
            self.quarantine(record, f"复测口 {marker} 已封闭，读数不可信")
            return
        lo_c = self.to_common(station, lo)
        hi_c = self.to_common(station, hi)
        if lo_c is None or hi_c is None:
            self.pending_sections.append((dict(p), resurvey))
            if not retried:
                self.emit("note", text=f"断面 {segment} 暂存：新旧坐标关系尚未由重叠标桩说清")
            return
        record["mm_common"] = [lo_c, hi_c]
        problem = self.check_span(segment, lo_c, hi_c, station)
        if problem:
            self.quarantine(record, problem)
            return
        for mark, mm_c in zip(self.site.segments[segment], (lo_c, hi_c)):
            self.marks_common.setdefault(mark, mm_c)
        self.sections[segment] = record
        self.section_history[segment].append(record)
        self.evaluate_clearance(segment)
        self.emit("decision", decision="section", segment=segment, verdict="located",
                  span_mm=[lo_c, hi_c], resurvey=resurvey,
                  clearance=self.clearance[segment]["status"])

    def retry_pending_sections(self):
        """标桩补齐后重审暂存的断面。"""
        waiting, self.pending_sections = self.pending_sections, []
        for payload, resurvey in waiting:
            self.place_section(payload, resurvey, retried=True)

    def check_span(self, segment, lo_c, hi_c, station):
        """断面里程要落在该分段端点标桩上，否则无法判断证明了哪条支路。"""
        tolerance = self.tolerance(station)
        anchored = False
        for mark, mm_c in zip(self.site.segments[segment], (lo_c, hi_c)):
            known = self.marks_common.get(mark)
            if known is None:
                continue
            if abs(known - mm_c) > tolerance + 1e-6:
                return (f"断面里程与标桩 {mark} 不符"
                        f"（差 {abs(known - mm_c):.0f}mm，容差 {tolerance:.0f}mm）")
            anchored = True
        if not anchored:
            return "断面两端均未落在已知标桩上，无法判断证明了哪条支路"
        return None

    def quarantine(self, record, reason):
        record["reason"] = reason
        self.unlocated.append(record)
        self.emit("decision", decision="section", segment=record["segment"],
                  verdict="unlocated", reason=reason)

    def evaluate_clearance(self, segment):
        """按最新断面叠加各专业误差，得出该分段的净距结论。"""
        surfaces = self.sections[segment]["surfaces"]
        names = [name for name in sorted(surfaces) if name in self.site.providers]
        skipped = sorted(set(surfaces) - set(names))
        if skipped:
            self.emit("alarm", alarm="unknown_surface", segment=segment, providers=skipped)
        pairs = {}
        status = "verified"
        for i, first in enumerate(names):
            for second in names[i + 1:]:
                required = max(self.site.providers[first]["common_clearance_mm"],
                               self.site.providers[second]["common_clearance_mm"])
                worst, best = pair_gap(surfaces[first], surfaces[second])
                verdict = clearance_verdict(worst, best, required)
                pairs[f"{first}x{second}"] = {
                    "providers": [first, second], "worst_mm": worst, "best_mm": best,
                    "required_mm": required, "status": verdict}
                if verdict == "violated":
                    status = "violated"
                elif verdict == "pending" and status != "violated":
                    status = "pending"
        self.clearance[segment] = {
            "status": status if pairs else "unmeasured",
            "pairs": pairs,
            "section_seq": self.sections[segment]["report_seq"],
            "span_mm": self.sections[segment]["mm_common"]}

    # ---- 试验与接头 ----

    def on_try(self, device, p):
        provider = device
        ends = p["ends"]
        segments, gaps = [], []
        for a, b in zip(ends, ends[1:]):
            segment = self.site.segment_between(a, b)
            if segment is None:
                gaps.append([a, b])
            else:
                segments.append(segment)
        record = {"id": p["id"], "provider": provider, "rev": p.get("rev"),
                  "ends": ends, "ok": bool(p.get("ok")), "segments": segments,
                  "unclaimed": gaps, "report_seq": self.seq}
        self.tries.append(record)
        if gaps:
            self.emit("alarm", alarm="try_unclaimed", id=p["id"], intervals=gaps,
                      text="试验端点区间与登记分段不一致，超出部分不予认领")
        self.recompute_coverage()
        self.emit("decision", decision="try", id=p["id"], provider=provider,
                  ok=record["ok"], covered=segments if record["ok"] else [])

    def recompute_coverage(self):
        """连续覆盖按当时实际布设认领；同一试验以最新结果为准。"""
        latest = {}
        for record in self.tries:
            latest[(record["provider"], record["id"])] = record
        coverage = defaultdict(set)
        for record in latest.values():
            if record["ok"]:
                coverage[record["provider"]] |= set(record["segments"])
        self.coverage = coverage

    def on_join(self, device, p):
        joint, rev, port = p["joint"], p["rev"], p["port"]
        customer, provider = p["customer"], p["provider"]
        warnings = []
        segment = self.site.segment_of(joint, rev)
        if segment is None:
            warnings.append(f"接头 {joint} 不在图版 {rev} 上")
        elif port not in self.site.segments[segment]:
            warnings.append(f"接入点 {port} 不是 {segment} 的标桩端点")
        if joint not in self.site.customers.get(customer, ()):
            warnings.append(f"{customer} 的报装不含接头 {joint}")
        # 按更新图版上报的接头即现场实际布设，视同现行图
        advanced = False
        if joint in self.joint_rev and rev in self.site.revs:
            current_rev = self.joint_rev[joint]
            if self.site.revs.index(rev) > self.site.revs.index(current_rev):
                self.joint_rev[joint] = rev
                advanced = True
        self.joins.append({"provider": provider, "joint": joint, "rev": rev,
                           "port": port, "customer": customer, "segment": segment,
                           "report_seq": self.seq})
        if warnings:
            self.emit("alarm", alarm="join_inconsistent", joint=joint, warnings=warnings)
        self.emit("decision", decision="join", joint=joint, customer=customer,
                  provider=provider, segment=segment, warnings=warnings,
                  rev_advanced=advanced)

    def current_segment(self, joint):
        return self.site.segment_of(joint, self.joint_rev.get(joint, self.site.revs[0]))

    def join_current(self, join):
        """接头是否仍符合现行图：调线后旧版图上的接头即失效。"""
        segment = self.site.segment_of(join["joint"], join["rev"])
        return segment is not None and segment == self.current_segment(join["joint"])

    def on_line_change(self, device, p):
        joint, rev = p["joint"], p["rev"]
        old_segment = self.current_segment(joint)
        new_segment = self.site.segment_of(joint, rev)
        warnings = []
        if p.get("from") and old_segment and p["from"] != old_segment:
            warnings.append(f"申报调出段 {p['from']} 与台账 {old_segment} 不符")
        if p.get("to") and new_segment and p["to"] != new_segment:
            warnings.append(f"申报调入段 {p['to']} 与图版 {rev} 的 {new_segment} 不符")
        self.joint_rev[joint] = rev
        affected = sorted(self.site.joint_customers.get(joint, ()))
        providers = sorted({j["provider"] for j in self.joins if j["joint"] == joint})
        review = [i["id"] for i in self.issued
                  if i["customer"] in affected and i["provider"] in providers]
        record = {"joint": joint, "rev": rev, "from": old_segment, "to": new_segment,
                  "affected_customers": affected,
                  "scope": "shared" if len(affected) > 1 else "end",
                  "providers": providers, "issued_to_review": review,
                  "warnings": warnings, "report_seq": self.seq}
        self.line_changes.append(record)
        self.emit("decision", decision="line_change", joint=joint, rev=rev,
                  **{key: record[key] for key in
                     ("from", "to", "affected_customers", "scope", "providers",
                      "issued_to_review", "warnings")})

    # ---- 盖沟 ----

    def on_cover_request(self, device, p):
        cid, segment, blocks = p["id"], p["segment"], list(p["blocks"])
        old = self.covers.get(cid)
        if old is not None and old["decision"] != "rejected":
            self.emit("alarm", alarm="cover_duplicate", id=cid,
                      text="盖沟申请编号重复且原申请未被驳回")
            return
        record = {"id": cid, "segment": segment, "blocks": blocks,
                  "request_seq": self.seq, "decision": None, "reasons": [],
                  "evidence": {}, "accepted": False, "tool_cover": None,
                  "field_confirm": None, "state": "requested"}
        self.covers[cid] = record
        if old is None:
            self.cover_order.append(cid)
        verdict, reasons, evidence = self.evaluate_cover(segment, blocks)
        record.update(decision=verdict, reasons=reasons, evidence=evidence,
                      state=verdict)
        self.emit("decision", decision="cover", id=cid, verdict=verdict,
                  reasons=reasons, evidence=evidence)

    def evaluate_cover(self, segment, blocks):
        """共同证据齐全、不封死仅剩取证口，才批准盖沟。"""
        reasons, evidence = [], {}
        if segment not in self.site.segments:
            return "rejected", [f"分段号 {segment} 不在现行图上，与现场标桩对不上"], evidence
        stray = [b for b in blocks if b not in self.site.segments[segment]]
        if stray:
            reasons.append(f"封堵开口 {stray} 不是 {segment} 的标桩端点")
        section = self.sections.get(segment)
        if section is None:
            reasons.append(f"{segment} 没有已认领的断面测量，净距无从证实")
        else:
            clearance = self.clearance[segment]
            evidence["clearance"] = clearance["status"]
            evidence["section_seq"] = section["report_seq"]
            if clearance["status"] == "pending":
                reasons.append(f"{segment} 净距仅在有利解释下合格，属待复测区段，不能覆盖")
            elif clearance["status"] == "violated":
                reasons.append(f"{segment} 净距叠加误差后不合格，不能覆盖")
            elif clearance["status"] != "verified":
                reasons.append(f"{segment} 断面未测全专业外壁范围，净距无从证实")
        present = self.present_providers(segment)
        missing = [p for p in sorted(present) if segment not in self.coverage.get(p, ())]
        if missing:
            reasons.append(f"{segment} 缺少连续试验覆盖："
                           f"{[PROVIDER_LABEL.get(p, p) for p in missing]}")
        evidence["tries"] = {p: [t["id"] for t in self.tries
                                 if t["provider"] == p and t["ok"]
                                 and segment in t["segments"]]
                             for p in sorted(present)}
        blocked = self.blocked_openings(extra=blocks)
        starved = [joint for joint, paths in self.site.access_paths.items()
                   if not any(all(o not in blocked for o in path) for path in paths)]
        if starved:
            reasons.append(f"封死 {starved} 仅剩的取证口，相邻段将无从复测或修接头")
        evidence["blocked_openings"] = sorted(blocked)
        return ("rejected" if reasons else "approved"), reasons, evidence

    def present_providers(self, segment):
        """分段内实际在场的专业：断面测到、试验覆盖或到户接头涉及。"""
        present = set()
        section = self.sections.get(segment)
        if section:
            present |= {p for p in section["surfaces"] if p in self.site.providers}
        for provider, segments in self.coverage.items():
            if segment in segments:
                present.add(provider)
        for join in self.joins:
            if self.join_current(join) and self.current_segment(join["joint"]) == segment:
                present.add(join["provider"])
        return present

    def blocked_openings(self, extra=()):
        """已封闭、状态未知和已批准待封闭的开口，都不能再当作可用。"""
        blocked = {m for m, state in self.openings.items()
                   if state in ("sealed", "unconfirmed")}
        for cover in self.covers.values():
            if cover["decision"] == "approved":
                blocked |= set(cover["blocks"])
        blocked |= set(extra)
        return blocked

    def on_accepted(self, device, p):
        cover = self.covers.get(p["id"])
        if cover is None:
            self.emit("alarm", alarm="accepted_unknown", id=p["id"])
            return
        cover["accepted"] = True
        if cover["decision"] == "approved":
            cover["state"] = "accepted"
        self.mark_unconfirmed()

    def on_offline(self, device, p):
        self.tool_online = False
        self.mark_unconfirmed()

    def on_online(self, device, p):
        self.tool_online = True
        self.emit("note", text=f"器具恢复在线，自报最后处理 {p.get('last')}")

    def mark_unconfirmed(self):
        """脱机期间可能已发生的盖沟：确认前开口状态记为未知。"""
        if self.tool_online:
            return
        unsure = []
        for cover in self.covers.values():
            if cover["decision"] == "approved" and cover["accepted"] \
                    and cover["state"] != "covered":
                for mark in cover["blocks"]:
                    if self.openings.get(mark) != "sealed":
                        self.openings[mark] = "unconfirmed"
                        unsure.append(mark)
        if unsure:
            self.emit("note", text=f"开口 {sorted(set(unsure))} 是否已盖待器具读回与实物确认")

    def on_tool_cover(self, device, p):
        cid = p["id"]
        cover = self.covers.get(cid)
        if cover is None:
            cover = {"id": cid, "segment": p.get("segment"),
                     "blocks": list(p.get("blocks", [])), "request_seq": None,
                     "decision": "none", "reasons": [], "evidence": {},
                     "accepted": False, "tool_cover": None, "field_confirm": None,
                     "state": "unrequested"}
            self.covers[cid] = cover
            self.cover_order.append(cid)
            self.emit("alarm", alarm="cover_without_request", id=cid,
                      text="器具实报盖沟但查无申请，待实物确认归属")
        else:
            mismatch = []
            if p.get("segment") and p["segment"] != cover["segment"]:
                mismatch.append("segment")
            if p.get("blocks") is not None and list(p["blocks"]) != cover["blocks"]:
                mismatch.append("blocks")
            if mismatch:
                self.emit("alarm", alarm="cover_mismatch", id=cid, fields=mismatch,
                          text="器具读回与申请不符，归属存疑")
        cover["tool_cover"] = {"segment": p.get("segment"), "blocks": p.get("blocks"),
                               "report_seq": self.seq}
        self.finalize_cover(cover)

    def on_field_confirm(self, device, p):
        cover = self.covers.get(p["id"])
        if cover is None:
            self.emit("alarm", alarm="confirm_without_request", id=p["id"],
                      text="实物确认查无对应盖沟记录")
            return
        if p.get("marker") and p["marker"] not in cover["blocks"]:
            self.emit("alarm", alarm="confirm_marker_stray", id=cover["id"],
                      marker=p["marker"], text="实物确认的标桩不在申请封堵范围内")
        cover["field_confirm"] = {"marker": p.get("marker"), "cover": p.get("cover"),
                                  "report_seq": self.seq}
        self.finalize_cover(cover)

    def finalize_cover(self, cover):
        """器具读回加班组实物确认，盖沟才算落实并归属。"""
        if cover["state"] == "covered" or not cover["tool_cover"] \
                or not cover["field_confirm"]:
            return
        if cover["field_confirm"].get("cover") != "closed":
            return
        cover["state"] = "covered"
        for mark in cover["blocks"]:
            self.openings[mark] = "sealed"
        segment = cover["segment"]
        problems = []
        clearance = self.clearance.get(segment)
        if clearance is None or clearance["status"] != "verified":
            status = clearance["status"] if clearance else "unmeasured"
            entry = {"segment": segment, "cover_id": cover["id"], "clearance": status,
                     "providers": sorted(self.present_providers(segment)),
                     "span_mm": self.marks_span(segment),
                     "text": f"{segment} 净距未证实（{status}）却已覆盖，需揭开核查"}
            self.uncover.append(entry)
            problems.append(entry["text"])
        if cover["decision"] != "approved":
            problems.append(f"{cover['id']} 未经批准已覆盖")
        self.emit("decision", decision="cover_executed", id=cover["id"],
                  segment=segment, problems=problems)

    def marks_span(self, segment):
        ends = self.site.segments.get(segment, ())
        points = [self.marks_common.get(mark) for mark in ends]
        if any(point is None for point in points):
            return None
        return [min(points), max(points)]

    # ---- 窗口 ----

    def on_issued(self, device, p):
        record = {"id": p["id"], "customer": p["customer"], "provider": p["provider"],
                  "basis": p.get("basis"), "report_seq": self.seq}
        self.issued.append(record)
        verdict, reasons = self.check_issued(record)
        record["check"] = verdict
        self.emit("decision", decision="issued_check", id=record["id"],
                  customer=record["customer"], provider=record["provider"],
                  verdict=verdict, reasons=reasons)

    def check_issued(self, record):
        """核发只认已有连续试验和实际到户连接。"""
        basis = next((t for t in self.tries
                      if t["id"] == record["basis"] and t["ok"]), None)
        if basis is None:
            return "invalid", [f"依据试验 {record['basis']} 不存在或未通过"]
        current = [j for j in self.joins
                   if j["customer"] == record["customer"]
                   and j["provider"] == record["provider"] and self.join_current(j)]
        if not current:
            return "invalid", ["没有符合现行图的到户接头"]
        segment = self.current_segment(current[-1]["joint"])
        if segment not in basis["segments"]:
            return "invalid", [f"依据试验未覆盖现行段 {segment}"]
        return "valid", []

    def on_apply(self, device, p):
        customer, provider = p["customer"], p["provider"]
        self.applies.append({"customer": customer, "provider": provider,
                             "report_seq": self.seq})
        if customer not in self.site.customers:
            self.emit("alarm", alarm="apply_unknown", customer=customer)
            return
        if provider not in self.site.providers:
            self.emit("alarm", alarm="apply_unknown", customer=customer,
                      provider=provider)
            return
        answer = self.evaluate_service(customer, provider)
        self.emit("decision", decision="answer", customer=customer, provider=provider,
                  status=answer["status"], summary=answer["summary"],
                  missing=answer["missing"], notes=answer["notes"])

    # ---- 逐户评估 ----

    def evaluate_service(self, customer, provider):
        """一户一专业的现状：可接入 / 已核发 / 要暂停 / 待上报。"""
        joins = [j for j in self.joins
                 if j["customer"] == customer and j["provider"] == provider]
        current = [j for j in joins if self.join_current(j)]
        superseded = [j for j in joins if not self.join_current(j)]
        issued = [i for i in self.issued
                  if i["customer"] == customer and i["provider"] == provider]
        missing, notes, basis = [], [], None
        uncover_segments = {u["segment"] for u in self.uncover}
        if current:
            join = current[-1]
            segment = self.current_segment(join["joint"])
            tries = [t for t in self.tries if t["provider"] == provider and t["ok"]
                     and segment in t["segments"]]
            basis = {"joint": join["joint"], "segment": segment, "port": join["port"],
                     "join_seq": join["report_seq"],
                     "tries": [t["id"] for t in tries]}
            if not tries:
                missing.append(f"{segment} 缺少{PROVIDER_LABEL.get(provider, provider)}"
                               f"连续试验覆盖")
            if segment in uncover_segments:
                missing.append(f"{segment} 已覆盖但净距未证实，需揭开核查")
            clearance = self.clearance.get(segment)
            if clearance and clearance["status"] == "pending":
                for pair in clearance["pairs"].values():
                    labels = "×".join(PROVIDER_LABEL.get(p, p)
                                      for p in pair["providers"])
                    notes.append(f"{segment} 净距待复测（{labels} 最坏 "
                                 f"{pair['worst_mm']:g}mm、最好 {pair['best_mm']:g}mm，"
                                 f"需 ≥{pair['required_mm']}mm），已列入监理清单")
            elif clearance and clearance["status"] == "violated":
                missing.append(f"{segment} 净距叠加误差后不合格")
            status = "ready" if not missing else "blocked"
        elif superseded:
            join = superseded[-1]
            segment = self.current_segment(join["joint"])
            missing.append(f"接头 {join['joint']} 已调线至 {segment}"
                           f"（{self.joint_rev[join['joint']]}），需按现行图重报接头")
            if segment not in self.coverage.get(provider, ()):
                missing.append(f"{segment} 缺少{PROVIDER_LABEL.get(provider, provider)}"
                               f"连续试验覆盖")
            status = "blocked"
        else:
            missing.append("尚无到户连接（join）上报")
            status = "pending"
        if issued:
            last = issued[-1]
            still_valid = (status == "ready" and basis is not None
                           and last["basis"] in basis["tries"])
            status = "issued_valid" if still_valid else "issued_review"
            if not still_valid:
                notes.insert(0, f"早前核发 {last['id']}（依据 {last['basis']}）需复核")
        return {"status": status, "summary": STATUS_SUMMARY[status],
                "missing": missing, "notes": notes, "basis": basis,
                "next": NEXT_STEP[status]}

    def window_answer(self, customer):
        """窗口给一户的完整答复：各专业状态、户级小结和可查的往来记录。"""
        providers = {provider: self.evaluate_service(customer, provider)
                     for provider in self.site.providers}
        done = [p for p, r in providers.items()
                if r["status"] in ("ready", "issued_valid")]
        waiting = [p for p in providers if p not in done]
        if not waiting:
            household = "全部专业具备送用条件"
        elif done:
            household = (f"{'、'.join(PROVIDER_LABEL.get(p, p) for p in done)} 已具备；"
                         f"只待另一专业："
                         f"{'、'.join(PROVIDER_LABEL.get(p, p) for p in waiting)}")
        else:
            household = "各专业均待补证"
        history = [row for row in self.journal
                   if (row["kind"] == "report"
                       and isinstance(row.get("payload"), dict)
                       and row["payload"].get("customer") == customer)
                   or (row["kind"] == "decision" and row.get("customer") == customer)
                   or (row["kind"] == "decision" and row.get("decision") == "line_change"
                       and customer in row.get("affected_customers", []))]
        return {"customer": customer, "providers": providers,
                "household": household, "history": history}

    def customers_view(self):
        view = {}
        for customer in self.site.customers:
            answer = self.window_answer(customer)
            view[customer] = {"household": answer["household"],
                              "providers": {p: r["status"]
                                            for p, r in answer["providers"].items()}}
        return view

    # ---- 监理与查询视图 ----

    def opening_state(self, mark):
        return self.openings.get(mark, "open")

    def reserved_openings(self):
        reserved = defaultdict(list)
        for cover in self.covers.values():
            if cover["decision"] == "approved" and cover["state"] != "covered":
                for mark in cover["blocks"]:
                    reserved[mark].append(cover["id"])
        return reserved

    def access_view(self, joint):
        """一个接头的各条接入路径：哪些还确定可用。"""
        reserved = self.reserved_openings()
        paths = []
        for path in self.site.access_paths.get(joint, []):
            states = {o: self.opening_state(o) for o in path}
            available = all(state == "open" for state in states.values()) \
                and not any(o in reserved for o in path)
            paths.append({"openings": path, "states": states, "available": available})
        return paths

    def supervisor(self):
        """监理视图：待复测区段、不合格段、揭开核查和开口状态。"""
        pending, violated = [], []
        for segment, clearance in sorted(self.clearance.items()):
            if clearance["status"] not in ("pending", "violated"):
                continue
            joints = [j for j in self.site.access_paths
                      if self.current_segment(j) == segment]
            access = {j: self.access_view(j) for j in joints}
            schedulable = any(path["available"]
                              for paths in access.values() for path in paths)
            entry = {"segment": segment, "pairs": clearance["pairs"],
                     "span_mm": clearance["span_mm"], "access": access,
                     "schedulable": schedulable}
            (pending if clearance["status"] == "pending" else violated).append(entry)
        return {"pending_resurvey": pending, "violated": violated,
                "uncover": self.uncover, "unlocated_sections": self.unlocated,
                "openings": self.openings_view(),
                "alarms": [row for row in self.journal if row["kind"] == "alarm"]}

    def covers_view(self):
        return [{"id": c["id"], "segment": c["segment"], "blocks": c["blocks"],
                 "decision": c["decision"], "reasons": c["reasons"],
                 "state": c["state"], "accepted": c["accepted"],
                 "tool_cover": bool(c["tool_cover"]),
                 "field_confirm": bool(c["field_confirm"]),
                 "evidence": c["evidence"]}
                for c in (self.covers[cid] for cid in self.cover_order)]

    def openings_view(self):
        reserved = self.reserved_openings()
        return {mark: {"state": self.opening_state(mark),
                       "reserved_by": reserved.get(mark, [])}
                for mark in self.site.marks}


FieldState.KNOWN_EVENTS = {name[3:] for name in dir(FieldState)
                           if name.startswith("on_")}


class FieldHandler(BaseHTTPRequestHandler):
    """窗口、监理与班组的查询和上报入口。"""

    def log_message(self, format, *args):
        return

    def reply(self, status, value):
        data = json.dumps(value, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        target = urlsplit(self.path)
        path, query = target.path, parse_qs(target.query)
        state = self.server.state
        with state.lock:
            if path == "/events":
                try:
                    after = int(query.get("after", ["0"])[0])
                    limit = int(query.get("limit", ["50"])[0])
                    if after < 0 or not 1 <= limit <= 250:
                        raise ValueError
                except ValueError:
                    self.reply(400, {"error": "after 必须非负，limit 必须介于 1 和 250"})
                    return
                rows = state.journal[after : after + limit]
                self.reply(200, {"events": rows,
                                 "after": rows[-1]["seq"] if rows else after})
            elif path == "/customers":
                self.reply(200, state.customers_view())
            elif path.startswith("/window/"):
                customer = path[len("/window/"):]
                if customer not in state.site.customers:
                    self.reply(404, {"error": "未知商户"})
                else:
                    self.reply(200, state.window_answer(customer))
            elif path == "/covers":
                self.reply(200, {"covers": state.covers_view()})
            elif path == "/supervisor":
                self.reply(200, state.supervisor())
            elif path == "/openings":
                self.reply(200, state.openings_view())
            else:
                self.reply(404, {"error": "地址不存在"})

    def do_POST(self):
        if urlsplit(self.path).path != "/report":
            self.reply(404, {"error": "上报地址不存在"})
            return
        state = self.server.state
        try:
            size = int(self.headers["Content-Length"])
            if not 0 < size <= 65536:
                raise ValueError
            message = json.loads(self.rfile.read(size))
            device, event, payload = message["device"], message["event"], message["payload"]
            if device not in state.site.channels or not isinstance(payload, dict):
                raise ValueError
            if not isinstance(event, str) or event not in FieldState.KNOWN_EVENTS:
                self.reply(400, {"error": f"未知消息类型 {event!r}"})
                return
        except (KeyError, ValueError, TypeError):
            self.reply(400, {"error": "请提供已登记设备、消息类型和对象格式的 payload"})
            return
        entries = state.ingest(device, event, payload, origin="report")
        self.server.notify_window(entries)
        self.reply(202, {"seq": entries[-1]["seq"],
                         "decisions": [e for e in entries if e["kind"] != "report"]})


class FieldServer(ThreadingHTTPServer):
    """绑定回环地址的联调服务，可跟随设备回放并把答复回投发件。"""

    def __init__(self, port, state, feed=None, notify=False):
        super().__init__(("127.0.0.1", port), FieldHandler)
        self.state = state
        self.feed = feed
        self.notify = notify

    def notify_window(self, entries):
        """把盖沟裁决和窗口答复回投到设备发件，供窗口机具查收。"""
        if not (self.feed and self.notify):
            return
        for row in entries:
            if row["kind"] != "decision" or row.get("decision") not in ("answer", "cover"):
                continue
            message = {"device": "window", "payload": row}
            try:
                request = Request(self.feed + "/outbox", method="POST",
                                  data=json.dumps(message, ensure_ascii=False)
                                  .encode("utf-8"),
                                  headers={"Content-Type": "application/json"})
                with urlopen(request, timeout=3):
                    pass
            except OSError:
                pass


def ingest_trace(state, trace):
    """按到达顺序回放班次记录。"""
    with Path(trace).open(encoding="utf-8") as source:
        for line in source:
            envelope = json.loads(line)
            state.ingest(envelope["device"], envelope["event"], envelope["payload"],
                         origin="feed", cursor=envelope.get("cursor"))


def pull_feed(state, feed, after=0, on_entries=None):
    """从设备回放服务拉一轮，返回 (新游标, 条数)。"""
    total = 0
    while True:
        with urlopen(f"{feed}/events?after={after}&limit=250", timeout=5) as response:
            page = json.load(response)
        for envelope in page["events"]:
            entries = state.ingest(envelope["device"], envelope["event"],
                                   envelope["payload"], origin="feed",
                                   cursor=envelope["cursor"])
            if on_entries:
                on_entries(entries)
            total += 1
        after = page["after"]
        if not page["events"]:
            return after, total


def feed_loop(server, interval, stop):
    """持续跟随设备回放，班组的新上报随到随入。"""
    after = 0
    while not stop.is_set():
        try:
            after, _ = pull_feed(server.state, server.feed, after=after,
                                 on_entries=server.notify_window)
        except OSError:
            pass
        stop.wait(interval)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--site", default="fixtures/site.json")
    sub = parser.add_subparsers(dest="action", required=True)

    replay_p = sub.add_parser("replay", help="回放班次记录并给出每户答复")
    replay_p.add_argument("trace")

    serve_p = sub.add_parser("serve", help="开启窗口与监理查询服务")
    serve_p.add_argument("--port", type=int, default=9070)
    serve_p.add_argument("--trace", help="服务启动前先回放的记录")
    serve_p.add_argument("--feed", help="设备回放服务地址，持续跟随")
    serve_p.add_argument("--poll", type=float, default=1.0)
    serve_p.add_argument("--notify", action="store_true",
                         help="把盖沟裁决和窗口答复回投到设备发件")

    sync_p = sub.add_parser("sync", help="从设备回放服务一次性拉取")
    sync_p.add_argument("--feed", required=True)

    args = parser.parse_args()
    state = FieldState(load_site(args.site))

    if args.action == "replay":
        ingest_trace(state, args.trace)
        print(json.dumps({
            "customers": {c: state.window_answer(c) for c in state.site.customers},
            "covers": state.covers_view(),
            "supervisor": state.supervisor(),
        }, ensure_ascii=False, indent=2))
        return
    if args.action == "sync":
        after, total = pull_feed(state, args.feed)
        print(json.dumps({"ingested": total, "after": after}, ensure_ascii=False))
        return
    if args.trace:
        ingest_trace(state, args.trace)
    server = FieldServer(args.port, state, feed=args.feed, notify=args.notify)
    stop = Event()
    if args.feed:
        Thread(target=feed_loop, args=(server, args.poll, stop), daemon=True).start()
    print(f"监听 http://127.0.0.1:{server.server_address[1]}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()


if __name__ == "__main__":
    main()
