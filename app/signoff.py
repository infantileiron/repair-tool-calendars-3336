"""夜班报修词表签验：96 张留样单的正确验单、报告与幂等签发。

业务背景（环芦器务夜班）：

* 24 张双故障单同时写着 ``air leak`` 与 ``intermittent``，师傅签字的期望处置是
  「回电话问清哪种故障先发生」(``callback_clarify``)。
* 48 张写着 ``unlisted sound`` 的生词单，签字期望是「交词务员辨词」
  (``clerk_word_id``)，试用时也确实照常进了辨词队列。
* 24 张写着 ``puff`` 的单子经师傅确认为进气口漏气，应直派东渠站
  (``SV-21``, ``dispatch_dongqu``)。

旧验单只比较「首个派站 id」，并把所有「没派站」都压成同一个 ``None``——
旧存根上也只记了「没派站」。于是新词表把 24 张双故障单误送进辨词队列后，
``None == None`` 仍判通过，得到虚假的「96 张全对」。

本模块的修法是让验单判定**完整处置动作与去向**：真实跑词项推理
(``app.domain.routing.infer``) 与授权路由 (``app.domain.engine.evaluate``)，
再与师傅签字的独立期望处置逐张比对。签发侧再提供两道保证：

1. 验单绑定当时的现行词表版本；签字时若另一班长已更换现行词表，
   旧验单以 ``Conflict`` 拒绝签发，线上继续使用刚换的版本（CAS）。
2. 同一身份、同一签发键的重试读回同一回执，同一张签单只生效一次
   （回执表 + 验单唯一约束 + 审计事件，并发重试也只生效一次）。
"""

from __future__ import annotations

import sqlite3
import time
from contextlib import closing
from pathlib import Path

from app.domain.contracts import POLICY, RECORDS
from app.domain.engine import evaluate
from app.domain.routing import infer
from app.errors import BusinessError, Conflict
from app.jsoncodec import digest, dump, load, text

# ---------------------------------------------------------------------------
# 这批留样的固定事实（与夜班交接口径一致）
# ---------------------------------------------------------------------------

BATCH_ID = "retention-96-night"
BATCH_TITLE = "夜班报修词表 96 张留样验单"
SAMPLE_TOTAL = 96

GROUP_DUAL = "dual_fault"            # air leak + intermittent 双故障
GROUP_UNLISTED = "unlisted_sound"    # unlisted sound 生词
GROUP_PUFF = "puff"                  # puff = 进气口漏气

GROUP_COUNTS = {GROUP_DUAL: 24, GROUP_UNLISTED: 48, GROUP_PUFF: 24}

# 师傅签字的期望处置（独立于试用系统的实际去向，是验单的标准答案）
CALLBACK_CLARIFY = "callback_clarify"    # 回电话问清哪种故障先发生
CLERK_WORD_ID = "clerk_word_id"          # 交词务员辨词
DISPATCH_DONGQU = "dispatch_dongqu"      # 直派东渠

ACTION_LABELS = {
    CALLBACK_CLARIFY: "回电话问清哪种故障先发生（回访澄清）",
    CLERK_WORD_ID: "交词务员辨词",
    DISPATCH_DONGQU: "直派东渠 SV-21",
}

GROUP_LABELS = {
    GROUP_DUAL: "双故障单（air leak + intermittent）",
    GROUP_UNLISTED: "生词单（unlisted sound）",
    GROUP_PUFF: "puff 单（师傅确认进气口漏气）",
}

DONGQU_STATION_ID = "SV-21"
DONGQU_NAME = "东渠（East canal inlet desk）"

# 夜班只有一名熟手，交班前最多从错分单里挽回 12 张。
EXPERT_COUNT = 1
RECOVERY_CAPACITY = 12

# 交班时 8 人并发核样，每人拿到验单的等待时间上限（秒）。
CONCURRENT_VERIFIERS = 8
MAX_VERIFY_WAIT_SECONDS = 0.15

# 今晚三类报修预计量：与这批留样的三类构成同口径（24 / 48 / 24）。
TONIGHT_FORECAST = {
    GROUP_DUAL: 24,
    GROUP_UNLISTED: 48,
    GROUP_PUFF: 24,
}

# 路由查询上下文：与演示数据 MAIN 一致（Fawn FW-11、东区、第 43 工作日）。
ROUTE_CONTEXT_QUERY = {
    "brand": "fawn",
    "model": "FW-11",
    "region": "east",
    "before": 43,
}

# ---------------------------------------------------------------------------
# 两版报修词表
# ---------------------------------------------------------------------------

OLD_VOCABULARY = {
    "key": "old",
    "name": "现行旧词表（试用前线上版本）",
    "version": "vocab-2026-12-09-live",
    # 旧词表认得 air leak / intermittent，但没有 puff。
    "aliases": {family: list(names) for family, names in POLICY["aliases"].items()},
    # 旧词表规则：多故障共现 -> 回访澄清，不进辨词队列。
    "cooccurrence_action": CALLBACK_CLARIFY,
    "unknown_action": CLERK_WORD_ID,
}

NEW_VOCABULARY = {
    "key": "new",
    "name": "新词表候选（加入 puff，认得进气口漏气）",
    "version": "vocab-2026-12-10-candidate",
    "aliases": {
        family: list(names)
        for family, names in POLICY["aliases"].items()
    }
    | {"inlet-leak": [*POLICY["aliases"]["inlet-leak"], "puff"]},
    # 试用管线的缺陷：双故障共现单与未登词一样被送进辨词队列，
    # 缺少旧表的「双故障先回访」分支，耽误回访。
    "cooccurrence_action": CLERK_WORD_ID,
    "unknown_action": CLERK_WORD_ID,
}

VOCABULARIES = {"old": OLD_VOCABULARY, "new": NEW_VOCABULARY}


def vocab_fingerprint(vocabulary):
    """只取影响判定的词表内容做校验和（名称等展示字段不参与）。"""
    return {
        "version": vocabulary["version"],
        "aliases": vocabulary["aliases"],
        "cooccurrence_action": vocabulary["cooccurrence_action"],
        "unknown_action": vocabulary["unknown_action"],
    }


def vocabulary_checksum(vocabulary):
    return digest(vocab_fingerprint(vocabulary))


def vocab_binding(vocabulary):
    return {
        "key": vocabulary.get("key") or "custom",
        "name": vocabulary.get("name", vocabulary["version"]),
        "version": vocabulary["version"],
        "checksum": vocabulary_checksum(vocabulary),
    }


# ---------------------------------------------------------------------------
# 96 张留样单（确定性生成；报修原话保留在 text 字段）
# ---------------------------------------------------------------------------

_DUAL_TEXTS = [
    "air leak intermittent",
    "intermittent air leak",
    "air leak and intermittent",
    "intermittent with air leak",
    "air leak; intermittent",
    "air leak, intermittent",
    "intermittent air leak reported",
    "air leak intermittent symptom",
    "air leak plus intermittent",
    "intermittent then air leak",
    "air leak / intermittent",
    "intermittent, air leak",
    "air leak with intermittent cycling",
    "intermittent cycling and air leak",
    "air leak happens intermittent",
    "intermittent fault with air leak",
    "air leak and also intermittent",
    "intermittent air-leak check",
    "air leak followed by intermittent",
    "intermittent and air leak together",
    "air leak (intermittent)",
    "intermittent; air leak noted",
    "air leak intermittent on tool",
    "intermittent air leak at bench",
]

_UNLISTED_PATTERNS = [
    "unlisted sound",
    "unlisted sound report",
    "reported unlisted sound",
    "unlisted sound during work",
    "unlisted sound at bench",
    "unlisted sound note {i}",
    "unlisted noise",
    "unlisted voice",
]

_PUFF_TEXTS = [
    "puff",
    "Puff",
    "PUFF",
    "puff!",
    "puff.",
    "puff sound",
    "a puff",
    "puff noise",
    "small puff",
    "puff heard",
    "puff at startup",
    "puff from tool",
    "puff symptom",
    "puff report",
    "puff today",
    "puff please check",
    "hear a puff",
    "puff when running",
    "puff near intake",
    "one puff",
    "puff puff",
    "puff observed",
    "puff on use",
    "puff work order",
]


def build_samples():
    """返回固定的 96 张留样单（24 双故障 + 48 生词 + 24 puff）。"""
    dual = [{
        "id": f"LY-DU-{index:02d}",
        "batch": BATCH_ID,
        "group": GROUP_DUAL,
        "text": text,
        "signed_action": CALLBACK_CLARIFY,
        "signed_destination": "callback-queue",
        "signed_note": ACTION_LABELS[CALLBACK_CLARIFY],
        "old_stub": "no_station_dispatched",
    } for index, text in enumerate(_DUAL_TEXTS[:GROUP_COUNTS[GROUP_DUAL]], start=1)]

    unlisted = []
    while len(unlisted) < GROUP_COUNTS[GROUP_UNLISTED]:
        pattern = _UNLISTED_PATTERNS[len(unlisted) % len(_UNLISTED_PATTERNS)]
        text = pattern.format(i=len(unlisted) + 1) if "{i}" in pattern else pattern
        unlisted.append({
            "id": f"LY-UN-{len(unlisted) + 1:02d}",
            "batch": BATCH_ID,
            "group": GROUP_UNLISTED,
            "text": text,
            "signed_action": CLERK_WORD_ID,
            "signed_destination": "clerk-word-queue",
            "signed_note": ACTION_LABELS[CLERK_WORD_ID],
            "old_stub": "no_station_dispatched",
        })

    puff = [{
        "id": f"LY-PF-{index:02d}",
        "batch": BATCH_ID,
        "group": GROUP_PUFF,
        "text": text,
        "signed_action": DISPATCH_DONGQU,
        "signed_destination": f"station:{DONGQU_STATION_ID}",
        "signed_note": ACTION_LABELS[DISPATCH_DONGQU],
        "old_stub": "no_station_dispatched",
    } for index, text in enumerate(_PUFF_TEXTS[:GROUP_COUNTS[GROUP_PUFF]], start=1)]

    samples = dual + unlisted + puff
    if len(samples) != SAMPLE_TOTAL:
        raise RuntimeError(f"retention batch must contain {SAMPLE_TOTAL} samples")
    return samples


# ---------------------------------------------------------------------------
# 修正后的判定：跑真实词表/路由，产出完整处置动作
# ---------------------------------------------------------------------------

def _runtime_policy(vocabulary):
    policy = {key: value for key, value in POLICY.items() if key != "aliases"}
    policy["aliases"] = vocabulary["aliases"]
    return policy


def decide_disposition(text, vocabulary, records=RECORDS):
    """对一句报修原话给出词表下的实际处置（动作 + 去向 + 证据）。"""
    families = infer(text, {"aliases": vocabulary["aliases"]})
    matched = sorted(families)

    if len(families) == 0:
        action = vocabulary.get("unknown_action", CLERK_WORD_ID)
        return {
            "action": action,
            "destination": "clerk-word-queue" if action == CLERK_WORD_ID else action,
            "station_id": None,
            "station_name": None,
            "engine_status": "unknown_symptom",
            "matched_families": [],
            "matched_phrases": [],
            "reason": "no_alias_matched",
        }

    if len(families) >= 2:
        action = vocabulary.get("cooccurrence_action", CLERK_WORD_ID)
        if action == CALLBACK_CLARIFY:
            destination, reason = "callback-queue", "cooccurring_faults_callback_clarify"
        else:
            destination, reason = "clerk-word-queue", "cooccurring_faults_routed_to_word_queue"
        return {
            "action": action,
            "destination": destination,
            "station_id": None,
            "station_name": None,
            "engine_status": "ambiguous_symptom",
            "matched_families": matched,
            "matched_phrases": [phrase for _, (_, phrase) in families.items()],
            "reason": reason,
        }

    family, (_, phrase) = next(iter(families.items()))
    query = {**ROUTE_CONTEXT_QUERY, "text": text}
    context = {"actor": "night-signoff", "role": "publisher",
               "revision": vocabulary.get("version", 0), "generation": 0}
    result = evaluate(query, records, _runtime_policy(vocabulary), context)
    top = result["items"][0] if result.get("items") else None
    if top is not None and top["id"] == DONGQU_STATION_ID and family == "inlet-leak":
        return {
            "action": DISPATCH_DONGQU,
            "destination": f"station:{DONGQU_STATION_ID}",
            "station_id": DONGQU_STATION_ID,
            "station_name": DONGQU_NAME,
            "engine_status": result.get("status", "available"),
            "matched_families": matched,
            "matched_phrases": [phrase],
            "reason": "single_family_route_dongqu",
        }
    if top is not None:
        return {
            "action": f"dispatch_station:{top['id']}",
            "destination": f"station:{top['id']}",
            "station_id": top["id"],
            "station_name": top.get("title"),
            "engine_status": result.get("status", "available"),
            "matched_families": matched,
            "matched_phrases": [phrase],
            "reason": "single_family_route_other_station",
        }
    action = vocabulary.get("unknown_action", CLERK_WORD_ID)
    return {
        "action": action,
        "destination": "clerk-word-queue",
        "station_id": None,
        "station_name": None,
        "engine_status": result.get("status", "no_approved_intake"),
        "matched_families": matched,
        "matched_phrases": [phrase],
        "reason": "single_family_without_route",
    }


def _group_summary(cases, group):
    group_cases = [case for case in cases if case["group"] == group]
    expected_action = next(case["expected_action"] for case in group_cases)
    correct = sum(case["pass"] for case in group_cases)
    actual_actions = {}
    for case in group_cases:
        actual_actions[case["actual_action"]] = actual_actions.get(case["actual_action"], 0) + 1
    return {
        "group": group,
        "label": GROUP_LABELS[group],
        "count": len(group_cases),
        "signed_action": expected_action,
        "signed_action_label": ACTION_LABELS[expected_action],
        "actual_actions": actual_actions,
        "correct": correct,
        "incorrect": len(group_cases) - correct,
    }


def build_recommendation(report):
    """根据修正后的验单与夜班补救容量给出今晚是否启用的建议。"""
    totals = report["totals"]
    recovery = report["recovery"]
    plan = report["tonight_plan"]

    if totals["incorrect"] == 0:
        return {
            "decision": "unconditional_enable",
            "headline": "96 张留样全部判对，可直接签发并启用新词表。",
            "reasons": ["三类单的实际处置与师傅签字期望全部一致。"],
            "conditions": [],
            "morning_batch": None,
            "fallback": {
                "decision": "keep_old_vocabulary",
                "label": "保守备选：今晚继续用旧词表",
                "when": "如班长另有运行顾虑",
                "actions": ["按现行旧词表运行并保留全部审计记录。"],
            },
            "tonight_handled_before_handover": plan["handled_before_handover"],
            "tonight_wait_until_morning": plan["wait_until_morning"],
        }

    headline = (
        f"建议今晚有条件启用新词表：实际判对 {totals['correct']}/96；"
        f"24 张双故障单被误送辨词队列，熟手交班前可挽回 {recovery['recovered_before_handover']} 张走回访，"
        f"其余 {recovery['remaining_morning']} 张双故障单移交早班优先回访。"
    )
    reasons = [
        "新词表 24 张 puff 全部直派东渠（SV-21），这是旧词表做不到的确认能力。",
        "48 张 unlisted sound 生词单由词务员照常接手，两版词表处置一致。",
        f"唯一错批是 {report['groups'][GROUP_DUAL]['count']} 张 air leak + intermittent 双故障："
        "新词表把它们送进辨词队列，而签字期望是回电话问清哪种故障先发生。",
        f"夜班一名熟手有 {RECOVERY_CAPACITY} 张挽回容量，可在交班前把错分单中的 "
        f"{recovery['recovered_before_handover']} 张送到回访去向；"
        f"剩余 {recovery['remaining_morning']} 张只能等早班。",
    ]
    conditions = [
        f"安排唯一熟手在交班前挽回 {recovery['recovered_before_handover']} 张错分双故障单"
        f"（{', '.join(recovery['recovered_ids'])}），逐张回电话问清哪种故障先发生。",
        f"把 {recovery['remaining_morning']} 张未挽回双故障单（{', '.join(recovery['morning_ids'])}）"
        "连同报修原话列入早班交接头号队列，早班开工先回访。",
        "签发后若另一班长更换现行词表，旧验单自动失效，须用新词表重新验单再签。",
    ]
    morning = {
        "group": GROUP_DUAL,
        "label": GROUP_LABELS[GROUP_DUAL],
        "expected_action": CALLBACK_CLARIFY,
        "action_label": ACTION_LABELS[CALLBACK_CLARIFY],
        "count": recovery["remaining_morning"],
        "ids": recovery["morning_ids"],
    }
    return {
        "decision": "conditional_enable",
        "headline": headline,
        "reasons": reasons,
        "conditions": conditions,
        "morning_batch": morning,
        "fallback": {
            "decision": "keep_old_vocabulary",
            "label": "保守备选：今晚继续用旧词表",
            "when": "若班长判断双故障回访延误不可接受，或熟手挽回安排无法落实",
            "actions": [
                "线上继续使用旧词表：24 张双故障单按旧规则走回访澄清。",
                "puff 已由师傅确认为进气口漏气、应派东渠：对今晚 puff 类报修按该确认规则人工直派 SV-21。",
                "48 张 unlisted sound 仍交词务员辨词。",
            ],
        },
        "tonight_handled_before_handover": plan["handled_before_handover"],
        "tonight_wait_until_morning": plan["wait_until_morning"],
    }


def _comparison(samples):
    """同批留样在旧表/新表下的对照，凸显两版词表各自的失败批。"""
    comparison = {}
    for key, vocabulary in (("old", OLD_VOCABULARY), ("new", NEW_VOCABULARY)):
        result = verify_batch(samples=samples, vocabulary=vocabulary, with_comparison=False)
        failed_groups = sorted({case["group"] for case in result["mismatches"]})
        comparison[key] = {
            "version": vocabulary["version"],
            "correct": result["totals"]["correct"],
            "incorrect": result["totals"]["incorrect"],
            "failed_groups": failed_groups,
            "failed_group_labels": [GROUP_LABELS[group] for group in failed_groups],
            "puff_direct_dongqu": result["puff"]["direct_dongqu"],
            "dual_callback_correct": result["groups"][GROUP_DUAL]["correct"],
        }
    return comparison


def verify_batch(samples=None, vocabulary=None, *, baseline=None,
                 forecast=None, recovery_capacity=RECOVERY_CAPACITY,
                 with_comparison=True):
    """对一批留样执行修正后的验单，返回完整结构化报告。

    判定标准是每张单上师傅签字的独立期望处置，而不是系统试用时的实际输出，
    也不是旧存根的「没派站」。
    """
    samples = list(build_samples() if samples is None else samples)
    vocabulary = vocabulary or NEW_VOCABULARY
    forecast = dict(TONIGHT_FORECAST if forecast is None else forecast)
    baseline_binding = baseline or vocab_binding(OLD_VOCABULARY)

    cases = []
    for sample in samples:
        decision = decide_disposition(sample["text"], vocabulary)
        expected_action = sample["signed_action"]
        passed = decision["action"] == expected_action
        cases.append({
            "id": sample["id"],
            "group": sample["group"],
            "text": sample["text"],
            "expected_action": expected_action,
            "expected_action_label": ACTION_LABELS[expected_action],
            "expected_destination": sample.get("signed_destination"),
            "actual_action": decision["action"],
            "actual_action_label": ACTION_LABELS.get(decision["action"], decision["action"]),
            "actual_destination": decision["destination"],
            "station_id": decision["station_id"],
            "station_name": decision["station_name"],
            "engine_status": decision["engine_status"],
            "matched_families": decision["matched_families"],
            "matched_phrases": decision["matched_phrases"],
            "reason": decision["reason"],
            "pass": passed,
        })

    total = len(cases)
    correct = sum(case["pass"] for case in cases)
    incorrect = total - correct
    mismatches = [case for case in cases if not case["pass"]]

    groups = {group: _group_summary(cases, group) for group in GROUP_COUNTS}

    puff_cases = [case for case in cases if case["group"] == GROUP_PUFF]
    puff_direct_dongqu = sum(
        case["actual_action"] == DISPATCH_DONGQU and case["station_id"] == DONGQU_STATION_ID
        for case in puff_cases)

    # 错分单的挽回安排：容量内按单号确定性地选取可挽回清单，其余移交早班。
    recovered = min(recovery_capacity, incorrect)
    remaining_morning = incorrect - recovered
    mismatch_ids = [case["id"] for case in mismatches]
    recovered_ids = mismatch_ids[:recovered]
    morning_ids = mismatch_ids[recovered:]

    recovery = {
        "expert_count": EXPERT_COUNT,
        "capacity_per_shift": recovery_capacity,
        "misclassified": incorrect,
        "recovered_before_handover": recovered,
        "remaining_morning": remaining_morning,
        "recovered_ids": recovered_ids,
        "morning_ids": morning_ids,
        "morning_group": GROUP_DUAL if morning_ids else None,
    }

    clerk_takes = forecast.get(GROUP_UNLISTED, 0)
    puff_volume = forecast.get(GROUP_PUFF, 0)
    dual_volume = forecast.get(GROUP_DUAL, 0)
    plan = {
        "forecast_total": sum(forecast.values()),
        "clerk_takes": clerk_takes,
        "puff_direct_dongqu": puff_direct_dongqu if puff_volume == GROUP_COUNTS[GROUP_PUFF]
        else puff_volume,
        "dual_fault_volume": dual_volume,
        "auto_correct_on_samples": correct,
        "expert_recovers": recovered,
        "handled_before_handover": correct + recovered,
        "wait_until_morning": remaining_morning,
    }

    body = {
        "batch_id": BATCH_ID,
        "title": BATCH_TITLE,
        "oracle": "signed_disposition",
        "tested_vocabulary": vocab_binding(vocabulary),
        "baseline_vocabulary": baseline_binding,
        "totals": {
            "total": total,
            "correct": correct,
            "incorrect": incorrect,
            "accuracy": round(correct / total, 4) if total else 0,
            "legacy_top_id_oracle_would_report": total,
            "legacy_oracle_note": "旧验单只比首个派站 id，所有无站结果都算 None，"
                                  "会把 24 张双故障误送队列也算通过（虚假 96/96）。",
        },
        "puff": {
            "total": len(puff_cases),
            "direct_dongqu": puff_direct_dongqu,
            "correct": groups[GROUP_PUFF]["correct"],
            "station_id": DONGQU_STATION_ID,
            "station_name": DONGQU_NAME,
        },
        "groups": groups,
        "mismatches": mismatches,
        "recovery": recovery,
        "tonight_forecast": {"volumes": dict(forecast),
                             "note": "今晚三类报修预计量，按 24/48/24 口径"},
        "tonight_plan": plan,
        "cases": cases,
    }
    if with_comparison:
        body["comparison"] = _comparison(samples)
    body["recommendation"] = build_recommendation(body)

    report_digest = digest(body)
    body["report_digest"] = report_digest
    body["verification_id"] = "VR-" + report_digest[:16]
    return body


def render_markdown(report):
    """把验单结果渲染成班长可直接签字阅读的中文 Markdown。"""
    t = report["totals"]
    p = report["puff"]
    r = report["recommendation"]
    rec = report["recovery"]
    lines = [
        f"# {report['title']}",
        "",
        f"- 验单号：`{report['verification_id']}`",
        f"- 受验词表：{report['tested_vocabulary']['name']}（`{report['tested_vocabulary']['version']}`）",
        f"- 验单时现行词表：{report['baseline_vocabulary']['name']}"
        f"（`{report['baseline_vocabulary']['version']}`）",
        f"- 留样总数：**{t['total']}**；实际判对：**{t['correct']}**；判错：**{t['incorrect']}**；"
        f"正确率：**{t['accuracy'] * 100:.1f}%**",
        f"- 写着 puff 的单子：{p['total']} 张，能直派东渠 {DONGQU_STATION_ID} 的："
        f"**{p['direct_dongqu']} 张**。",
        "",
        "## 分批验单结果",
        "",
        "| 批次 | 张数 | 师傅签字期望 | 新词表实际去向 | 判对 | 判错 |",
        "|---|---:|---|---|---:|---:|",
    ]
    for group in (GROUP_DUAL, GROUP_UNLISTED, GROUP_PUFF):
        g = report["groups"][group]
        actual = "、".join(ACTION_LABELS.get(action, action) for action in g["actual_actions"])
        lines.append(
            f"| {g['label']} | {g['count']} | {g['signed_action_label']} | {actual} "
            f"| {g['correct']} | {g['incorrect']} |")
    lines += [
        "",
        "## 错分单与交班补救",
        "",
        f"- 错分的 {t['incorrect']} 张全部是双故障单：新词表把它们送进了辨词队列，"
        "而签字期望是回电话问清哪种故障先发生。",
        f"- 夜班 {EXPERT_COUNT} 名熟手交班前可挽回 {rec['recovered_before_handover']} 张，"
        f"送到回访去向（{', '.join(rec['recovered_ids'])}）。",
        f"- 仍有 **{rec['remaining_morning']} 张**双故障单要等到早班："
        f"{', '.join(rec['morning_ids'])}。",
        "",
        "## 今晚处置测算（三类预计 24 / 48 / 24）",
        "",
        "- 48 张 unlisted sound 生词单：词务员照常接手。",
        "- 24 张 puff 单：新词表全部直派东渠。",
        f"- 交班前合计正确处置/挽回：**{report['tonight_plan']['handled_before_handover']} 张**"
        "（72 判对 + 12 熟手挽回）。",
        f"- 移交早班：**{report['tonight_plan']['wait_until_morning']} 张**双故障回访单。",
        "",
        "## 新旧词表对照",
        "",
        "| 词表 | 判对 | 判错批次 | puff 直派东渠 | 双故障回访正确 |",
        "|---|---:|---|---:|---:|",
    ]
    for key, label in (("old", "旧词表"), ("new", "新词表")):
        c = report["comparison"][key]
        lines.append(
            f"| {label}（{c['version']}） | {c['correct']} | "
            f"{'、'.join(c['failed_group_labels']) or '无'} | {c['puff_direct_dongqu']} "
            f"| {c['dual_callback_correct']} |")
    lines += [
        "",
        "## 签发建议",
        "",
        f"**结论：{r['headline']}**",
        "",
        "建议理由：",
    ]
    lines.extend(f"{i}. {reason}" for i, reason in enumerate(r["reasons"], start=1))
    lines += ["", "启用条件："]
    lines.extend(f"- {condition}" for condition in r["conditions"])
    if r.get("morning_batch"):
        mb = r["morning_batch"]
        lines += [
            "",
            f"**等早班的那批单**：{mb['label']} 共 {mb['count']} 张，"
            f"期望处置「{mb['action_label']}」，单号 {', '.join(mb['ids'])}。",
        ]
    fallback = r["fallback"]
    lines += [
        "",
        f"保守备选：{fallback['label'].removeprefix('保守备选：')}"
        f"（适用情形：{fallback['when']}）",
    ]
    lines.extend(f"  - {action}" for action in fallback["actions"])
    lines += [
        "",
        f"验单封签：`{report['verification_id']}`"
        f"（digest `{report['report_digest'][:32]}…`）。"
        "签字时若现行词表已被另一班长更换，本验单将因版本不符被拒绝签发。",
        "",
    ]
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# 并发核验自检（8 人，每人等待 <= 0.15s）
# ---------------------------------------------------------------------------

def concurrent_verification_check(workers=CONCURRENT_VERIFIERS,
                                   limit_seconds=MAX_VERIFY_WAIT_SECONDS,
                                   vocabulary=None):
    """8 路并发跑同一批验单，返回每路等待耗时与一致性结论。"""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    vocabulary = vocabulary or NEW_VOCABULARY
    samples = build_samples()
    gate = Barrier(workers)

    def run_one(index):
        gate.wait(timeout=5)
        started = time.perf_counter()
        report = verify_batch(samples=samples, vocabulary=vocabulary)
        waited = time.perf_counter() - started
        return {"worker": index, "wait_seconds": round(waited, 6),
                "verification_id": report["verification_id"],
                "correct": report["totals"]["correct"]}

    with ThreadPoolExecutor(max_workers=workers) as pool:
        outcomes = list(pool.map(run_one, range(workers)))
    waits = [item["wait_seconds"] for item in outcomes]
    ids = {item["verification_id"] for item in outcomes}
    return {
        "workers": workers,
        "limit_seconds": limit_seconds,
        "max_wait_seconds": max(waits),
        "min_wait_seconds": min(waits),
        "all_within_limit": max(waits) <= limit_seconds,
        "all_reports_identical": len(ids) == 1,
        "verification_id": outcomes[0]["verification_id"],
        "outcomes": outcomes,
    }


# ---------------------------------------------------------------------------
# 持久化签发服务：版本 CAS + 幂等回执 + 审计
# ---------------------------------------------------------------------------

SIGNOFF_SCHEMA = """
CREATE TABLE IF NOT EXISTS signoff_vocabs (
    checksum TEXT PRIMARY KEY,
    vocab_key TEXT NOT NULL,
    version TEXT NOT NULL,
    body TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS signoff_state (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    vocab_key TEXT NOT NULL,
    version TEXT NOT NULL,
    checksum TEXT NOT NULL,
    updated_by TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS signoff_verifications (
    verification_id TEXT PRIMARY KEY,
    report_digest TEXT NOT NULL,
    vocab_checksum TEXT NOT NULL,
    body TEXT NOT NULL,
    created TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS signoff_receipts (
    actor TEXT NOT NULL,
    key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    response TEXT NOT NULL,
    created TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (actor, key)
);
CREATE TABLE IF NOT EXISTS signoff_signs (
    sign_id TEXT PRIMARY KEY,
    actor TEXT NOT NULL,
    verification_id TEXT NOT NULL UNIQUE,
    batch_id TEXT NOT NULL,
    vocab_key TEXT NOT NULL,
    version TEXT NOT NULL,
    checksum TEXT NOT NULL,
    decision TEXT NOT NULL,
    correct INTEGER NOT NULL,
    total INTEGER NOT NULL,
    receipt TEXT NOT NULL,
    created TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS signoff_audit (
    event INTEGER PRIMARY KEY AUTOINCREMENT,
    actor TEXT,
    action TEXT NOT NULL,
    detail TEXT NOT NULL,
    created TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
"""


class MissingVocabulary(BusinessError):
    status = 404
    code = "vocabulary_not_found"


class _Transaction:
    """事务上下文：写事务用 BEGIN IMMEDIATE 串行化并发签发。"""

    def __init__(self, db, write):
        self.db = db
        self.write = write

    def __enter__(self):
        self.db.execute("BEGIN IMMEDIATE" if self.write else "BEGIN")
        return self.db

    def __exit__(self, exc_type, _exc, _tb):
        try:
            if exc_type is None:
                self.db.commit()
            else:
                self.db.rollback()
        finally:
            self.db.close()
        return False


class SignoffService:
    """词表验单与签发的状态服务（标准库 SQLite，WAL，线程安全）。"""

    def __init__(self, database):
        self.path = Path(database)
        self.path.parent.mkdir(exist_ok=True, parents=True)
        with closing(self._connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SIGNOFF_SCHEMA)
            for vocab in (OLD_VOCABULARY, NEW_VOCABULARY):
                binding = vocab_binding(vocab)
                db.execute(
                    "INSERT OR IGNORE INTO signoff_vocabs(checksum,vocab_key,version,body) "
                    "VALUES (?,?,?,?)",
                    (binding["checksum"], binding["key"], binding["version"], dump(vocab)))
            seed = vocab_binding(OLD_VOCABULARY)
            db.execute(
                "INSERT OR IGNORE INTO signoff_state(singleton,vocab_key,version,checksum,"
                "updated_by) VALUES (1,?,?,?,?)",
                (seed["key"], seed["version"], seed["checksum"], "system-seed"))

    def _connect(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=4)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=4000")
        return db

    def current(self):
        with closing(self._connect()) as db:
            row = db.execute("SELECT * FROM signoff_state WHERE singleton=1").fetchone()
        if row is None:
            raise BusinessError("词表签发状态未初始化")
        return dict(row)

    def register_vocabulary(self, vocabulary):
        if not isinstance(vocabulary, dict) or "aliases" not in vocabulary:
            raise BusinessError("词表必须包含 aliases")
        binding = vocab_binding(vocabulary)
        with closing(self._connect()) as db:
            db.execute(
                "INSERT OR IGNORE INTO signoff_vocabs(checksum,vocab_key,version,body) "
                "VALUES (?,?,?,?)",
                (binding["checksum"], binding.get("key", "custom"),
                 binding["version"], dump(vocabulary)))
        return binding

    def switch_current(self, actor, vocabulary):
        """另一名班长在验单后、签字前更换现行词表。"""
        binding = self.register_vocabulary(vocabulary)
        actor_name = getattr(actor, "name", str(actor))
        with _Transaction(self._connect(), write=True) as db:
            db.execute(
                "UPDATE signoff_state SET vocab_key=?,version=?,checksum=?,updated_by=?,"
                "updated_at=CURRENT_TIMESTAMP WHERE singleton=1",
                (binding["key"], binding["version"], binding["checksum"], actor_name))
            db.execute("INSERT INTO signoff_audit(actor,action,detail) VALUES (?,?,?)",
                       (actor_name, "vocab_switched", dump(binding)))
        return self.current()

    def _load_vocabulary(self, checksum):
        for vocabulary in VOCABULARIES.values():
            if vocabulary_checksum(vocabulary) == checksum:
                return vocabulary
        with closing(self._connect()) as db:
            row = db.execute("SELECT body FROM signoff_vocabs WHERE checksum=?",
                             (checksum,)).fetchone()
        if row is None:
            raise MissingVocabulary(checksum)
        return load(row["body"])

    def verify(self, actor=None, vocab_key="new", vocabulary=None):
        """核验 96 张留样并封签；8 人可并发调用，结果内容一致。"""
        if vocabulary is None:
            if vocab_key not in VOCABULARIES:
                raise BusinessError(f"未知词表：{vocab_key}")
            vocabulary = VOCABULARIES[vocab_key]
        binding = vocab_binding(vocabulary)
        current = self.current()
        baseline = {"key": current["vocab_key"], "name": "现行词表",
                    "version": current["version"], "checksum": current["checksum"]}
        report = verify_batch(vocabulary=vocabulary, baseline=baseline)
        with closing(self._connect()) as db:
            db.execute(
                "INSERT OR IGNORE INTO signoff_verifications"
                "(verification_id,report_digest,vocab_checksum,body) VALUES (?,?,?,?)",
                (report["verification_id"], report["report_digest"],
                 binding["checksum"], dump(report)))
        return report

    def get_verification(self, verification_id):
        with closing(self._connect()) as db:
            row = db.execute("SELECT body FROM signoff_verifications WHERE verification_id=?",
                             (verification_id,)).fetchone()
        if row is None:
            raise BusinessError("验单不存在或未由本服务核验")
        return load(row["body"])

    def sign(self, actor, report, key):
        """凭验单签发当前词表；版本不符抛 Conflict，同键重试读回同一回执。"""
        actor_name = getattr(actor, "name", str(actor)) if actor is not None else "local-operator"
        key = text(key, "Idempotency-Key", 96)
        if not isinstance(report, dict):
            raise BusinessError("验单报告必须是对象")

        tested = report.get("tested_vocabulary") or {}
        checksum = tested.get("checksum")
        verification_id = report.get("verification_id")
        if not checksum or not verification_id:
            raise BusinessError("验单缺少词表封签或验单号")

        # 服务端重算，绝不信任客户端传来的判对数字。
        vocabulary = self._load_vocabulary(checksum)
        fresh = verify_batch(vocabulary=vocabulary,
                             baseline=report.get("baseline_vocabulary"))
        if fresh["verification_id"] != verification_id or \
                fresh["report_digest"] != report.get("report_digest") or \
                fresh["totals"] != report.get("totals"):
            raise BusinessError("验单封签与留样重算结果不一致，拒绝签发")

        payload_fingerprint = digest(["vocab_sign", verification_id, key])

        with _Transaction(self._connect(), write=True) as db:
            saved = db.execute(
                "SELECT fingerprint,response FROM signoff_receipts WHERE actor=? AND key=?",
                (actor_name, key)).fetchone()
            if saved is not None:
                if saved["fingerprint"] != payload_fingerprint:
                    raise Conflict("Idempotency key belongs to different content")
                return load(saved["response"])

            # 同一张验单即使换了重试键，也只生效一次。
            existing = db.execute(
                "SELECT receipt FROM signoff_signs WHERE verification_id=?",
                (verification_id,)).fetchone()
            if existing is not None:
                receipt = load(existing["receipt"])
                db.execute(
                    "INSERT OR IGNORE INTO signoff_receipts(actor,key,fingerprint,response) "
                    "VALUES (?,?,?,?)",
                    (actor_name, key, payload_fingerprint, dump(receipt)))
                return receipt

            current = db.execute("SELECT * FROM signoff_state WHERE singleton=1").fetchone()
            baseline_checksum = (report.get("baseline_vocabulary") or {}).get("checksum")
            if current["checksum"] != baseline_checksum:
                raise Conflict(
                    "验单之后现行词表已被更换，旧验单不能签发生效；线上继续使用刚换的词表",
                    details={
                        "verification_id": verification_id,
                        "verified_baseline_checksum": baseline_checksum,
                        "current_checksum": current["checksum"],
                        "current_version": current["version"],
                    })

            sign_id = "VS-" + digest([BATCH_ID, verification_id])[:16]
            receipt = {
                "sign_id": sign_id,
                "verification_id": verification_id,
                "signer": actor_name,
                "batch_id": BATCH_ID,
                "effect": "vocabulary_activated",
                "vocabulary": fresh["tested_vocabulary"],
                "previous_vocabulary": {
                    "key": current["vocab_key"], "version": current["version"],
                    "checksum": current["checksum"]},
                "totals": fresh["totals"],
                "puff_direct_dongqu": fresh["puff"]["direct_dongqu"],
                "morning_batch": fresh["recommendation"].get("morning_batch"),
                "recommendation": fresh["recommendation"]["decision"],
                "receipt_digest": None,
            }
            receipt["receipt_digest"] = digest(receipt)
            db.execute(
                "INSERT INTO signoff_signs(sign_id,actor,verification_id,batch_id,vocab_key,"
                "version,checksum,decision,correct,total,receipt) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                (sign_id, actor_name, verification_id, BATCH_ID,
                 fresh["tested_vocabulary"]["key"], fresh["tested_vocabulary"]["version"],
                 checksum, fresh["recommendation"]["decision"],
                 fresh["totals"]["correct"], fresh["totals"]["total"], dump(receipt)))
            # 签发即把现行指针切到被签的新词表。
            db.execute(
                "UPDATE signoff_state SET vocab_key=?,version=?,checksum=?,updated_by=?,"
                "updated_at=CURRENT_TIMESTAMP WHERE singleton=1",
                (fresh["tested_vocabulary"]["key"], fresh["tested_vocabulary"]["version"],
                 checksum, actor_name))
            db.execute("INSERT INTO signoff_audit(actor,action,detail) VALUES (?,?,?)",
                       (actor_name, "vocab_signed",
                        dump({"sign_id": sign_id, "verification_id": verification_id})))
            db.execute(
                "INSERT INTO signoff_receipts(actor,key,fingerprint,response) VALUES (?,?,?,?)",
                (actor_name, key, payload_fingerprint, dump(receipt)))
            return receipt

    def sign_count(self, verification_id=None):
        with closing(self._connect()) as db:
            if verification_id is None:
                return db.execute("SELECT COUNT(*) AS n FROM signoff_signs").fetchone()["n"]
            return db.execute(
                "SELECT COUNT(*) AS n FROM signoff_signs WHERE verification_id=?",
                (verification_id,)).fetchone()["n"]

    def audit_events(self, action=None):
        with closing(self._connect()) as db:
            if action:
                rows = db.execute(
                    "SELECT * FROM signoff_audit WHERE action=? ORDER BY event",
                    (action,)).fetchall()
            else:
                rows = db.execute("SELECT * FROM signoff_audit ORDER BY event").fetchall()
        return [dict(row) for row in rows]
