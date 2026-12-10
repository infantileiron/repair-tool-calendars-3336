"""夜班报修词表签验的回归测试。

覆盖题目中的全部硬口径：
- 96 张留样的真实判对数量（72）与 puff 直派东渠数量（24）；
- 旧「只比派站 id / 无站即 None」验单为何会虚假报 96/96；
- 12 张熟手挽回、12 张等早班与启用建议；
- 8 人并发核验每人等待 <= 0.15 秒且结果一致；
- 核完到签字之间现行词表被换 -> 旧验单拒绝签发，线上保留新版；
- 回执丢失后同键重试，同一张签单只生效一次（含并发重试）；
- CLI 与 HTTP 端到端。
"""

import http.client
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from app.access import Actor
from app.domain.contracts import POLICY, RECORDS
from app.http_api import create_server
from app.search import validate_examples
from app.service import CatalogService
from app.signoff import (
    CONCURRENT_VERIFIERS,
    GROUP_DUAL,
    GROUP_PUFF,
    GROUP_UNLISTED,
    MAX_VERIFY_WAIT_SECONDS,
    NEW_VOCABULARY,
    OLD_VOCABULARY,
    RECOVERY_CAPACITY,
    DONGQU_STATION_ID,
    SignoffService,
    build_samples,
    concurrent_verification_check,
    render_markdown,
    verify_batch,
    vocabulary_checksum,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
NIGHT_LEAD = Actor("night-shift-lead", "publisher")
OTHER_LEAD = Actor("other-supervisor", "publisher")

# 另一名班长在核完后换上去的现行词表（版本/内容与旧表不同）。
SWAPPED_VOCABULARY = {
    "key": "other-night",
    "name": "另一班长刚换的现行词表",
    "version": "vocab-2026-12-10-other-swap",
    "aliases": {family: list(names) for family, names in POLICY["aliases"].items()},
    "cooccurrence_action": "callback_clarify",
    "unknown_action": "clerk_word_id",
}


class RetentionBatchTests(unittest.TestCase):
    def test_fixture_is_exactly_96_with_24_48_24_split(self):
        samples = build_samples()
        self.assertEqual(len(samples), 96)
        ids = [sample["id"] for sample in samples]
        self.assertEqual(len(ids), len(set(ids)))
        counts = {group: sum(1 for sample in samples if sample["group"] == group)
                  for group in (GROUP_DUAL, GROUP_UNLISTED, GROUP_PUFF)}
        self.assertEqual(counts, {GROUP_DUAL: 24, GROUP_UNLISTED: 48, GROUP_PUFF: 24})
        # 三张签字期望各自独立、与故事一致。
        self.assertEqual({s["signed_action"] for s in samples if s["group"] == GROUP_DUAL},
                         {"callback_clarify"})
        self.assertEqual({s["signed_action"] for s in samples if s["group"] == GROUP_UNLISTED},
                         {"clerk_word_id"})
        self.assertEqual({s["signed_action"] for s in samples if s["group"] == GROUP_PUFF},
                         {"dispatch_dongqu"})

    def test_corrected_verdict_new_table_is_72_of_96(self):
        report = verify_batch()
        totals = report["totals"]
        self.assertEqual(totals["total"], 96)
        self.assertEqual(totals["correct"], 72)
        self.assertEqual(totals["incorrect"], 24)
        self.assertAlmostEqual(totals["accuracy"], 0.75)

        groups = report["groups"]
        self.assertEqual((groups[GROUP_DUAL]["correct"], groups[GROUP_DUAL]["incorrect"]), (0, 24))
        self.assertEqual(groups[GROUP_DUAL]["actual_actions"], {"clerk_word_id": 24})
        self.assertEqual((groups[GROUP_UNLISTED]["correct"], groups[GROUP_UNLISTED]["incorrect"]),
                         (48, 0))
        self.assertEqual(groups[GROUP_UNLISTED]["actual_actions"], {"clerk_word_id": 48})
        self.assertEqual((groups[GROUP_PUFF]["correct"], groups[GROUP_PUFF]["incorrect"]), (24, 0))
        self.assertEqual(groups[GROUP_PUFF]["actual_actions"], {"dispatch_dongqu": 24})

        # 24 张错单全部是双故障单，且全部被新词表误送辨词队列。
        mismatches = report["mismatches"]
        self.assertEqual(len(mismatches), 24)
        self.assertEqual({case["group"] for case in mismatches}, {GROUP_DUAL})
        self.assertTrue(all(case["expected_action"] == "callback_clarify"
                            and case["actual_action"] == "clerk_word_id"
                            for case in mismatches))

    def test_puff_forms_all_direct_to_dongqu_sv21(self):
        report = verify_batch()
        self.assertEqual(report["puff"]["total"], 24)
        self.assertEqual(report["puff"]["direct_dongqu"], 24)
        self.assertEqual(report["puff"]["station_id"], DONGQU_STATION_ID)
        puff_cases = [case for case in report["cases"] if case["group"] == GROUP_PUFF]
        self.assertTrue(all(case["station_id"] == "SV-21"
                            and case["actual_destination"] == "station:SV-21"
                            for case in puff_cases))

    def test_old_table_handles_dual_but_not_puff(self):
        report = verify_batch(vocabulary=OLD_VOCABULARY, with_comparison=False)
        self.assertEqual(report["totals"]["correct"], 72)
        self.assertEqual(report["groups"][GROUP_DUAL]["correct"], 24)
        self.assertEqual(report["groups"][GROUP_DUAL]["actual_actions"],
                         {"callback_clarify": 24})
        self.assertEqual(report["groups"][GROUP_PUFF]["correct"], 0)
        self.assertEqual(report["puff"]["direct_dongqu"], 0)
        self.assertEqual(report["groups"][GROUP_UNLISTED]["correct"], 48)

    def test_comparison_makes_the_tradeoff_explicit(self):
        report = verify_batch()
        old = report["comparison"]["old"]
        new = report["comparison"]["new"]
        self.assertEqual(old["correct"], 72)
        self.assertEqual(old["failed_groups"], [GROUP_PUFF])
        self.assertEqual(old["puff_direct_dongqu"], 0)
        self.assertEqual(old["dual_callback_correct"], 24)
        self.assertEqual(new["correct"], 72)
        self.assertEqual(new["failed_groups"], [GROUP_DUAL])
        self.assertEqual(new["puff_direct_dongqu"], 24)
        self.assertEqual(new["dual_callback_correct"], 0)

    def test_recovery_plan_and_morning_batch(self):
        report = verify_batch()
        recovery = report["recovery"]
        self.assertEqual(recovery["capacity_per_shift"], RECOVERY_CAPACITY)
        self.assertEqual(recovery["misclassified"], 24)
        self.assertEqual(recovery["recovered_before_handover"], 12)
        self.assertEqual(recovery["remaining_morning"], 12)
        self.assertEqual(len(recovery["recovered_ids"]), 12)
        self.assertEqual(len(recovery["morning_ids"]), 12)
        self.assertFalse(set(recovery["recovered_ids"]) & set(recovery["morning_ids"]))
        self.assertEqual(recovery["morning_group"], GROUP_DUAL)

        plan = report["tonight_plan"]
        self.assertEqual(plan["clerk_takes"], 48)
        self.assertEqual(plan["puff_direct_dongqu"], 24)
        self.assertEqual(plan["handled_before_handover"], 84)  # 72 判对 + 12 挽回
        self.assertEqual(plan["wait_until_morning"], 12)

        recommendation = report["recommendation"]
        self.assertEqual(recommendation["decision"], "conditional_enable")
        morning = recommendation["morning_batch"]
        self.assertEqual(morning["count"], 12)
        self.assertEqual(morning["group"], GROUP_DUAL)
        self.assertEqual(morning["expected_action"], "callback_clarify")
        self.assertEqual(morning["ids"], recovery["morning_ids"])
        markdown = render_markdown(report)
        self.assertIn("72", markdown)
        self.assertIn("24 张", markdown)
        self.assertIn("早班", markdown)
        self.assertIn("LY-DU-13", markdown)

    def test_seal_is_deterministic(self):
        first = verify_batch()
        second = verify_batch()
        self.assertEqual(first["verification_id"], second["verification_id"])
        self.assertEqual(first["report_digest"], second["report_digest"])
        self.assertTrue(first["verification_id"].startswith("VR-"))

    def test_legacy_top_id_oracle_falsely_reports_all_96(self):
        """复现事故：现有 [query, expected_top_id] 验单把无站处置压成 None。"""
        samples = build_samples()
        policy = {**POLICY, "aliases": NEW_VOCABULARY["aliases"]}
        examples = []
        for sample in samples:
            query = {**{"brand": "fawn", "model": "FW-11", "region": "east", "before": 43},
                     "text": sample["text"]}
            expected_top = DONGQU_STATION_ID if sample["group"] == GROUP_PUFF else None
            examples.append([query, expected_top])
        actor = Actor("legacy-verifier", "publisher")
        legacy = validate_examples(RECORDS, policy, actor, examples,
                                   {"revision": 1, "generation": 1})
        self.assertEqual(legacy["total"], 96)
        self.assertEqual(legacy["matched"], 96)  # 虚假的 96 张全对
        # 同一批单换成签字处置 oracle 后只有 72 张真对。
        corrected = verify_batch()
        self.assertEqual(corrected["totals"]["correct"], 72)


class ConcurrentVerificationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="signoff-conc-")
        self.addCleanup(self.tmp.cleanup)
        self.service = SignoffService(Path(self.tmp.name) / "signoff.sqlite3")

    def test_eight_verifiers_each_wait_at_most_150ms_and_share_result(self):
        workers = CONCURRENT_VERIFIERS
        gate = Barrier(workers)

        def verify_one(_index):
            gate.wait(timeout=5)
            started = time.perf_counter()
            report = self.service.verify(actor=NIGHT_LEAD, vocab_key="new")
            waited = time.perf_counter() - started
            return waited, report["verification_id"], report["totals"]["correct"]

        with ThreadPoolExecutor(max_workers=workers) as pool:
            outcomes = list(pool.map(verify_one, range(workers)))

        waits = [outcome[0] for outcome in outcomes]
        for index, waited in enumerate(waits):
            self.assertLessEqual(waited, MAX_VERIFY_WAIT_SECONDS,
                                 f"verifier {index} waited {waited:.4f}s")
        self.assertEqual({outcome[1] for outcome in outcomes},
                         {self.service.verify(vocab_key="new")["verification_id"]})
        self.assertTrue(all(correct == 72 for _, _, correct in outcomes))

    def test_pure_concurrency_check_reports_sla_met(self):
        check = concurrent_verification_check()
        self.assertEqual(check["workers"], 8)
        self.assertLessEqual(check["max_wait_seconds"], 0.15)
        self.assertTrue(check["all_within_limit"])
        self.assertTrue(check["all_reports_identical"])


class SigningLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="signoff-sign-")
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "signoff.sqlite3"
        self.service = SignoffService(self.db)

    def test_sign_activates_vocab_and_lost_receipt_retry_is_one_effect(self):
        report = self.service.verify(actor=NIGHT_LEAD, vocab_key="new")
        receipt = self.service.sign(NIGHT_LEAD, report, "night-sign-key-001")
        self.assertEqual(receipt["effect"], "vocabulary_activated")
        self.assertEqual(receipt["verification_id"], report["verification_id"])
        self.assertEqual(receipt["signer"], "night-shift-lead")
        self.assertEqual(receipt["recommendation"], "conditional_enable")
        self.assertEqual(receipt["puff_direct_dongqu"], 24)

        current = self.service.current()
        self.assertEqual(current["checksum"], report["tested_vocabulary"]["checksum"])
        self.assertEqual(current["vocab_key"], "new")

        # 签发回执丢失：用同一个键重试同一次成功签发，读回完全相同的回执。
        retried = self.service.sign(NIGHT_LEAD, report, "night-sign-key-001")
        self.assertEqual(retried, receipt)
        self.assertEqual(self.service.sign_count(report["verification_id"]), 1)
        sign_events = self.service.audit_events("vocab_signed")
        self.assertEqual(len(sign_events), 1)
        self.assertEqual(json.loads(sign_events[0]["detail"])["sign_id"], receipt["sign_id"])

    def test_same_retry_key_with_different_content_conflicts(self):
        new_report = self.service.verify(vocab_key="new")
        self.service.sign(NIGHT_LEAD, new_report, "shared-key")
        old_report = self.service.verify(vocab_key="old")
        with self.assertRaisesRegex(Exception, "different content"):
            self.service.sign(NIGHT_LEAD, old_report, "shared-key")
        self.assertEqual(self.service.sign_count(), 1)

    def test_vocab_swap_between_verify_and_sign_blocks_stale_verification(self):
        report = self.service.verify(actor=NIGHT_LEAD, vocab_key="new")
        # 另一名班长在核完到签字之间换了现行词表。
        swapped = self.service.switch_current(OTHER_LEAD, SWAPPED_VOCABULARY)
        self.assertEqual(swapped["checksum"], vocabulary_checksum(SWAPPED_VOCABULARY))

        with self.assertRaisesRegex(Exception, "旧验单不能签发生效"):
            self.service.sign(NIGHT_LEAD, report, "stale-sign-key")

        # 旧验单不能签发生效；线上继续用刚换的那版；没有产生签单。
        current = self.service.current()
        self.assertEqual(current["checksum"], swapped["checksum"])
        self.assertEqual(current["updated_by"], "other-supervisor")
        self.assertEqual(self.service.sign_count(report["verification_id"]), 0)

        # 用新的现行版本重新验单后可以正常签发。
        refreshed = self.service.verify(actor=NIGHT_LEAD, vocab_key="new")
        self.assertEqual(refreshed["baseline_vocabulary"]["checksum"], swapped["checksum"])
        receipt = self.service.sign(NIGHT_LEAD, refreshed, "re-sign-after-swap")
        self.assertEqual(receipt["previous_vocabulary"]["checksum"], swapped["checksum"])
        self.assertEqual(self.service.current()["vocab_key"], "new")
        self.assertEqual(self.service.sign_count(), 1)

    def test_concurrent_identical_signs_take_effect_once(self):
        report = self.service.verify(actor=NIGHT_LEAD, vocab_key="new")
        workers = 8
        gate = Barrier(workers)

        def sign_once(_index):
            gate.wait(timeout=5)
            return self.service.sign(NIGHT_LEAD, report, "concurrent-shared-key")

        with ThreadPoolExecutor(max_workers=workers) as pool:
            receipts = list(pool.map(sign_once, range(workers)))

        serialized = {json.dumps(receipt, sort_keys=True, ensure_ascii=False)
                      for receipt in receipts}
        self.assertEqual(len(serialized), 1)
        self.assertEqual(self.service.sign_count(report["verification_id"]), 1)
        self.assertEqual(len(self.service.audit_events("vocab_signed")), 1)

    def test_tampered_report_is_rejected(self):
        report = self.service.verify(vocab_key="new")
        report["totals"]["correct"] = 96  # 试图把 72 改成 96
        with self.assertRaisesRegex(Exception, "封签"):
            self.service.sign(NIGHT_LEAD, report, "tampered-key")
        self.assertEqual(self.service.sign_count(), 0)


class CliSignoffTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="signoff-cli-")
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / "catalog.sqlite3"
        self.report_path = Path(self.tmp.name) / "report.json"
        self.markdown_path = Path(self.tmp.name) / "report.md"
        self.receipt_path = Path(self.tmp.name) / "receipt.json"

    def run_cli(self, *args):
        return subprocess.run(
            [sys.executable, "-m", "app", "--db", str(self.db), *args],
            cwd=REPO_ROOT, capture_output=True, text=True, encoding="utf-8", timeout=20)

    def test_cli_verify_report_sign_and_retry(self):
        verified = self.run_cli("signoff", "verify", "--vocab", "new",
                                 "--out", str(self.report_path),
                                 "--markdown", str(self.markdown_path))
        self.assertEqual(verified.returncode, 0, verified.stderr)
        report = json.loads(verified.stdout)
        self.assertEqual(report["totals"]["correct"], 72)
        self.assertEqual(report["totals"]["incorrect"], 24)
        self.assertEqual(report["puff"]["direct_dongqu"], 24)
        on_disk = json.loads(self.report_path.read_text(encoding="utf-8"))
        self.assertEqual(on_disk["verification_id"], report["verification_id"])
        markdown = self.markdown_path.read_text(encoding="utf-8")
        self.assertIn("实际判对：**72**", markdown)
        self.assertIn("等早班的那批单", markdown)

        signed = self.run_cli("signoff", "sign", "--key", "cli-night-key",
                              "--report", str(self.report_path),
                              "--receipt-out", str(self.receipt_path))
        self.assertEqual(signed.returncode, 0, signed.stderr)
        receipt = json.loads(signed.stdout)
        self.assertTrue(receipt["sign_id"].startswith("VS-"))
        self.assertEqual(receipt["puff_direct_dongqu"], 24)
        self.assertEqual(json.loads(self.receipt_path.read_text("utf-8"))["sign_id"],
                         receipt["sign_id"])

        # 回执丢失后用同一键重试：同一签单只生效一次。
        retried = self.run_cli("signoff", "sign", "--key", "cli-night-key",
                               "--report", str(self.report_path))
        self.assertEqual(retried.returncode, 0, retried.stderr)
        self.assertEqual(json.loads(retried.stdout)["sign_id"], receipt["sign_id"])

        concurrency = self.run_cli("signoff", "concurrency", "--workers", "8",
                                    "--limit", "0.15")
        self.assertEqual(concurrency.returncode, 0, concurrency.stderr)
        check = json.loads(concurrency.stdout)
        self.assertTrue(check["all_within_limit"], check)
        self.assertTrue(check["all_reports_identical"], check)
        self.assertLessEqual(check["max_wait_seconds"], 0.15)


VIEW_TOKEN = "signoff-viewer-token-local-only-0001"
PUBLISH_TOKEN = "signoff-publisher-token-local-only-002"


class HttpSignoffTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="signoff-http-")
        self.addCleanup(self.tmp.cleanup)
        self.catalog = CatalogService(Path(self.tmp.name) / "catalog.sqlite3")
        tokens = {VIEW_TOKEN: Actor("http-viewer", "viewer"),
                  PUBLISH_TOKEN: NIGHT_LEAD}
        self.server = create_server(("127.0.0.1", 0), self.catalog, tokens)
        self.thread = threading.Thread(target=self.server.serve_forever,
                                       kwargs={"poll_interval": 0.02}, daemon=True)
        self.thread.start()
        self.addCleanup(self.close_server)

    def close_server(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(2)

    def request(self, method, path, token=None, body=None, key=None):
        headers = {}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        if body is not None:
            headers["Content-Type"] = "application/json"
        if key is not None:
            headers["Idempotency-Key"] = key
        client = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=5)
        try:
            client.request(method, path, json.dumps(body) if body is not None else None, headers)
            response = client.getresponse()
            return response.status, json.loads(response.read())
        finally:
            client.close()

    def test_eight_http_verifiers_within_sla_and_sign_is_idempotent(self):
        barrier = Barrier(8)

        def verify(_index):
            barrier.wait(timeout=5)
            started = time.perf_counter()
            status, body = self.request("POST", "/v1/signoff/verify", PUBLISH_TOKEN,
                                        {"vocab": "new"})
            waited = time.perf_counter() - started
            return status, waited, body.get("verification_id"), body.get("totals", {}).get("correct")

        with ThreadPoolExecutor(max_workers=8) as pool:
            outcomes = list(pool.map(verify, range(8)))
        self.assertTrue(all(status == 200 for status, _, _, _ in outcomes))
        self.assertTrue(all(waited <= 0.15 for _, waited, _, _ in outcomes), outcomes)
        self.assertEqual({vid for _, _, vid, _ in outcomes}, {outcomes[0][2]})
        self.assertTrue(all(correct == 72 for _, _, _, correct in outcomes))

        report = self.catalog.signoff.get_verification(outcomes[0][2])
        status, receipt = self.request("POST", "/v1/signoff/sign", PUBLISH_TOKEN,
                                       {"report": report}, key="http-sign-key-1")
        self.assertEqual(status, 200, receipt)
        self.assertTrue(receipt["sign_id"].startswith("VS-"))
        status2, receipt2 = self.request("POST", "/v1/signoff/sign", PUBLISH_TOKEN,
                                         {"report": report}, key="http-sign-key-1")
        self.assertEqual(status2, 200, receipt2)
        self.assertEqual(receipt2["sign_id"], receipt["sign_id"])
        self.assertEqual(self.catalog.signoff.sign_count(report["verification_id"]), 1)

        # viewer 角色不能签发。
        status, forbidden = self.request("POST", "/v1/signoff/sign", VIEW_TOKEN,
                                         {"report": report}, key="http-sign-key-2")
        self.assertEqual(status, 403)
        self.assertIn("forbidden", forbidden.get("error", ""))


if __name__ == "__main__":
    unittest.main()
