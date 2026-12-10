import argparse
import os

from app.domain.contracts import PROFILE


def parser():
    root = argparse.ArgumentParser(prog="python3 -m app", description=PROFILE["summary"])
    root.add_argument("--db", default=os.environ.get("CATALOG_DB", "data/catalog.sqlite3"),
                      help="SQLite state file")
    root.add_argument("--actor", default="local-operator")
    root.add_argument("--role", choices=("editor", "publisher", "viewer"), default="publisher")
    commands = root.add_subparsers(dest="command", required=True)
    for name, help_text in {
        "seed": "Load the local sample data", "profile": "Print fields and operation names",
        "demo": "Run the sample catalog and query cases", "status": "Check database and active generation",
        "releases": "Inspect release and policy history",
    }.items():
        commands.add_parser(name, help=help_text)
    search = commands.add_parser("search", help="Run a query from JSON")
    search.add_argument("input")
    search.add_argument("--observe", action="store_true")
    preview = commands.add_parser("preview", help="Preview a staged policy on a draft snapshot")
    preview.add_argument("input")
    for name in ("ingest", "stage", "publish", "rollback", "operate"):
        edit = commands.add_parser(name, help="Apply a versioned JSON change")
        edit.add_argument("input")
        edit.add_argument("--key", required=True, help="Retry key, unique per actor")
    responses = commands.add_parser("feedback", help="Record feedback on a visible result")
    responses.add_argument("input")
    metrics = commands.add_parser("measurements", help="Read indicators for a released version")
    metrics.add_argument("generation", type=int)
    changes = commands.add_parser("deltas", help="Page through staged change metadata")
    changes.add_argument("--after", type=int, default=0)
    changes.add_argument("--ceiling", type=int)
    changes.add_argument("--limit", type=int, default=25)
    events = commands.add_parser("audit", help="Read the mutation trail")
    events.add_argument("--after", type=int, default=0)
    signoff = commands.add_parser("signoff", help="夜班报修词表 96 张留样验单、并发自检与签发")
    signoff_actions = signoff.add_subparsers(dest="signoff_action", required=True)
    verify = signoff_actions.add_parser("verify", help="核验 96 张留样并输出修正后的验单报告")
    verify.add_argument("--vocab", choices=("old", "new"), default="new",
                        help="受验词表：new=含 puff 的新词表（默认），old=现行旧词表")
    verify.add_argument("--samples", help="可选留样 JSON（含 samples 数组），默认内置 96 张")
    verify.add_argument("--out", help="把验单报告 JSON 写入该路径")
    verify.add_argument("--markdown", help="把班长可读的 Markdown 验单写入该路径")
    sign = signoff_actions.add_parser("sign", help="凭验单签发词表；同键重试只生效一次")
    sign.add_argument("--key", required=True, help="签发重试键，同账号同键重放读回同一回执")
    sign.add_argument("--report", help="verify 产出的报告 JSON；缺省则现场核验默认新词表")
    sign.add_argument("--vocab", choices=("old", "new"), default="new")
    sign.add_argument("--receipt-out", help="把签发回执 JSON 写入该路径")
    concurrency = signoff_actions.add_parser("concurrency",
                                             help="8 人并发核验，检查每人等待是否 <= 0.15 秒")
    concurrency.add_argument("--workers", type=int, default=8)
    concurrency.add_argument("--limit", type=float, default=0.15)
    serve = commands.add_parser("serve", help="Start the standard-library HTTP service")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", default=8000, type=int)
    serve.add_argument("--seed", action="store_true")
    return root
