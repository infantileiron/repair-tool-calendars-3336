from pathlib import Path
import logging
import signal
import sys

from app.access import cli_actor, from_environment
from app.cli_args import parser
from app.errors import BusinessError, PayloadTooLarge
from app.http_api import create_server
from app.jsoncodec import MAX_BODY, dump, load, object_value
from app.service import CatalogService


def input_file(path):
    if path == "-":
        raw = sys.stdin.buffer.read(MAX_BODY + 1)
    else:
        with Path(path).open("rb") as handle:
            raw = handle.read(MAX_BODY + 1)
    if len(raw) > MAX_BODY:
        raise PayloadTooLarge("JSON input exceeds 1 MiB")
    return object_value(load(raw))


def stop_server(_signum, _frame):
    raise KeyboardInterrupt


def handle_signoff(args, actor):
    from app.signoff import (
        VOCABULARIES,
        SignoffService,
        concurrent_verification_check,
        render_markdown,
        verify_batch,
    )

    service = SignoffService(args.db)
    action = args.signoff_action
    if action == "concurrency":
        check = concurrent_verification_check(workers=args.workers,
                                             limit_seconds=args.limit)
        if not check["all_within_limit"] or not check["all_reports_identical"]:
            raise BusinessError("并发核验未满足 0.15 秒等待时限或验单结果不一致")
        return check
    if action == "verify":
        if args.samples:
            payload = input_file(args.samples)
            samples = payload["samples"] if isinstance(payload, dict) and "samples" in payload else payload
            current = service.current()
            baseline = {"key": current["vocab_key"], "name": "现行词表",
                        "version": current["version"], "checksum": current["checksum"]}
            report = verify_batch(samples=samples, vocabulary=VOCABULARIES[args.vocab],
                                  baseline=baseline)
        else:
            report = service.verify(actor=actor, vocab_key=args.vocab)
        if args.out:
            Path(args.out).write_text(dump(report) + "\n", encoding="utf-8")
        if args.markdown:
            Path(args.markdown).write_text(render_markdown(report), encoding="utf-8")
        return report
    if action == "sign":
        report = input_file(args.report) if args.report else service.verify(
            actor=actor, vocab_key=args.vocab)
        receipt = service.sign(actor, report, args.key)
        if args.receipt_out:
            Path(args.receipt_out).write_text(dump(receipt) + "\n", encoding="utf-8")
        return receipt
    raise BusinessError(f"Unknown signoff action: {action}")


def command_handler(args, service, actor):
    command = args.command
    if command == "serve":
        tokens = from_environment()
        if args.seed:
            service.seed()
        previous_handler = signal.signal(signal.SIGTERM, stop_server)
        with create_server((args.host, args.port), service, tokens) as server:
            print(dump({"status": "listening", "port": server.server_port}), flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                return None
            finally:
                signal.signal(signal.SIGTERM, previous_handler)
    if command in {"seed", "profile", "demo", "status"}:
        return getattr(service, command)()
    if command == "releases":
        return service.info(actor)
    if command == "deltas":
        return service.deltas(actor, args.after, args.ceiling, args.limit)
    if command == "audit":
        return {"events": service.events(actor, args.after)}
    if command == "measurements":
        return service.measurements(actor, args.generation)
    if command == "signoff":
        return handle_signoff(args, actor)
    body = input_file(args.input)
    if command == "search":
        return service.search(actor, body, args.observe)
    if command == "preview":
        return service.preview(actor, body)
    if command == "feedback":
        return service.add_feedback(actor, body)
    return service.edit(actor, command, body, args.key)


def main(argv=None):
    args = parser().parse_args(argv)
    logging.basicConfig(level=logging.WARNING)
    try:
        actor = cli_actor(args.actor, args.role)
        service = CatalogService(args.db)
        result = command_handler(args, service, actor)
        if result is not None:
            print(dump(result))
    except BusinessError as error:
        print(dump(error.body()), file=sys.stderr)
        return 2
    except (ValueError, OSError) as error:
        print(dump({"error": "configuration", "message": str(error)}), file=sys.stderr)
        return 2
    return 0
