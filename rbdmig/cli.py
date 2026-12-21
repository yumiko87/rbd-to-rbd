"""CLI entry point for 'rbd-migrate'."""
import argparse
import sys

from . import __version__, config, contract, doctor, engine, jsonout, progress
from .util import Die, Exit, format_bytes, out


def _add_sync_flags(p, include_presync=True):
    p.add_argument("--engine", choices=("diff", "librbd", "blocksync", "auto"), default=None,
                   help="Sync engine (diff|librbd|blocksync|auto)")
    p.add_argument("--concurrency", type=int, default=None, metavar="N",
                   help="Parallel worker count for librbd/blocksync (1..128)")
    p.add_argument("--whole-object", choices=("never", "auto", "always"), default=None,
                   help="Use --whole-object for diff/export-diff (never|auto|always)")
    p.add_argument("--bwlimit", type=int, default=None, metavar="MBPS", help="Bandwidth limit in MB/s (0=unlimited)")
    if include_presync:
        p.add_argument("--max-passes", type=int, default=None, metavar="N", help="Maximum pre-sync passes")
        p.add_argument("--delta-limit", type=int, default=None, metavar="MB", help="Converge when delta <= MB")
        p.add_argument("--target-downtime", type=float, default=None, metavar="SEC",
                       help="Estimated cutover downtime convergence target in seconds (0=disabled)")
        p.add_argument("--allow-resize", action="store_true", default=None, help="Resize smaller dest image to match source")


def _add_cutover_flags(p):
    p.add_argument("--verify", choices=("diff", "full", "none"), default=None, help="Verification mode at cutover")
    p.add_argument("--keep-final-snap", action="store_true", default=None, help="Keep final snapshot on both clusters")
    p.add_argument("--force-online", action="store_true", default=None, help="Allow cutover even with active source watchers")
    p.add_argument("--no-warm-cutover", dest="warm_cutover", action="store_false", default=None,
                   help="Skip automatic online warm-delta pass before PRE_CUTOVER_CMD")
    p.add_argument("--quiesce-cmd", default=None, metavar="CMD",
                   help="Hook command run immediately before final snapshot (e.g. fsfreeze -f /mnt)")
    p.add_argument("--unquiesce-cmd", default=None, metavar="CMD",
                   help="Hook command always run right after final snapshot (e.g. fsfreeze -u /mnt)")


def _build_parser():
    p = argparse.ArgumentParser(
        prog="rbd-migrate",
        description="Nearly-zero-downtime Ceph RBD to Ceph RBD image migration.",
    )
    p.add_argument("--version", action="version", version="%(prog)s " + __version__)
    p.add_argument("--conf", default=None, help="Path to rbd-migrate.conf (default: $RBDMIG_CONF)")

    sub = p.add_subparsers(dest="cmd", required=True)

    # doctor
    sp = sub.add_parser("doctor", help="Check binaries, config, and both Ceph clusters")
    sp.add_argument("--write-check", action="store_true", help="Create/snap/remove a 4 MiB probe image on dest pool")
    sp.add_argument("--json", action="store_true", help="Print JSON result on stdout")

    # list
    sp = sub.add_parser("list", help="List source and destination RBD images")
    sp.add_argument("--side", choices=("src", "dst", "both"), default="both")
    sp.add_argument("--src-pool", default=None)
    sp.add_argument("--dst-pool", default=None)
    sp.add_argument("--no-status", action="store_true", help="Skip rbd status watcher checks")
    sp.add_argument("--json", action="store_true")

    # watchers
    sp = sub.add_parser("watchers", help="Check active watchers on source (and optional dest) image")
    sp.add_argument("src", help="Source image ([pool/]image)")
    sp.add_argument("dst", nargs="?", default=None, help="Optional destination image ([pool/]image)")
    sp.add_argument("--json", action="store_true")

    # plan
    sp = sub.add_parser("plan", help="Run read-only preflight checks on a source->dest image pair")
    sp.add_argument("src", help="Source image ([pool/]image)")
    sp.add_argument("dst", help="Destination image ([pool/]image)")
    _add_sync_flags(sp, include_presync=True)
    sp.add_argument("--verify", choices=("diff", "full", "none"), default=None)
    sp.add_argument("--json", action="store_true")

    # presync
    sp = sub.add_parser("presync", help="Online pre-sync passes while source keeps running (0 downtime)")
    sp.add_argument("src", help="Source image ([pool/]image)")
    sp.add_argument("dst", help="Destination image ([pool/]image)")
    _add_sync_flags(sp, include_presync=True)
    sp.add_argument("--verify", choices=("diff", "full", "none"), default=None)
    sp.add_argument("--progress-json", action="store_true", help="Emit @@ JSON progress events on stdout")

    # sync
    sp = sub.add_parser("sync", help="Run one additional online incremental delta pass")
    sp.add_argument("target", help="Pair key or source image ([pool/]image)")
    sp.add_argument("dst", nargs="?", default=None, help="Destination image if target is source spec")
    sp.add_argument("--bwlimit", type=int, default=None, metavar="MBPS")
    sp.add_argument("--progress-json", action="store_true")

    # cutover
    sp = sub.add_parser("cutover", help="Execute final delta sync during cutover window")
    sp.add_argument("target", help="Pair key or source image ([pool/]image)")
    sp.add_argument("dst", nargs="?", default=None, help="Destination image if target is source spec")
    sp.add_argument("--bwlimit", type=int, default=None, metavar="MBPS")
    sp.add_argument("--cold", action="store_true", help="Allow cutover without prior presync")
    _add_cutover_flags(sp)
    sp.add_argument("--progress-json", action="store_true")

    # migrate
    sp = sub.add_parser("migrate", help="One-shot presync + cutover")
    sp.add_argument("src", help="Source image ([pool/]image)")
    sp.add_argument("dst", help="Destination image ([pool/]image)")
    _add_sync_flags(sp, include_presync=True)
    _add_cutover_flags(sp)
    sp.add_argument("--progress-json", action="store_true")

    # abort
    sp = sub.add_parser("abort", help="Delete tool snapshots and retire incomplete migration state")
    sp.add_argument("target", help="Pair key or source image ([pool/]image)")
    sp.add_argument("dst", nargs="?", default=None)
    sp.add_argument("--json", action="store_true")

    # status
    sp = sub.add_parser("status", help="Show active and completed migration pairs")
    sp.add_argument("--json", action="store_true")

    return p


def _opts_from_args(cfg, args):
    return engine.RunOpts.from_cfg(
        cfg,
        engine=getattr(args, "engine", None),
        concurrency=getattr(args, "concurrency", None),
        whole_object=getattr(args, "whole_object", None),
        max_passes=getattr(args, "max_passes", None),
        delta_limit_mb=getattr(args, "delta_limit", None),
        target_downtime_s=getattr(args, "target_downtime", None),
        warm_cutover=getattr(args, "warm_cutover", None),
        bwlimit_mbps=getattr(args, "bwlimit", None),
        verify=getattr(args, "verify", None),
        allow_resize=getattr(args, "allow_resize", None),
        keep_final_snap=getattr(args, "keep_final_snap", None),
        force_online=getattr(args, "force_online", None),
        cold=getattr(args, "cold", None),
        quiesce_cmd=getattr(args, "quiesce_cmd", None),
        unquiesce_cmd=getattr(args, "unquiesce_cmd", None),
    )


def main(argv=None):
    progress.reset()
    parser = _build_parser()
    args = parser.parse_args(argv)
    if getattr(args, "progress_json", False):
        progress.enable()

    try:
        cfg = config.load(conf_override=args.conf)

        if args.cmd == "doctor":
            if args.json:
                with jsonout.stdout_to_stderr() as real_out:
                    res = doctor.run_doctor(cfg, write_check=args.write_check)
                    jsonout.emit_json(res, stream=real_out)
                return contract.EXIT_OK if res["passed"] else contract.EXIT_FAIL
            res = doctor.run_doctor(cfg, write_check=args.write_check)
            return contract.EXIT_OK if res["passed"] else contract.EXIT_FAIL

        if args.cmd == "list":
            data = engine.list_images(
                cfg,
                side=args.side,
                src_pool=args.src_pool,
                dst_pool=args.dst_pool,
                include_status=not args.no_status,
            )
            if args.json:
                jsonout.emit_json(data)
                return contract.EXIT_OK
            for side_label, rows in (("SOURCE", data["src"]), ("DEST", data["dst"])):
                if not rows:
                    continue
                out("%s images:" % side_label)
                for r in rows:
                    out("  %-30s %10s  used=%-10s watchers=%d  fast-diff=%s" % (
                        r["spec"],
                        format_bytes(r["size"]),
                        format_bytes(r["used_size"]),
                        r["watcher_count"],
                        "yes" if r["fast_diff"] else "no",
                    ))
            return contract.EXIT_OK

        if args.cmd == "watchers":
            data = engine.check_watchers(cfg, args.src, args.dst)
            if args.json:
                jsonout.emit_json(data)
            else:
                out("src %s: %d watcher(s)" % (data["src"]["spec"], data["src"]["count"]))
                if data["dst"]:
                    out("dst %s: %d watcher(s)" % (data["dst"]["spec"], data["dst"]["count"]))
            return contract.EXIT_OK

        if args.cmd == "plan":
            opts = _opts_from_args(cfg, args)
            if args.json:
                with jsonout.stdout_to_stderr() as real_out:
                    res = engine.plan_pair(cfg, args.src, args.dst, opts=opts, emit_lines=True)
                    jsonout.emit_json(res, stream=real_out)
                return contract.EXIT_OK if res["passed"] else contract.EXIT_FAIL
            res = engine.plan_pair(cfg, args.src, args.dst, opts=opts, emit_lines=True)
            out("Plan %s (fails=%d, warns=%d)" % ("PASSED" if res["passed"] else "FAILED", res["fails"], res["warns"]))
            return contract.EXIT_OK if res["passed"] else contract.EXIT_FAIL

        if args.cmd == "presync":
            opts = _opts_from_args(cfg, args)
            engine.presync_pair(cfg, args.src, args.dst, opts=opts)
            return contract.EXIT_OK

        if args.cmd == "sync":
            opts = _opts_from_args(cfg, args)
            engine.sync_pair(cfg, args.target, args.dst, opts=opts)
            return contract.EXIT_OK

        if args.cmd == "cutover":
            opts = _opts_from_args(cfg, args)
            engine.cutover_pair(cfg, args.target, args.dst, opts=opts)
            return contract.EXIT_OK

        if args.cmd == "migrate":
            opts = _opts_from_args(cfg, args)
            engine.migrate_pair(cfg, args.src, args.dst, opts=opts)
            return contract.EXIT_OK

        if args.cmd == "abort":
            if args.json:
                with jsonout.stdout_to_stderr() as real_out:
                    res = engine.abort_pair(cfg, args.target, args.dst)
                    jsonout.emit_json(res, stream=real_out)
                return contract.EXIT_OK
            engine.abort_pair(cfg, args.target, args.dst)
            return contract.EXIT_OK

        if args.cmd == "status":
            data = engine.status_all(cfg)
            if args.json:
                jsonout.emit_json(data)
                return contract.EXIT_OK
            if not data["pairs"]:
                out("No migration states in %s" % data["state_root"])
                return contract.EXIT_OK
            for st in data["pairs"]:
                out("%-40s %-14s pass=%s delta=%s downtime=%s" % (
                    st["key"],
                    st.get("phase"),
                    st.get("pass_no"),
                    format_bytes(st.get("last_delta_bytes")),
                    ("%.2fs" % st["downtime"]) if st.get("downtime") is not None else "-",
                ))
            return contract.EXIT_OK

    except Exit as e:
        return e.code
    except Die as e:
        sys.stderr.write("ERROR: %s\n" % e)
        sys.stderr.flush()
        return contract.EXIT_FAIL
    except KeyboardInterrupt:
        sys.stderr.write("\nInterrupted.\n")
        return contract.EXIT_INTERRUPTED
    return contract.EXIT_OK
