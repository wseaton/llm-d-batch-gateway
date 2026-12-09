"""Command line: `python -m gwbench PHASE [--quick] [--out DIR] [--target local|k8s ...]`."""

from __future__ import annotations

import argparse
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from gwbench import api, asymmetries, batch, cluster_phases, env, size, startup
from gwbench.cluster import SIDES as CLUSTER_SIDES
from gwbench.cluster import Cluster, default_gateway_node
from gwbench.common import RUST_DIR, CommandError, DiskLow, Json, check_disk, log, write_json
from gwbench.kube import Kube, public_context
from gwbench.plan import FULL, QUICK, Plan
from gwbench.stack import LIMITS, PROJECT, SIDES, Role, SideName, Stack
from gwbench.stats import METHOD as STATS_METHOD

SCHEMA_VERSION = 1
PHASES = ("size", "startup", "api", "batch")
CLUSTER_ONLY = ("deploy", "teardown", "real-model")


def parse_args(argv: list[str]) -> argparse.Namespace:
    """Command line arguments."""
    parser = argparse.ArgumentParser(prog="gwbench", description=__doc__)
    parser.add_argument("phase", choices=(*PHASES, "all", *CLUSTER_ONLY))
    parser.add_argument("--target", choices=("local", "k8s"), default="local")
    parser.add_argument("--context", help="kube context (k8s target)")
    parser.add_argument("--namespace", help="namespace (k8s target)")
    parser.add_argument("--rust-image", help="Rust image reference, repo@sha256:... (k8s deploy and dry run)")
    parser.add_argument("--gateway-node", help="node for every gateway pod (default: first cd-hp-a96-genoa node by name)")
    parser.add_argument("--dry-run", action="store_true", help="k8s: render every manifest and validate it client-side; change nothing")
    parser.add_argument("--real-model-lines", type=int, default=200)
    parser.add_argument("--real-model-runs", type=int, help="runs per side (default 1 quick, 3 full)")
    parser.add_argument("--real-model-max-tokens", type=int, default=256)
    parser.add_argument("--quick", action="store_true", help="smoke-test plan, a few minutes")
    parser.add_argument("--out", type=Path, help="output directory (default rust/target/bench/<UTC timestamp>)")
    parser.add_argument("--keep-stack", action="store_true", help="leave the bench stack running afterwards")
    parser.add_argument("--reuse-stack", action="store_true", help="use a running bench stack as is")
    parser.add_argument(
        "--rust-log",
        default="info",
        help="RUST_LOG of the Rust containers (default info, as shipped; info logs one line per request)",
    )
    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    """Run the requested phases and write results.json after each one."""
    args = parse_args(argv)
    plan = QUICK if args.quick else FULL
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    if args.target == "k8s":
        return main_cluster(args, plan, stamp)
    if args.phase in CLUSTER_ONLY:
        raise SystemExit(f"{args.phase} needs --target k8s")
    out: Path = args.out or RUST_DIR / "target" / "bench" / stamp
    out.mkdir(parents=True, exist_ok=True)
    phases = list(PHASES) if args.phase == "all" else [args.phase]
    check_disk()
    stack = Stack(rust_log=args.rust_log)
    stack.pin_images()
    results: dict[str, Json] = {
        "schema_version": SCHEMA_VERSION,
        "run": {
            "id": stamp,
            "mode": plan.mode,
            "phases": list(phases),
            "started_at": datetime.now(UTC).isoformat(),
            "compose_project": PROJECT,
            "rust_log": args.rust_log,
            "plan": plan.to_json(),
            "estimated_full_api_phase_s": FULL.estimate_api_s(),
        },
        "environment": env.collect(),
        "limits": {
            **{role: {key: value for key, value in limit.items()} for role, limit in LIMITS.items()},
            "loadgen": {"cpus": plan.loadgen_cpus, "memory": plan.loadgen_memory},
        },
        "asymmetries": asymmetries.as_json(),
        "memory_method": STATS_METHOD.format(interval=0.5),
    }
    results_path = out / "results.json"
    write_json(results_path, results)
    needs_stack = any(phase != "size" for phase in phases)
    started = time.monotonic()
    try:
        if needs_stack and not args.reuse_stack:
            stack.down()
            stack.up()
        for phase in phases:
            log(f"phase {phase}")
            if phase == "size":
                results["size"] = size.measure(out / "work")
            elif phase == "startup":
                stop_background(stack)
                results["startup"] = startup.measure(stack, plan)
            elif phase == "api":
                stop_background(stack)
                results["api"] = api.measure(stack, plan, out)
            elif phase == "batch":
                results["batch"] = batch.measure(stack, plan, out)
            write_json(results_path, results)
    except (CommandError, DiskLow) as error:
        log(f"stopped: {error}")
        results["aborted"] = str(error)
        return_code = 1
    else:
        return_code = 0
    finally:
        run = results["run"]
        if isinstance(run, dict):
            run["finished_at"] = datetime.now(UTC).isoformat()
            run["wall_s"] = time.monotonic() - started
        write_json(results_path, results)
        if needs_stack and not args.keep_stack:
            stack.down()
    log(f"results: {results_path}")
    print(results_path)
    return return_code


def main_cluster(args: argparse.Namespace, plan: Plan, stamp: str) -> int:
    """The k8s target: deploy, teardown, dry run, or measurement phases writing results.json."""
    if not args.context or not args.namespace:
        raise SystemExit("--target k8s needs --context and --namespace")
    kube = Kube(context=args.context, namespace=args.namespace)
    out: Path = args.out or RUST_DIR / "target" / "bench" / f"k8s-{stamp}"
    out.mkdir(parents=True, exist_ok=True)
    gateway_node = args.gateway_node or default_gateway_node(args.context)
    rust_image = args.rust_image
    if rust_image is None and not args.dry_run and args.phase != "deploy":
        api_workload = CLUSTER_SIDES[SideName.RUST].workloads[Role.API]
        rust_image = kube.read("get", f"{api_workload.kind}/{api_workload.name}", "-o", "jsonpath={.spec.template.spec.containers[0].image}").strip()
    if rust_image is None:
        raise SystemExit(f"{args.phase} {'--dry-run ' if args.dry_run else ''}needs --rust-image")
    cluster = Cluster(kube=kube, rust_image=rust_image, gateway_node=gateway_node, work_dir=out / "k8s")
    if args.dry_run:
        files = cluster.render()
        cluster.validate(files)
        log(f"rendered manifests: {files[0].parent}")
        print(files[0].parent)
        return 0
    if args.phase == "deploy":
        cluster.deploy()
        return 0
    if args.phase == "teardown":
        cluster.teardown()
        return 0
    phases = list(PHASES) if args.phase == "all" else [args.phase]
    results: dict[str, Json] = {
        "schema_version": SCHEMA_VERSION,
        "run": {
            "id": stamp,
            "target": "k8s",
            "mode": plan.mode,
            "phases": list(phases),
            "started_at": datetime.now(UTC).isoformat(),
            "context": public_context(args.context),
            "namespace": args.namespace,
            "plan": plan.to_json(),
        },
        "environment": cluster_phases.environment(cluster),
        "limits": cluster_phases.limits(cluster),
        "asymmetries": asymmetries.cluster_as_json(),
        "memory_method": cluster_phases.RESOURCE_METHOD,
    }
    results_path = out / "results.json"
    write_json(results_path, results)
    started = time.monotonic()
    return_code = 0
    try:
        for phase in phases:
            log(f"phase {phase}")
            if phase == "size":
                results["size"] = cluster_phases.size(cluster)
            elif phase == "startup":
                results["startup"] = cluster_phases.startup(cluster, plan)
            elif phase == "api":
                results["api"] = cluster_phases.api(cluster, plan, out)
            elif phase == "batch":
                results["batch"] = cluster_phases.batch(cluster, plan, out)
            elif phase == "real-model":
                runs = args.real_model_runs or (1 if args.quick else 3)
                results["real_model"] = cluster_phases.real_model(
                    cluster, plan, args.real_model_lines, runs, args.real_model_max_tokens, out
                )
            write_json(results_path, results)
    except CommandError as error:
        log(f"stopped: {error}")
        results["aborted"] = str(error)
        return_code = 1
    finally:
        run = results["run"]
        if isinstance(run, dict):
            run["finished_at"] = datetime.now(UTC).isoformat()
            run["wall_s"] = time.monotonic() - started
        write_json(results_path, results)
    log(f"results: {results_path}")
    print(results_path)
    return return_code


def stop_background(stack: Stack) -> None:
    """Stop worker and gc containers of both sides."""
    stack.stop(*(side.services[role] for side in SIDES.values() for role in (Role.WORKER, Role.GC)))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
