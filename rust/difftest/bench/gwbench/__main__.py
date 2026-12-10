"""Command line: `python -m gwbench PHASE [--quick] [--out DIR] [--target local|k8s ...]`."""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from gwbench import api, asymmetries, batch, cluster_phases, env, size, startup
from gwbench.cluster import SIDES as CLUSTER_SIDES
from gwbench.cluster import Cluster, choose_nodes, teardown
from gwbench.common import RUST_DIR, CommandError, DiskLow, Json, check_disk, log, write_json
from gwbench.kube import Kube, public_context
from gwbench.plan import FULL, OPS, QUICK, Plan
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
    parser.add_argument("--gateway-node", help="node for every gateway pod of both sides (default: most free CPU)")
    parser.add_argument("--loadgen-node", help="node for the load generator (default: most free CPU after the gateway node)")
    parser.add_argument("--dry-run", action="store_true", help="k8s: render every manifest and validate it client-side; change nothing")
    parser.add_argument("--real-model-lines", type=int, default=200)
    parser.add_argument("--real-model-runs", type=int, help="runs per side (default 1 quick, 3 full)")
    parser.add_argument("--real-model-max-tokens", type=int, default=256)
    parser.add_argument("--quick", action="store_true", help="smoke-test plan, a few minutes")
    parser.add_argument("--ops", type=ops_list, help=f"api phase: comma-separated operations (default every one: {','.join(OPS)})")
    parser.add_argument("--concurrency", type=int_list, help="api phase: comma-separated concurrency levels")
    parser.add_argument("--warmup", type=int, help="api phase: warm-up seconds per run")
    parser.add_argument("--duration", type=int, help="api phase: measured seconds per run")
    parser.add_argument("--reps", type=int, help="api phase: repetitions per side, operation and concurrency")
    parser.add_argument("--out", type=Path, help="output directory (default rust/target/bench/<UTC timestamp>)")
    parser.add_argument("--keep-stack", action="store_true", help="leave the bench stack running afterwards")
    parser.add_argument("--reuse-stack", action="store_true", help="use a running bench stack as is")
    parser.add_argument(
        "--rust-log",
        default="info",
        help="RUST_LOG of the Rust containers (default info, as shipped; info logs one line per request)",
    )
    return parser.parse_args(argv)


def ops_list(value: str) -> tuple[str, ...]:
    """A comma-separated list of known operations."""
    ops = tuple(op.strip() for op in value.split(",") if op.strip())
    unknown = [op for op in ops if op not in OPS]
    if not ops or unknown:
        raise argparse.ArgumentTypeError(f"unknown operations {unknown}; known: {', '.join(OPS)}")
    return ops


def int_list(value: str) -> tuple[int, ...]:
    """A comma-separated list of positive integers."""
    try:
        numbers = tuple(int(part) for part in value.split(","))
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error
    if not numbers or min(numbers) < 1:
        raise argparse.ArgumentTypeError("every value must be a positive integer")
    return numbers


def plan_for(args: argparse.Namespace) -> Plan:
    """The quick or full plan with the api phase overrides of `args` applied."""
    plan = QUICK if args.quick else FULL
    overrides = {
        "ops": args.ops,
        "api_concurrency": args.concurrency,
        "api_warmup_s": args.warmup,
        "api_duration_s": args.duration,
        "api_reps": args.reps,
    }
    return dataclasses.replace(plan, **{key: value for key, value in overrides.items() if value is not None})


def main(argv: list[str]) -> int:
    """Run the requested phases and write results.json after each one."""
    args = parse_args(argv)
    plan = plan_for(args)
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
    if args.phase == "teardown" and not args.dry_run:
        teardown(kube)
        return 0
    if args.dry_run or args.phase == "deploy":
        gateway_node, loadgen_node = choose_nodes(args.context, args.gateway_node, args.loadgen_node)
    else:
        gateway_node, loadgen_node = live_nodes(kube)
        for given, live, flag in ((args.gateway_node, gateway_node, "--gateway-node"), (args.loadgen_node, loadgen_node, "--loadgen-node")):
            if given and given != live:
                raise SystemExit(f"{flag} {given} differs from the deployed placement ({live}); redeploy to move")
    rust_image = args.rust_image
    if rust_image is None and not args.dry_run and args.phase != "deploy":
        api_workload = CLUSTER_SIDES[SideName.RUST].workloads[Role.API]
        rust_image = kube.read("get", f"{api_workload.kind}/{api_workload.name}", "-o", "jsonpath={.spec.template.spec.containers[0].image}").strip()
    if rust_image is None:
        raise SystemExit(f"{args.phase} {'--dry-run ' if args.dry_run else ''}needs --rust-image")
    cluster = Cluster(kube=kube, rust_image=rust_image, gateway_node=gateway_node, loadgen_node=loadgen_node, work_dir=out / "k8s")
    if args.dry_run:
        files = cluster.render()
        cluster.validate(files)
        log(f"rendered manifests: {files[0].parent}")
        print(files[0].parent)
        return 0
    if args.phase == "deploy":
        cluster.deploy()
        return 0
    phases = list(PHASES) if args.phase == "all" else [args.phase]
    results_path = out / "results.json"
    invocation: dict[str, Json] = {"phases": list(phases), "started_at": datetime.now(UTC).isoformat()}
    results = previous_cluster_results(results_path, plan)
    environment = cluster_phases.environment(cluster)
    if results is None:
        results = {
            "schema_version": SCHEMA_VERSION,
            "run": {
                "id": stamp,
                "target": "k8s",
                "mode": plan.mode,
                "phases": [],
                "started_at": invocation["started_at"],
                "context": public_context(args.context),
                "namespace": args.namespace,
                "plan": plan.to_json(),
                "invocations": [],
            },
            "environment": environment,
            "limits": cluster_phases.limits(cluster),
            "asymmetries": asymmetries.cluster_as_json(),
            "memory_method": cluster_phases.RESOURCE_METHOD,
        }
    elif results["environment"] != environment:
        log("environment changed since the earlier phases in this results.json; keeping the newer reading")
        results["environment"] = environment
    run = results["run"]
    assert isinstance(run, dict)
    invocations = run["invocations"]
    assert isinstance(invocations, list)
    invocations.append(invocation)
    write_json(results_path, results)
    started = time.monotonic()
    return_code = 0
    try:
        for phase in phases:
            log(f"phase {phase}")
            readings = results.setdefault("tenants", [])
            assert isinstance(readings, list)
            readings.append(cluster_phases.tenants(cluster, phase))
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
            done = run["phases"]
            assert isinstance(done, list)
            if phase not in done:
                done.append(phase)
            write_json(results_path, results)
    except CommandError as error:
        log(f"stopped: {error}")
        invocation["aborted"] = str(error)
        return_code = 1
    finally:
        invocation["finished_at"] = datetime.now(UTC).isoformat()
        invocation["wall_s"] = time.monotonic() - started
        run["finished_at"] = invocation["finished_at"]
        walls = [i.get("wall_s") for i in invocations if isinstance(i, dict)]
        run["wall_s"] = sum(wall for wall in walls if isinstance(wall, float))
        failed = [i for i in invocations if isinstance(i, dict) and "aborted" in i]
        if failed and failed[-1] is invocation:
            results["aborted"] = invocation["aborted"]
        else:
            results.pop("aborted", None)
        write_json(results_path, results)
    log(f"results: {results_path}")
    print(results_path)
    return return_code


def live_nodes(kube: Kube) -> tuple[str, str]:
    """The gateway node (from the Rust API's node selector) and the load generator node of the deployed bench."""
    api_workload = CLUSTER_SIDES[SideName.RUST].workloads[Role.API]
    gateway = kube.read("get", f"{api_workload.kind}/{api_workload.name}", "-o", "jsonpath={.spec.template.spec.nodeSelector.kubernetes\\.io/hostname}").strip()
    loadgen = kube.read("get", "pod", "bench-loadgen", "-o", "jsonpath={.spec.nodeName}").strip()
    if not gateway or not loadgen:
        raise SystemExit("bench is not deployed (no gateway node selector or load generator pod); run deploy first")
    return gateway, loadgen


def previous_cluster_results(path: Path, plan: Plan) -> dict[str, Json] | None:
    """An earlier k8s results.json in the same output directory, so later phases add to it."""
    if not path.exists():
        return None
    results = json.loads(path.read_text())
    run = results.get("run", {})
    if run.get("target") != "k8s":
        raise SystemExit(f"{path} is not a k8s results file")
    if run.get("mode") != plan.mode:
        raise SystemExit(f"{path} was a {run.get('mode')} run; this one is {plan.mode}. Use another --out")
    for invocation in run.setdefault("invocations", []):
        if "finished_at" not in invocation:
            invocation["aborted"] = "interrupted: the process ended without recording a finish"
    return dict(results)


def stop_background(stack: Stack) -> None:
    """Stop worker and gc containers of both sides."""
    stack.stop(*(side.services[role] for side in SIDES.values() for role in (Role.WORKER, Role.GC)))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
