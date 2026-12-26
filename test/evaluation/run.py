"""Measure DevCloud against recorded AWS answers.

Runs the wire tests of the AWS Emulator Evaluation Suite
(https://github.com/aws/aws-emulator-evaluation-suite), each on a fresh server,
and counts the steps whose answer matches the recorded one.

    uv run --project SUITE python test/evaluation/run.py SUITE dist/devcloud

--shard 2/4 runs the second of four parts. --out writes the counts to a file, and
--merge reads such files instead of running tests. A full result is compared with
baseline.json: the script exits 1 if a service passes fewer steps. --update writes
the new counts there and to docs/evaluation.md.
"""

import argparse
import json
import multiprocessing
import os
import re
import socket
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

SUITE_COMMIT = "f50b34c641b6bf6672ece25e44e6ac269475d276"
TIMEOUT = 60  # seconds per test
POLL_LIMIT = 5  # seconds per poll; the suite allows for slow AWS resources
RETRIES = 2  # for a test below the baseline; a real regression fails every time
FIRST_PORT = 21000  # below the range systems hand out themselves

HERE = Path(__file__).parent
BASELINE = HERE / "baseline.json"
PAGE = HERE.parents[1] / "docs" / "evaluation.md"


def start_worker(counter):
    global port
    with counter.get_lock():
        port = FIRST_PORT + counter.value
        counter.value += 1


def key(test):
    return f"{test.parent.name}/{test.stem}"


def run(binary, test):
    """Return the test's name, how many of its steps passed, and how many it has.

    The suite runs inside the worker because loading its AWS models takes seconds.
    """
    from botocore.credentials import Credentials
    from fidelity_tests_runner.wire.run import load_fixture, run_fixture

    with tempfile.TemporaryDirectory() as directory:
        server = subprocess.Popen(
            [binary],
            cwd=directory,
            env=os.environ
            | {"DEVCLOUD_PORT": str(port), "DEVCLOUD_DATA_DIR": f"{directory}/data"},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            wait_for(server)
            result = run_fixture(
                test,
                load_fixture(test),
                endpoint=f"http://127.0.0.1:{port}",
                region="us-east-1",
                credentials=Credentials("test", "test"),
                budget_s=TIMEOUT,
                poll_cap_s=POLL_LIMIT,
            )
        finally:
            server.kill()
            server.wait()
    if result.outcome.replay_error:
        raise RuntimeError(f"{test}: {result.outcome.replay_error}")
    score = result.outcome.score
    return key(test), score["passed"], score["total"]


def wait_for(server):
    for _ in range(300):
        if server.poll() is not None:
            raise RuntimeError(f"DevCloud did not start on port {port}")
        try:
            socket.create_connection(("127.0.0.1", port), 1).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("DevCloud did not start")


def measure(suite, binary, shard, only):
    commit = subprocess.run(
        ["git", "-C", suite, "rev-parse", "HEAD"], capture_output=True, text=True
    ).stdout.strip()
    if commit != SUITE_COMMIT:
        sys.exit(f"suite is at {commit}, expected {SUITE_COMMIT}")

    index, count = map(int, shard.split("/"))
    tests = sorted(suite.resolve().glob(f"wire/{only}/*.json"))[index - 1 :: count]
    workers = 4 * os.cpu_count()  # the tests mostly wait between retries
    counter = multiprocessing.Value("i", 0)
    results = {}
    with ProcessPoolExecutor(
        workers, initializer=start_worker, initargs=(counter,)
    ) as executor:
        for attempt in range(1 + RETRIES):
            futures = [executor.submit(run, binary.resolve(), test) for test in tests]
            for done, future in enumerate(futures, 1):
                name, passed, total = future.result()
                results[name] = [max(passed, results.get(name, [0])[0]), total]
                if done % 500 == 0:
                    print(f"{done} of {len(tests)} tests", flush=True)
            before = json.loads(BASELINE.read_text())["passed"]
            tests = [t for t in tests if results[key(t)][0] < before.get(key(t), 0)]
            print(f"attempt {attempt + 1}: {len(tests)} tests below the baseline")
    return results


def by_service(results):
    """Passed and total steps per service."""
    counts = {}
    for name, (passed, total) in sorted(results.items()):
        before = counts.get(name.split("/")[0], (0, 0))
        counts[name.split("/")[0]] = (before[0] + passed, before[1] + total)
    return counts


def table(counts):
    everything = tuple(map(sum, zip(*counts.values())))
    rows = ["| Service | Steps that match AWS | Share |", "|---|---|---|"]
    for service, (passed, total) in [("**all**", everything), *counts.items()]:
        rows.append(f"| {service} | {passed:,} of {total:,} | {passed / total:.0%} |")
    return "\n".join(rows)


def update(results):
    # Tests that pass no step are left out: they are two thirds of the file.
    baseline = {
        "steps": {
            service: total for service, (_, total) in by_service(results).items()
        },
        "passed": {
            name: passed for name, (passed, _) in sorted(results.items()) if passed
        },
    }
    BASELINE.write_text(json.dumps(baseline, indent=0) + "\n")
    marker = re.compile(r"(<!-- results -->\n).*(\n<!-- /results -->)", re.S)
    rows = table(by_service(results))
    PAGE.write_text(marker.sub(rf"\1{rows}\2", PAGE.read_text()))


def compare(results):
    """Print what changed since the baseline; return whether a service got worse."""
    before = json.loads(BASELINE.read_text())["passed"]
    changes = {}
    for name, (passed, _) in results.items():
        if passed != before.get(name, 0):
            line = f"  {name}: {before.get(name, 0)} -> {passed}"
            total, lines = changes.get(name.split("/")[0], (0, []))
            changes[name.split("/")[0]] = (
                total + passed - before.get(name, 0),
                [*lines, line],
            )
    for service, (change, lines) in sorted(changes.items()):
        print(f"\n{service}: {change:+d} steps", *lines, sep="\n")
    return any(change < 0 for change, _ in changes.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", type=Path, nargs="?")
    parser.add_argument("binary", type=Path, nargs="?")
    parser.add_argument("--shard", default="1/1")
    parser.add_argument("--only", default="*", help="one service; skips the baseline")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--merge", type=Path, nargs="+")
    parser.add_argument("--update", action="store_true")
    args = parser.parse_args()

    if args.merge:
        results = {}
        for path in args.merge:
            results |= json.loads(path.read_text())
    else:
        results = measure(args.suite, args.binary, args.shard, args.only)
    if args.out:
        args.out.write_text(json.dumps(results))
        return
    print(table(by_service(results)))
    if args.only != "*":
        return
    if args.update:
        update(results)
    elif compare(results):
        sys.exit("\nA service matches AWS in fewer steps than before.")


if __name__ == "__main__":
    main()
