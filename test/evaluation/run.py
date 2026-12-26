"""Measure DevCloud against recorded AWS answers.

Runs a fixed selection of the wire tests of the AWS Emulator Evaluation Suite
(https://github.com/aws/aws-emulator-evaluation-suite), each on a fresh server,
and counts the steps whose answer matches the recorded one.

    uv run --project SUITE python test/evaluation/run.py SUITE dist/devcloud

Exits 1 if a service passes fewer steps than in baseline.json. --update writes
the new counts there and to docs/evaluation.md.
"""

import argparse
import hashlib
import itertools
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SUITE_COMMIT = "f50b34c641b6bf6672ece25e44e6ac269475d276"
SERVICES = (
    "apigateway cloudformation dynamodb events iam kms lambda logs s3 "
    "secretsmanager sns sqs stepfunctions sts"
).split()
TESTS_PER_SERVICE = 25
TIMEOUT = 60  # seconds per test
WORKERS = 16  # the tests mostly wait between retries

HERE = Path(__file__).parent
BASELINE = HERE / "baseline.json"
PAGE = HERE.parents[1] / "docs" / "evaluation.md"
PORTS = itertools.count(21000)  # below the range systems hand out themselves


def select(suite, service):
    """The same tests every time, spread evenly over the service."""
    files = (suite / "wire" / service).glob("*.json")
    order = sorted(files, key=lambda f: hashlib.sha256(f.name.encode()).digest())
    return order[:TESTS_PER_SERVICE]


def run(binary, test):
    """Return how many steps of one test passed, and how many it has."""
    port = next(PORTS)
    with tempfile.TemporaryDirectory() as directory:
        report = Path(directory, "report.json")
        server = subprocess.Popen(
            [binary],
            cwd=directory,
            env=os.environ
            | {"DEVCLOUD_PORT": str(port), "DEVCLOUD_DATA_DIR": f"{directory}/data"},
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            wait_for(port)
            if server.poll() is not None:
                raise RuntimeError(f"port {port} is in use")
            result = subprocess.run(
                ["fidelity-tests-runner", "run", test, "--auth", "off"]
                + ["--endpoint", f"http://127.0.0.1:{port}", "--region", "us-east-1"]
                + ["--timeout", str(TIMEOUT), "--report", report],
                capture_output=True,
                text=True,
                timeout=TIMEOUT + 60,
            )
            if not report.exists():
                raise RuntimeError(f"{test.name}: {result.stdout}{result.stderr}")
            score = json.loads(report.read_text())["fixture"]["score"]
            return score["passed"], score["total"]
        finally:
            server.kill()
            server.wait()


def wait_for(port):
    for _ in range(100):
        try:
            socket.create_connection(("127.0.0.1", port), 1).close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("DevCloud did not start")


def totals(tests):
    return sum(p for p, _ in tests.values()), sum(t for _, t in tests.values())


def table(results):
    rows = ["| Service | Steps that match AWS | Share |", "|---|---|---|"]
    counts = {service: totals(tests) for service, tests in results.items()}
    everything = tuple(map(sum, zip(*counts.values())))
    for service, (passed, total) in [*counts.items(), ("**all**", everything)]:
        rows.append(f"| {service} | {passed:,} of {total:,} | {passed / total:.0%} |")
    return "\n".join(rows)


def write_page(results):
    marker = re.compile(r"(<!-- results -->\n).*(\n<!-- /results -->)", re.S)
    PAGE.write_text(marker.sub(rf"\1{table(results)}\2", PAGE.read_text()))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", type=Path)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--update", action="store_true")
    args = parser.parse_args()

    commit = subprocess.run(
        ["git", "-C", args.suite, "rev-parse", "HEAD"], capture_output=True, text=True
    ).stdout.strip()
    if commit != SUITE_COMMIT:
        sys.exit(f"suite is at {commit}, expected {SUITE_COMMIT}")

    binary = args.binary.resolve()
    jobs = [(s, test) for s in SERVICES for test in select(args.suite.resolve(), s)]
    with ThreadPoolExecutor(WORKERS) as executor:
        scores = executor.map(lambda job: run(binary, job[1]), jobs)
        results = defaultdict(dict)
        for (service, test), score in zip(jobs, scores):
            results[service][test.stem] = score
    print(table(results))

    if args.update:
        lines = [
            f"{json.dumps(service)}: {{\n"
            + ",\n".join(
                f"  {json.dumps(k)}: {json.dumps(v)}" for k, v in tests.items()
            )
            + "\n}"
            for service, tests in results.items()
        ]
        BASELINE.write_text("{\n" + ",\n".join(lines) + "\n}\n")
        write_page(results)
        return

    fell = False
    for service, before in json.loads(BASELINE.read_text()).items():
        after = results[service]
        change = totals(after)[0] - totals(before)[0]
        if change:
            print(f"\n{service}: {change:+d} steps")
            for name, (passed, total) in before.items():
                if after[name][0] != passed:
                    print(f"  {name}: {passed} -> {after[name][0]} of {total}")
        fell |= change < 0
    if fell:
        sys.exit("\nA service matches AWS in fewer steps than before.")


if __name__ == "__main__":
    main()
