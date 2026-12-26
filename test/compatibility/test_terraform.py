import re
from pathlib import Path

import pytest

TEMPLATE = Path(__file__).with_name("terraform")
MODULES = sorted(path.name for path in (TEMPLATE / "modules").iterdir())


def test_terraform_configuration_pins_aws_provider():
    content = (TEMPLATE / "versions.tf").read_text()
    assert 'source  = "hashicorp/aws"' in content
    assert 'version = "6.66.0"' in content


def test_documented_resources_are_the_tested_ones():
    tested = set()
    for file in TEMPLATE.glob("modules/*/main.tf"):
        tested |= set(re.findall(r'^resource "(\w+)"', file.read_text(), re.M))
    page = Path(__file__).parents[2] / "docs" / "terraform.md"
    table = [row for row in page.read_text().splitlines() if row.startswith("|")]
    assert set(re.findall(r"`(aws_\w+)`", "\n".join(table))) == tested


@pytest.mark.parametrize("module", MODULES)
def test_apply_plan_destroy(terraform_runs, module):
    """Apply works, a second plan finds no difference, and destroy works."""
    applied, planned, destroyed = terraform_runs[module].result()

    assert applied.returncode == 0, applied.stderr
    assert planned.returncode == 0, planned.stdout + planned.stderr
    assert destroyed.returncode == 0, destroyed.stderr
