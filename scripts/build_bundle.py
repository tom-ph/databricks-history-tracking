"""Build the collector wheel once and package it for Databricks deployment."""

import argparse
import hashlib
import re
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[1]


def build_bundle(output: Path) -> None:
    requirements = subprocess.check_output(
        ["uv", "export", "--locked", "--only-group", "deploy", "--no-header", "--no-annotate"],
        cwd=ROOT,
        text=True,
    )
    output.mkdir(parents=True, exist_ok=True)
    # Never pick up old wheels, local overrides or workspace state from the checkout.
    with TemporaryDirectory(dir=output) as temp:
        stage = Path(temp).resolve()
        subprocess.run(["uv", "build", "--wheel", "--out-dir", stage], cwd=ROOT, check=True)
        [wheel] = stage.glob("databricks_history_tracking-*.whl")
        version = wheel.name.split("-")[1]
        wheel_bytes = wheel.read_bytes()
        digest = hashlib.sha256(wheel_bytes).hexdigest()
        requirements += f"./dist/{wheel.name} --hash=sha256:{digest}\n"

        # Only the source bundle builds and dynamically versions the wheel.
        config = (ROOT / "databricks.yml").read_text(encoding="utf-8")
        config, count = re.subn(r"(?m)^artifacts:\n(?:[ \t]+.*\n)+\n?", "", config)
        # An extracted bundle has its own venv and may sit inside another uv project.
        config = config.replace("uv run --no-sync", "uv run --no-project --python .venv")
        job = (ROOT / "resources/collector.job.yml").read_text(encoding="utf-8")
        pattern = "../dist/databricks_history_tracking-*.whl"
        if count != 1 or job.count(pattern) != 1:
            raise ValueError("Expected one source build section and one collector wheel reference")
        job = job.replace(pattern, f"../dist/{wheel.name}")

        files = {
            "databricks.yml": config.encode(),
            "resources/collector.job.yml": job.encode(),
            "resources/cost_tags.py": (ROOT / "resources/cost_tags.py").read_bytes(),
            "scripts/uninstall.py": (ROOT / "scripts/uninstall.py").read_bytes(),
            f"dist/{wheel.name}": wheel_bytes,
            "requirements.txt": requirements.encode(),
            ".python-version": (ROOT / ".python-version").read_bytes(),
            "variable-overrides.example.json": (
                ROOT / "release/variable-overrides.example.json"
            ).read_bytes(),
            "README.md": (ROOT / "release/README.md").read_bytes(),
            "LICENSE": (ROOT / "LICENSE").read_bytes(),
        }
        bundle = stage / f"databricks-history-tracking-{version}-bundle.zip"
        with ZipFile(bundle, "w") as archive:
            for name, data in files.items():
                # ZipInfo uses a fixed timestamp independent of the checkout.
                archive.writestr(ZipInfo(name), data, compress_type=ZIP_DEFLATED)

        checksums = stage / "SHA256SUMS"
        bundle_digest = hashlib.sha256(bundle.read_bytes()).hexdigest()
        checksums.write_text(
            f"{digest}  {wheel.name}\n{bundle_digest}  {bundle.name}\n",
            encoding="ascii",
            newline="\n",
        )
        # A move from the private temp directory retains its restrictive ACL on Windows.
        # Create each file beside its destination so it inherits the output folder's ACL.
        pending = output / f".{stage.name}.tmp"
        try:
            for path in (wheel, bundle, checksums):
                pending.write_bytes(path.read_bytes())
                print(pending.replace(output / path.name))
        finally:
            pending.unlink(missing_ok=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", type=Path, default=ROOT / "dist/release")
    build_bundle(parser.parse_args().out_dir)
