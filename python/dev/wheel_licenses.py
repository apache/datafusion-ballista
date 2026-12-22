# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Generate wheel-only license files and verify that wheels contain them."""

import argparse
import json
import subprocess
from collections import defaultdict
from pathlib import Path
from zipfile import ZipFile

PYTHON_ROOT = Path(__file__).resolve().parents[1]
LICENSE_FILES = ("LICENSE.txt", "NOTICE.txt")


def append_text(file, title, text):
    file.write("\n\n" + "-" * 72 + "\n" + title + "\n\n" + text.rstrip() + "\n")


def crate_name(crate):
    return f"{crate['name']} {crate['version']}"


def write_licenses(report, output_dir):
    """Use the license texts, not only the SPDX identifiers, from cargo-about."""
    if not report["licenses"]:
        raise ValueError("No dependency licenses were generated")
    output_dir.mkdir(parents=True, exist_ok=True)
    # Some crates ship their required attribution separately from LICENSE, or
    # have a composite license that cargo-about cannot fully identify.
    notices = defaultdict(set)
    supplemental = defaultdict(set)
    for entry in report["crates"]:
        crate = entry["package"]
        if crate["source"] is None:
            continue  # The project's own LICENSE and NOTICE are included below.
        name = crate_name(crate)
        crate_dir = Path(crate["manifest_path"]).parent
        for path in crate_dir.iterdir():
            if path.is_file():
                filename = path.name.upper()
                # Decode attribution as strict UTF-8: fail rather than omit or
                # alter required NOTICE or COPYRIGHT text.
                if filename.startswith("NOTICE"):
                    notices[path.read_text(encoding="utf-8")].add(name)
                elif filename.startswith("COPYRIGHT"):
                    supplemental[path.read_text(encoding="utf-8")].add(name)

    licenses = defaultdict(lambda: defaultdict(set))
    for license in report["licenses"]:
        crates = [
            entry["crate"]
            for entry in license["used_by"]
            if entry["crate"]["source"] is not None
        ]
        if not crates:
            continue
        license_id = license["id"]
        licenses[license["text"].rstrip()][license_id].update(
            crate_name(crate) for crate in crates
        )
        # A generic SPDX text does not carry the crate's copyright. Include
        # the original as supplemental attribution, not as a replacement:
        # an unsuffixed LICENSE may cover a different license in a dual grant.
        if not license.get("source_path") and license_id != "Apache-2.0":
            for crate in crates:
                crate_dir = Path(crate["manifest_path"]).parent
                original = next(
                    (
                        crate_dir / filename
                        for filename in ("LICENSE", "LICENSE.txt", "LICENSE.md")
                        if (crate_dir / filename).is_file()
                    ),
                    None,
                )
                if original is None:
                    raise ValueError(
                        f"No original license found for {crate_name(crate)}"
                    )
                supplemental[original.read_text(encoding="utf-8").rstrip()].add(
                    crate_name(crate)
                )

    for text, names in supplemental.items():
        licenses[text.rstrip()]["Additional attribution"].update(names)

    with (output_dir / "LICENSE.txt").open("w", encoding="utf-8") as file:
        file.write((PYTHON_ROOT / "LICENSE.txt").read_text(encoding="utf-8"))
        for text, attribution in sorted(licenses.items()):
            title = "; ".join(
                f"{label}: {', '.join(sorted(names))}"
                for label, names in sorted(attribution.items())
            )
            append_text(file, title, text)

    with (output_dir / "NOTICE.txt").open("w", encoding="utf-8") as file:
        file.write((PYTHON_ROOT / "NOTICE.txt").read_text(encoding="utf-8"))
        for text, names in sorted(notices.items()):
            append_text(file, ", ".join(sorted(names)), text)


def generate(target, output_dir):
    result = subprocess.run(
        [
            "cargo",
            "about",
            "generate",
            "--locked",
            "--fail",
            "--target",
            target,
            "--config",
            str(PYTHON_ROOT / "dev" / "wheel_licenses.toml"),
            "--format",
            "json",
        ],
        cwd=PYTHON_ROOT,
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    write_licenses(json.loads(result.stdout), output_dir)


def verify_wheels(license_dir, wheels):
    for wheel in wheels:
        with ZipFile(wheel) as archive:
            for filename in LICENSE_FILES:
                matches = [
                    name
                    for name in archive.namelist()
                    if name.endswith(f".dist-info/licenses/{filename}")
                ]
                if (
                    len(matches) != 1
                    or archive.read(matches[0]) != (license_dir / filename).read_bytes()
                ):
                    raise ValueError(f"{wheel}: missing or incorrect {filename}")
        print(f"Verified license files in {wheel}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    generate_parser = commands.add_parser("generate")
    generate_parser.add_argument("--target", required=True)
    generate_parser.add_argument("--output-dir", type=Path, required=True)
    verify_parser = commands.add_parser("verify")
    verify_parser.add_argument("--license-dir", type=Path, required=True)
    verify_parser.add_argument("wheels", type=Path, nargs="+")
    args = parser.parse_args()
    if args.command == "generate":
        generate(args.target, args.output_dir)
    else:
        verify_wheels(args.license_dir, args.wheels)


if __name__ == "__main__":
    main()
