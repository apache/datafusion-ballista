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

import tempfile
import unittest
from pathlib import Path
from zipfile import ZipFile

from wheel_licenses import verify_wheels, write_licenses


class WheelLicensesTest(unittest.TestCase):
    def test_generation_retains_selected_license_and_deduplicates_text(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = root / "crate"
            crate_dir.mkdir()
            (crate_dir / "NOTICE.txt").write_text("Required notice", encoding="utf-8")
            (crate_dir / "LICENSE").write_text(
                "Apache license with original copyright", encoding="utf-8"
            )
            crate = {
                "name": "example",
                "version": "1.0.0",
                "source": "registry+https://github.com/rust-lang/crates.io-index",
                "manifest_path": str(crate_dir / "Cargo.toml"),
            }
            other = dict(crate, name="other")
            project = dict(crate, name="pyballista", source=None)
            report = {
                "crates": [
                    {"package": crate},
                    {"package": other},
                    {"package": project},
                ],
                "licenses": [
                    {
                        "id": "BSD-3-Clause",
                        "text": "Selected BSD license text",
                        "used_by": [{"crate": crate}, {"crate": project}],
                    },
                    {
                        "id": "BSD-3-Clause",
                        "text": "Selected BSD license text",
                        "used_by": [{"crate": other}, {"crate": crate}],
                    },
                ],
            }
            output = root / "licenses"
            write_licenses(report, output)
            license_text = (output / "LICENSE.txt").read_text(encoding="utf-8")
            notice_text = (output / "NOTICE.txt").read_text(encoding="utf-8")
            self.assertIn("BSD-3-Clause: example 1.0.0, other 1.0.0", license_text)
            self.assertEqual(license_text.count("Selected BSD license text"), 1)
            self.assertEqual(
                license_text.count("Apache license with original copyright"), 1
            )
            self.assertEqual(notice_text.count("Required notice"), 1)
            self.assertNotIn("pyballista 1.0.0", license_text + notice_text)

    def test_verify_requires_exactly_one_correct_license_and_notice(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            wheel = root / "ballista.whl"
            files = {
                "LICENSE.txt": "Generated license",
                "NOTICE.txt": "Generated notice",
            }
            for name, content in files.items():
                (root / name).write_bytes(content.encode())

            prefix = "ballista-56.0.0.dist-info/licenses/"
            cases = (
                ("valid", {}, (), None),
                ("wrong license", {"LICENSE.txt": "Project license"}, (), "LICENSE"),
                ("wrong notice", {"NOTICE.txt": "Project notice"}, (), "NOTICE"),
                ("missing notice", {"NOTICE.txt": None}, (), "NOTICE"),
                ("duplicate notice", {}, ("NOTICE.txt",), "NOTICE"),
            )
            for label, overrides, duplicates, error in cases:
                with self.subTest(case=label):
                    with ZipFile(wheel, "w") as archive:
                        for name, content in (files | overrides).items():
                            if content is not None:
                                archive.writestr(prefix + name, content)
                        for name in duplicates:
                            archive.writestr(
                                "other.dist-info/licenses/" + name, files[name]
                            )
                    if error:
                        with self.assertRaisesRegex(ValueError, f"incorrect {error}"):
                            verify_wheels(root, [wheel])
                    else:
                        verify_wheels(root, [wheel])


if __name__ == "__main__":
    unittest.main()
