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
    def test_generation_and_verification(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            crate_dir = root / "crate"
            crate_dir.mkdir()
            (crate_dir / "NOTICE.txt").write_text("Required notice", encoding="utf-8")
            (crate_dir / "LICENSE").write_text("Original copyright", encoding="utf-8")
            crate = {
                "name": "example",
                "version": "1.0.0",
                "source": "registry+https://github.com/rust-lang/crates.io-index",
                "manifest_path": str(crate_dir / "Cargo.toml"),
            }
            report = {
                "crates": [{"package": crate}],
                "licenses": [
                    {
                        "id": "MIT",
                        "text": "Full license text",
                        "source_path": str(crate_dir / "LICENSE"),
                        "used_by": [{"crate": crate}],
                    },
                    {
                        "id": "BSD-3-Clause",
                        "text": "<generic copyright placeholder>",
                        "used_by": [{"crate": crate}],
                    },
                ],
            }
            output = root / "licenses"
            write_licenses(report, output)
            self.assertIn(
                "Full license text",
                (output / "LICENSE.txt").read_text(encoding="utf-8"),
            )
            self.assertNotIn(
                "<generic copyright placeholder>",
                (output / "LICENSE.txt").read_text(encoding="utf-8"),
            )
            self.assertIn(
                "Original copyright",
                (output / "LICENSE.txt").read_text(encoding="utf-8"),
            )
            self.assertIn(
                "Required notice",
                (output / "NOTICE.txt").read_text(encoding="utf-8"),
            )

            wheel = root / "ballista.whl"
            with ZipFile(wheel, "w") as archive:
                for filename in ("LICENSE.txt", "NOTICE.txt"):
                    archive.write(
                        output / filename,
                        f"ballista-56.0.0.dist-info/licenses/{filename}",
                    )
            verify_wheels(output, [wheel])

            with ZipFile(wheel, "w") as archive:
                archive.writestr(
                    "ballista-56.0.0.dist-info/licenses/LICENSE.txt",
                    "Unmodified project license",
                )
            with self.assertRaisesRegex(ValueError, "missing or incorrect LICENSE"):
                verify_wheels(output, [wheel])


if __name__ == "__main__":
    unittest.main()
