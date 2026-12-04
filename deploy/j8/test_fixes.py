"""Fixture controls for the live fix sources, without external requests."""

import json
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

import fixes


class TestJ8FixAvailability(unittest.TestCase):
    def test_debian_uses_only_corrected_binaries_in_the_supported_pockets(self):
        request = {
            "Advisory": "CVE-2026-0001",
            "VendorAdvisory": "",
            "Name": "libexample",
            "Source": "example",
            "Installed": "1:2.0-1",
        }
        tracker = {
            "example": {
                "CVE-2026-0001": {
                    "releases": {
                        "trixie": {"status": "resolved", "fixed_version": "1:2.0-1+deb13u1"},
                    }
                }
            }
        }
        packages = {
            "trixie": ({"libexample": [("example", "1:2.0-1")]}, ["trixie"]),
            "trixie-security": ({"libexample": [("other", "2:8.0-1")]}, ["trixie-security"]),
        }
        with (
            patch.object(fixes, "get_json", return_value=tracker),
            patch.object(fixes, "debian_binary_index", side_effect=packages.__getitem__),
            patch.object(
                fixes, "debian_at_least", side_effect=lambda version, fixed: version == fixed
            ),
        ):
            applicable, _, sources = fixes.debian_fix(request)
            self.assertFalse(applicable)
            self.assertIn("trixie-security", sources)
            packages["trixie-security"][0]["libexample"].append(("example", "1:2.0-1+deb13u1"))
            applicable, detail, _ = fixes.debian_fix(request)
            self.assertTrue(applicable)
            self.assertIn("trixie-security publishes", detail)

    @unittest.skipUnless(sys.platform == "linux", "Exercises the Debian dpkg command on Linux")
    def test_debian_version_ordering_with_dpkg(self):
        self.assertTrue(fixes.debian_at_least("1:2.0-1+deb13u1", "2.0-1+deb13u9"))
        self.assertFalse(fixes.debian_at_least("1:2.0-1", "1:2.0-1+deb13u1"))

    def test_debian_release_checks_archive_key_fingerprints(self):
        digest = "a" * 64
        index = "main/binary-amd64/Packages.xz"
        payload = (
            "Origin: Debian\nCodename: trixie\nDate: Wed, 01 Jan 2020 00:00:00 GMT\n"
            f"SHA256:\n {digest} 123 {index}\n"
        )
        fingerprints = {
            filename.encode(): fingerprint for filename, fingerprint in fixes.POCKETS["trixie"][1]
        }
        bad_key = next(iter(fingerprints))
        self.addCleanup(fixes.verified_release.cache_clear)

        def fetch_fixture(url, _limit):
            return url.rsplit("/", 1)[1].encode(), None

        def run_fixture(args, **kwargs):
            if "--show-keys" in args:
                fingerprint = fingerprints[kwargs["input"]]
                listing = f"pub:::::::::\nfpr:::::::::{fingerprint}:\n"
                return subprocess.CompletedProcess(args, 0, stdout=listing.encode())
            if "--dearmor" in args:
                return subprocess.CompletedProcess(args, 0, stdout=kwargs["input"])
            self.assertEqual(args[0], "gpgv")
            Path(args[args.index("--output") + 1]).write_text(payload, encoding="utf-8")
            return subprocess.CompletedProcess(args, 0)

        with (
            patch.object(fixes, "fetch", side_effect=fetch_fixture),
            patch.object(fixes.subprocess, "run", side_effect=run_fixture) as run,
        ):
            expected_fingerprint = fingerprints[bad_key]
            fingerprints[bad_key] = "0" * len(expected_fingerprint)
            with self.assertRaisesRegex(ValueError, "archive signing key mismatch"):
                fixes.verified_release("trixie")
            self.assertEqual(run.call_count, 1)
            self.assertIn("--show-keys", run.call_args.args[0])

            fingerprints[bad_key] = expected_fingerprint
            url, indices = fixes.verified_release("trixie")
            self.assertEqual(url, fixes.POCKETS["trixie"][0] + "/InRelease")
            self.assertEqual(indices, {index: (digest, 123)})
            self.assertEqual(run.call_args.args[0][0], "gpgv")

    def test_pypi_requires_a_published_compatible_and_resolvable_fix(self):
        request = {
            "Advisory": "GHSA-0000-0000-0000",
            "VendorAdvisory": "",
            "Source": "Kafka_Python",
            "Installed": "2.2.16",
        }
        advisory = {
            "id": request["Advisory"],
            "affected": [
                {
                    "package": {"ecosystem": "PyPI", "name": "kafka-python"},
                    "ranges": [
                        {
                            "type": "ECOSYSTEM",
                            "events": [
                                {"introduced": "0"},
                                {"fixed": "2.3.2"},
                            ],
                        }
                    ],
                }
            ],
        }
        project = {
            "name": "kafka-python",
            "meta": {"api-version": "1.4"},
            "versions": ["2.2.16", "2.3.2"],
        }
        release = {
            "info": {"name": "kafka-python", "version": "2.3.2", "requires_dist": []},
            "urls": [
                {
                    "filename": "kafka_python-2.3.2-cp313-cp313-win_amd64.whl",
                    "requires_python": ">=3.12",
                    "yanked": False,
                }
            ],
        }
        responses = {
            fixes.OSV + request["Advisory"]: advisory,
            fixes.PYPI + "/pypi/kafka-python/2.3.2/json": release,
        }
        with (
            patch.object(fixes, "get_json", side_effect=responses.__getitem__),
            patch.object(
                fixes,
                "fetch",
                return_value=(json.dumps(project).encode(), None),
            ),
            patch.object(fixes, "python_pins", return_value=({"kafka-python": ("2.2.16", ())}, {})),
        ):
            self.assertFalse(fixes.pypi_fix(request)[0])
            release["urls"][0]["filename"] = "kafka_python-2.3.2-py3-none-any.whl"
            release["urls"][0]["requires_python"] = ">=3.13"
            self.assertFalse(fixes.pypi_fix(request)[0])
            release["urls"][0]["requires_python"] = ">=3.12"
            release["urls"][0]["yanked"] = True
            self.assertFalse(fixes.pypi_fix(request)[0])
            release["urls"][0]["yanked"] = False
            self.assertTrue(fixes.pypi_fix(request)[0])
            release["info"]["requires_dist"] = ["constraint>=2"]
            responses[fixes.PYPI + "/pypi/constraint/1/json"] = {
                "info": {"name": "constraint", "version": "1", "requires_dist": []},
            }
            with patch.object(fixes, "python_pins", return_value=({"constraint": ("1", ())}, {})):
                self.assertFalse(fixes.pypi_fix(request)[0])


if __name__ == "__main__":
    unittest.main()
