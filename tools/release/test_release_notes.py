import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from tools.release.release_notes import read_notes


class ReleaseNotesTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.notes = self.root / "docs/releases/unreleased.md"
        self.notes.parent.mkdir(parents=True)

    def test_returns_authored_body_for_matching_tag(self):
        body = "Release summary.\n\n## Changes\n\n- A user-visible change.\n"
        for tag in ("v1.2.3", "v1.2.4-rc.1"):
            with self.subTest(tag=tag):
                self.notes.write_text(f"# Kaferry {tag}\n\n" + body, encoding="utf-8")
                self.assertEqual(read_notes(tag, self.root), body)

    def test_rejects_invalid_tag(self):
        with self.assertRaisesRegex(ValueError, "release tag"):
            read_notes("main", self.root)

    def test_rejects_draft_or_stale_heading(self):
        for version in ("unreleased", "v1.2.2"):
            with self.subTest(version=version):
                self.notes.write_text(f"# Kaferry {version}\n\n## Changes\n\n- A fix.\n", encoding="utf-8")
                with self.assertRaisesRegex(ValueError, r"# Kaferry v1\.2\.3"):
                    read_notes("v1.2.3", self.root)

    def test_rejects_missing_or_empty_changes(self):
        for changes in ("", "## Changes\n\n"):
            with self.subTest(changes=changes):
                self.notes.write_text(
                    "# Kaferry v1.2.3\n\n" + changes + "## Upgrade\n\n- A migration step.\n",
                    encoding="utf-8",
                )
                with self.assertRaisesRegex(ValueError, "nonempty '## Changes'"):
                    read_notes("v1.2.3", self.root)

    def prepare_evidence(self, baseline_contract="resume"):
        self.catalog = {"v0.15.0": "resume", "v0.13.0": "reject-progress", "v0.9.0": "reject"}
        catalog_file = self.root / "src/tests/qualification/releases.json"
        catalog_file.parent.mkdir(parents=True)
        catalog_file.write_text(json.dumps(self.catalog), encoding="utf-8")

        binary = b"packaged candidate"
        self.digest = hashlib.sha256(binary).hexdigest()
        self.archive = self.root / "release-input/candidate.tar.gz"
        self.archive.parent.mkdir()
        with tarfile.open(self.archive, "w:gz") as package:
            member = tarfile.TarInfo("kaferry")
            member.size = len(binary)
            package.addfile(member, io.BytesIO(binary))

        self.evidence = self.root / "released-versions"
        self.evidence.mkdir()
        (self.evidence / "promoted-release.ref").write_text(f"v0.14.0 {'a' * 40}\n", encoding="utf-8")
        self.write_manifest("v0.14.0", baseline_contract)
        self.write_manifest("v0.13.0", "reject-progress")
        self.write_manifest("v0.9.0", "reject")

    def write_manifest(self, version, contract, **overrides):
        manifest = self.evidence / version / "manifest.json"
        manifest.parent.mkdir(exist_ok=True)
        result = {"status": "passed", "state_contract": contract, "binary_sha256": self.digest,
                  "previous_binary_sha256": "a" * 64}
        manifest.write_text(json.dumps(result | overrides), encoding="utf-8")
        return manifest

    def test_inserts_tested_compatibility_before_authored_upgrade_list(self):
        self.prepare_evidence()
        self.write_manifest("v0.15.0", "resume")
        changes = "## Changes\n\n- A fix.\n\n```markdown\n## Upgrade\n```\n\n"
        instructions = "- Pause scheduled workers too.\n"
        body = changes + "## Upgrade\n\n" + instructions
        self.notes.write_text("# Kaferry v1.2.3\n\n" + body, encoding="utf-8")

        self.assertEqual(read_notes("v1.2.3", self.root), body)
        published = read_notes("v1.2.3", self.root, self.evidence, self.archive)
        self.assertEqual(published, changes + "## Upgrade\n\n"
                         "Stop workers before switching versions. You can upgrade from or roll back to v0.14.0 "
                         "with saved Kafka progress and archive replay checkpoints intact. "
                         "When you upgrade from or roll back to v0.13.0, Kaferry rejects saved Kafka progress and archive "
                         "replay checkpoints before writing anything to the destination or updating saved progress. "
                         "When upgrading from v0.9.0, Kaferry rejects unfinished archive writer state. "
                         "A fresh replay group can still read the completed archive records. "
                         "[Using checkpoints across versions](https://github.com/pagrus7/kaferry/blob/v1.2.3/docs/usage.md#workers).\n\n"
                         + instructions)

    def test_creates_upgrade_section_for_declared_break(self):
        self.prepare_evidence(baseline_contract="reject-progress")
        changes = "## Changes\n\n- A fix.\n\n"
        known = "## Known issues\n\n- A known issue.\n"
        self.notes.write_text("# Kaferry v1.2.3\n\n" + changes + known, encoding="utf-8")

        published = read_notes("v1.2.3", self.root, self.evidence, self.archive)
        self.assertTrue(published.startswith(changes + "## Upgrade\n\nStop workers before switching versions. "
                                            "When you upgrade from or roll back to v0.14.0, v0.13.0, Kaferry rejects saved Kafka "
                                            "progress and archive replay checkpoints before writing anything to "
                                            "the destination or updating saved progress."))
        self.assertTrue(published.endswith("\n\n" + known))
        self.assertNotIn("intact", published)

    def test_rejects_an_unclosed_fence_that_would_hide_upgrade(self):
        self.prepare_evidence()
        self.notes.write_text("# Kaferry v1.2.3\n\n## Changes\n\n- A fix.\n\n```markdown\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "cannot add '## Upgrade' inside a code block"):
            read_notes("v1.2.3", self.root, self.evidence, self.archive)

    def test_requires_archive_and_evidence_together(self):
        self.prepare_evidence()
        for arguments in ({"evidence_dir": self.evidence}, {"archive": self.archive}):
            with self.subTest(arguments=arguments), self.assertRaisesRegex(ValueError, "must be supplied together"):
                read_notes("v1.2.3", self.root, **arguments)

    def test_rejects_missing_failed_or_mismatched_evidence(self):
        self.prepare_evidence()
        self.notes.write_text("# Kaferry v1.2.3\n\n## Changes\n\n- A fix.\n", encoding="utf-8")
        for version, overrides, diagnostic in (
            ("v0.14.0", None, "missing checkpoint compatibility evidence"),
            ("v0.13.0", None, "missing checkpoint compatibility evidence"),
            ("v0.13.0", {"status": "failed"}, "tests did not pass"),
            ("v0.13.0", {"binary_sha256": "a" * 64}, "candidate digest mismatch"),
            ("v0.13.0", {"state_contract": "resume"}, "unexpected checkpoint compatibility contract"),
        ):
            with self.subTest(version=version, overrides=overrides):
                contract = self.catalog.get(version, "resume")
                manifest = self.write_manifest(version, contract, **(overrides or {}))
                if overrides is None:
                    manifest.unlink()
                with self.assertRaisesRegex(ValueError, rf"{diagnostic} for {version}"):
                    read_notes("v1.2.3", self.root, self.evidence, self.archive)
                self.write_manifest(version, contract)
