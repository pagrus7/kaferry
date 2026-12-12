"""Validate authored notes and render tested checkpoint compatibility for publication."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
import tarfile

from tools.ci.checkpoint_compatibility import HEADING, headings
from tools.ci.promoted_release import CANDIDATE_VERSION, REPOSITORY, catalog_contracts_below, version_key


def read_notes(tag, root, evidence_dir=None, archive=None):
    if (evidence_dir is None) != (archive is None):
        raise ValueError("--evidence-dir and --archive must be supplied together")
    if not CANDIDATE_VERSION.fullmatch(tag):
        raise ValueError("release tag must be a version such as v0.3.0")
    body = (root / "docs/releases/unreleased.md").read_text(encoding="utf-8")
    heading = f"# Kaferry {tag}\n\n"
    if not body.startswith(heading):
        raise ValueError(f"release notes must start with '# Kaferry {tag}' and a blank line")
    sections = re.split(r"^## ", body, flags=re.MULTILINE)
    changes = next((section for section in sections[1:] if section.startswith("Changes\n")), "")
    if not changes.removeprefix("Changes\n").strip():
        raise ValueError("release notes need a nonempty '## Changes' section")
    notes = body[len(heading):]
    if evidence_dir is None:
        return notes
    return insert_upgrade(notes, checkpoint_paragraph(tag, root, evidence_dir, archive))


def checkpoint_paragraph(tag, root, evidence_dir, archive):
    promoted_ref = evidence_dir / "promoted-release.ref"
    ref = promoted_ref.read_text(encoding="utf-8").split()
    if len(ref) != 2 or not (baseline := version_key(ref[0])) or baseline >= version_key(tag, CANDIDATE_VERSION):
        raise ValueError(f"invalid promoted release reference in {promoted_ref}")
    catalog = json.loads((root / "src/tests/qualification/releases.json").read_text(encoding="utf-8"))
    expected = {ref[0]: catalog.get(ref[0]), **catalog_contracts_below(baseline, catalog)}

    with tarfile.open(archive, "r:gz") as package:
        try:
            binary = package.extractfile("kaferry")
        except KeyError:
            binary = None
        if binary is None:
            raise ValueError(f"release archive lacks kaferry: {archive}")
        with binary:
            digest = hashlib.sha256(binary.read()).hexdigest()

    tested = {"resume": [], "reject-progress": [], "reject": []}
    for version in sorted(expected, key=version_key, reverse=True):
        manifest = evidence_dir / version / "manifest.json"
        if not manifest.is_file():
            raise ValueError(f"missing checkpoint compatibility evidence for {version}: {manifest}")
        result = json.loads(manifest.read_text(encoding="utf-8"))
        if result.get("status") != "passed":
            raise ValueError(f"checkpoint compatibility tests did not pass for {version}")
        if result.get("binary_sha256") != digest:
            raise ValueError(f"checkpoint compatibility candidate digest mismatch for {version}")
        contract = result.get("state_contract")
        if contract not in tested or expected[version] not in (None, contract):
            raise ValueError(f"unexpected checkpoint compatibility contract for {version}: {contract!r}")
        tested[contract].append(version)

    sentences = ["Stop workers before switching versions."]
    if versions := ", ".join(tested["resume"]):
        sentences.append(f"You can upgrade from or roll back to {versions} with saved Kafka progress and archive replay checkpoints intact.")
    if versions := ", ".join(tested["reject-progress"]):
        sentences.append(f"When you upgrade from or roll back to {versions}, Kaferry rejects saved Kafka progress "
                         "and archive replay checkpoints before writing anything to the destination or updating saved progress.")
    if versions := ", ".join(tested["reject"]):
        sentences.append(f"When upgrading from {versions}, Kaferry rejects unfinished archive writer state. "
                         "A fresh replay group can still read the completed archive records.")
    sentences.append(f"[Using checkpoints across versions](https://github.com/{REPOSITORY}/blob/{tag}/docs/usage.md#workers).")
    return " ".join(sentences)


def insert_upgrade(notes, paragraph):
    lines = notes.splitlines(keepends=True)
    sections = headings(notes)
    upgrade = next((index for index, heading in sections.items() if heading == HEADING), None)
    if upgrade is not None:
        offset = upgrade + 1
    else:
        changes = next((index for index, heading in sections.items() if heading == "## Changes"), None)
        if changes is None:
            raise ValueError("release notes need a '## Changes' heading")
        offset = next((index for index in sections if index > changes), len(lines))
        paragraph = f"{HEADING}\n\n{paragraph}"
    before = "".join(lines[:offset]).rstrip("\n")
    after = "".join(lines[offset:]).lstrip("\n")
    published = f"{before}\n\n{paragraph}\n" + (f"\n{after}" if after else "")
    if upgrade is None and HEADING not in headings(published).values():
        raise ValueError("cannot add '## Upgrade' inside a code block")
    return published


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tag")
    parser.add_argument("--evidence-dir", type=Path, help="directory containing the released-version test manifests")
    parser.add_argument("--archive", type=Path, help="candidate release archive tested by released-version qualification")
    args = parser.parse_args()
    try:
        print(read_notes(args.tag, Path(__file__).resolve().parents[2], args.evidence_dir, args.archive), end="")
    except (OSError, ValueError, tarfile.TarError) as error:
        sys.exit(str(error))
