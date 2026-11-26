#!/usr/bin/env python
"""Static checks for the Fabric Git-integration item folders (run in CI).

* every ``<Name>.<Type>/.platform`` is valid and its logicalId is unique,
* pipeline JSON is valid and every GUID it references is the logicalId of an item in the repo
  (so fabric-cicd can rebind it) or the all-zero "same workspace" id,
* notebooks have the Fabric source header and reference existing lakehouses / environment,
* dataflows reference existing lakehouses, every pipeline notebook parameter exists in the notebook.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

FABRIC = Path(__file__).resolve().parents[1] / "fabric"
GUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
ZERO = "00000000-0000-0000-0000-000000000000"


def main() -> int:
    errors: list[str] = []
    items: dict[str, tuple[str, str]] = {}
    for platform in sorted(FABRIC.glob("*/.platform")):
        meta = json.loads(platform.read_text())
        name, typ = meta["metadata"]["displayName"], meta["metadata"]["type"]
        if platform.parent.name != f"{name}.{typ}":
            errors.append(f"{platform.parent.name}: folder name must be <displayName>.<type>")
        lid = meta["config"]["logicalId"]
        if lid in items:
            errors.append(f"{platform.parent.name}: duplicate logicalId {lid} (also {items[lid]})")
        items[lid] = (name, typ)

    def check_refs(path: Path, text: str) -> None:
        for g in set(GUID.findall(text)):
            if g != ZERO and g not in items:
                errors.append(f"{path.relative_to(FABRIC)}: references unknown item id {g}")

    notebook_params: dict[str, set[str]] = {}
    for nb in FABRIC.glob("*.Notebook/notebook-content.py"):
        text = nb.read_text()
        if not text.startswith("# Fabric notebook source"):
            errors.append(f"{nb}: missing '# Fabric notebook source' header")
        check_refs(nb, text)
        params = text.split("# PARAMETERS CELL ********************", 1)
        if len(params) == 2:
            block = params[1].split("# METADATA", 1)[0]
            notebook_params[nb.parent.name.split(".")[0]] = set(re.findall(r"^(\w+)\s*=", block, re.M))

    for pl in FABRIC.glob("*.DataPipeline/pipeline-content.json"):
        try:
            doc = json.loads(pl.read_text())
        except json.JSONDecodeError as exc:
            errors.append(f"{pl}: invalid JSON {exc}")
            continue
        check_refs(pl, pl.read_text())

        def walk(acts, pl=pl):
            names = {a["name"] for a in acts}
            for a in acts:
                for dep in a.get("dependsOn", []):
                    if dep["activity"] not in names:
                        errors.append(f"{pl.parent.name}: '{a['name']}' depends on unknown activity '{dep['activity']}'")
                tp = a.get("typeProperties", {})
                if a["type"] == "TridentNotebook":
                    nb_name = items.get(tp["notebookId"], ("?",))[0]
                    unknown = set(tp.get("parameters", {})) - notebook_params.get(nb_name, set())
                    if unknown:
                        errors.append(f"{pl.parent.name}: '{a['name']}' passes unknown parameters {sorted(unknown)} to {nb_name}")
                walk(tp.get("activities", []), pl)

        walk(doc["properties"]["activities"])

    for df in FABRIC.glob("*.Dataflow/mashup.pq"):
        check_refs(df, df.read_text())
        json.loads((df.parent / "queryMetadata.json").read_text())

    for e in errors:
        print("ERROR:", e)
    print(f"checked {len(items)} Fabric items: {'OK' if not errors else f'{len(errors)} error(s)'}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
