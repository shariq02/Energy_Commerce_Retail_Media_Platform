"""The one command of the knowledge base: from the source files to the designation.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

Steps, in order: build the units and ask for their approval; download and upload the
embedding models; fetch from Databricks what the notebook
`databricks/knowledge/01_knowledge` made; record and approve the Wikipedia corpus;
build the indexes; check, evaluate and designate each corpus. Each step prints its
plan and asks before it writes (y or yes); --apply writes without asking, --dry-run
never writes. An approval always needs a name. A step that has nothing to do says so,
so the command is run again after the notebook.

Usage (repository root):
    python -m ai.knowledge.run [--apply] [--corpus curated] [--refresh-wikipedia]
"""

from __future__ import annotations

import argparse
import sys
from collections import Counter
from pathlib import Path

from ai.knowledge import corpus as kc
from ai.knowledge import index as ix
from ai.knowledge import quality as ql
from ai.knowledge import transfer as tr

CORPORA = (kc.CURATED_ID, kc.WIKIPEDIA_ID)


def check_tokens(units: list[kc.Unit], model_dir: Path) -> None:
    """Every unit must cut into chunks; a paragraph over the limit stops here."""
    count = ix.token_counter(model_dir)
    split = sum(len(ix.curated_chunks(unit, count)) > 1 for unit in units)
    print(f"Token check: {len(units)} units, {split} in more than one chunk")


def planned_units(corpus_dir: Path, plans: list[kc.Plan]) -> list[kc.Unit]:
    """The units as they are after the plans."""
    units = {unit.path: unit for unit in kc.scan_units(corpus_dir)}
    for plan in plans:
        if plan.action == "removed":
            units.pop(plan.path, None)
        elif plan.text is not None:
            units[plan.path] = kc.Unit(plan.path, *kc.parse_unit(plan.text))
    return list(units.values())


def step_units(args) -> None:
    plans = kc.plan_units(args.corpus_dir, args.root)
    kc.print_plans(plans)
    check_tokens(planned_units(args.corpus_dir, plans), args.model_dir)
    manifest = kc.read_json(args.corpus_dir / kc.MANIFEST_NAME, {})
    current = manifest.get("fingerprint") == kc.fingerprint(
        kc.scan_units(args.corpus_dir)
    )
    if current and all(plan.action == "unchanged" for plan in plans):
        return
    if kc.writing(args):
        kc.apply_plans(plans, args.corpus_dir)


def step_approve_units(args) -> None:
    units = kc.scan_units(args.corpus_dir)
    waiting = [unit for unit in units if kc.needs_approval(unit)]
    print(f"Units: {len(units)}, waiting for approval: {len(waiting)}")
    if not waiting or not kc.is_interactive():
        return
    counts = Counter(unit.kind for unit in waiting)
    kinds = {str(number): kind for number, kind in enumerate(sorted(counts), 2)}
    print("Approve units now?")
    print(f"  1  every waiting unit ({len(waiting)})")
    for number, kind in kinds.items():
        print(f"  {number}  {kind} units ({counts[kind]} waiting)")
    choice = kc.ask("Choice (empty: no approval): ")
    if choice != "1" and choice not in kinds:
        print("No approval.")
        return
    chosen = [u for u in waiting if choice == "1" or u.kind == kinds[choice]]
    name = ql.approver_name(args)
    if not name:
        print("No name given, so no approval.")
        return
    manifest = kc.approve_chosen(args.corpus_dir, chosen, name)
    print(f"Approved {len(chosen)} unit(s) as {name}: {manifest['approval']}")


def step_models(args, api=None) -> None:
    """The model files on the laptop and in the volume the notebook reads."""
    if api is None:
        settings = tr.file_settings()
        api = tr.FilesApi(settings) if settings else None
    for profile in ix.PROFILES.values():
        minilm = profile.slug == ix.MINILM.slug
        folder = args.model_dir if minilm else ix.default_model_dir(profile)
        if profile.files and not tr.download_model(profile, folder, args):
            continue
        if api is None:
            print("Set DATABRICKS_HOST and DATABRICKS_TOKEN in .env to upload models.")
            continue
        tr.upload_model(api, profile, folder, args)


def step_wikipedia(args) -> None:
    """The manifest of the fetched articles and the approval of the selection."""
    wiki_dir = args.corpus_dir / kc.WIKIPEDIA_ID
    if not any((wiki_dir / kc.SHARD_DIR_NAME).glob("shard_*.jsonl")):
        print("No Wikipedia articles are local yet.")
        return
    path = wiki_dir / kc.MANIFEST_NAME
    data, _ = kc.wikipedia_manifest(wiki_dir, kc.show)
    status = data["approval"]["status"]
    selection = data["selection"]
    print(
        f"Wikipedia: rule version {selection['rule_version']}, "
        f"{selection['article_count']} articles, approval {status}"
    )
    if data != kc.read_json(path) and kc.writing(args):
        kc.write_json(path, data)
    if status == "approved" or not kc.is_interactive():
        return
    if not kc.is_yes(kc.ask("Approve the Wikipedia corpus now? (y/yes or n/no): ")):
        return
    name = ql.approver_name(args)
    if name:
        kc.write_json(path, kc.approve_wikipedia(data, name))


def step_corpus(corpus_id: str, args) -> int:
    """Fetch, build and judge one corpus; 0 also when it still waits."""
    print(f"== corpus: {corpus_id} ==")
    if corpus_id == kc.CURATED_ID:
        reason = ix.not_ready(corpus_id, args.corpus_dir)
        if reason:
            print(f"{corpus_id}: {reason}.")
            return 0
    refresh = args.refresh_wikipedia and corpus_id == kc.WIKIPEDIA_ID
    if not tr.fetch_corpus(corpus_id, args.corpus_dir, args, refresh):
        return 0
    if corpus_id == kc.WIKIPEDIA_ID:
        step_wikipedia(args)
    reason = ix.not_ready(corpus_id, args.corpus_dir)
    if reason:
        print(f"{corpus_id}: {reason}.")
        return 0
    ix.build_corpus(corpus_id, args.corpus_dir, args.model_dir, args)
    record = ix.read_manifest(corpus_id, args.corpus_dir).get(ix.RECORD_KEY)
    if not record:
        return 0
    if not ql.questions_path(args.corpus_dir.parent, corpus_id).is_file():
        print(f"{corpus_id}: there is no question set.")
        return 0
    args.corpus = corpus_id
    return ql.run_quality(args)


def parse(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--root", type=Path, default=kc.ROOT)
    parser.add_argument("--corpus-dir", type=Path, default=None)
    parser.add_argument("--model-dir", type=Path, default=ix.DEFAULT_MODEL_DIR)
    parser.add_argument("--corpus", choices=CORPORA, default=None)
    parser.add_argument("--approver", default=None, help="name for an approval")
    parser.add_argument("--refresh-wikipedia", action="store_true")
    parser.add_argument("--dense-min-score", type=float, default=None)
    parser.add_argument("--keyword-min-score", type=float, default=None)
    parser.add_argument(
        "--extra-min-score", action="append", help="<embedder slug>=<value>"
    )
    kc.add_write_mode(parser)
    args = parser.parse_args(argv)
    if args.corpus_dir is None:
        args.corpus_dir = args.root / "ai" / "knowledge_corpus"
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse(argv)
    names = (args.corpus,) if args.corpus else CORPORA
    print("== units ==")
    step_units(args)
    step_approve_units(args)
    print("== models ==")
    step_models(args)
    for name in names:
        code = step_corpus(name, args)
        if code:
            print(f"Stopped at corpus {name} (exit code {code}).")
            return code
    print("== done ==")
    return 0


if __name__ == "__main__":
    sys.exit(main())
