"""Discardable, process-local backtest metadata; never access grants or exports."""

from collections import OrderedDict
from copy import deepcopy
import os
from pathlib import Path
import stat
from threading import RLock

from src.reports import backtest
from src.reports._fingerprint import fingerprint
from src.research_lab.provenance import evidence_json


_NAMES = {name.split("/", 1)[0] for name in backtest._METADATA}
_NAMES.update(("artifacts", "code", ".archived_backtest.json", "study.json"))


def _snapshot(parent, dependencies=None):
    # Discover direct variants and collect metadata in the same directory pass.
    # Never descend into chat workspaces, logs or unrelated trees.
    found: dict[str, tuple | None] = {".": fingerprint(parent)}
    variants = []

    def record(name):
        try:
            found[name] = fingerprint(parent / name)
        except FileNotFoundError:
            found[name] = None

    def scan(path, prefix):
        with os.scandir(path) as entries:
            for entry in entries:
                if not prefix and entry.is_dir(follow_symlinks=False):
                    child = parent / entry.name
                    if (child / "run_card.json").is_file():
                        variants.append(entry.name)
                        found[entry.name] = fingerprint(
                            child, entry.stat(follow_symlinks=False)
                        )
                if entry.name in _NAMES:
                    info = entry.stat(follow_symlinks=False)
                    found[prefix + entry.name] = fingerprint(entry.path, info)
                    if entry.name == "code" and stat.S_ISDIR(info.st_mode):
                        record(prefix + "code/signal_engine.py")

    scan(parent, "")
    for variant in variants:
        scan(parent / variant, variant + "/")
    prefixes = [variant + "/" for variant in variants]
    if "run_card.json" in found or (
        "artifacts" in found and any((parent / name).is_file() for name in backtest.FILES.values())
    ):
        prefixes.append("")
    for prefix in prefixes:
        artifacts = prefix + "artifacts"
        directory_info = found.get(artifacts)
        if directory_info is None or not stat.S_ISDIR(directory_info[2]):
            continue
        pending = [artifacts]
        while pending:
            directory = pending.pop()
            with os.scandir(parent / directory) as entries:
                for entry in entries:
                    name = directory + "/" + entry.name
                    info = entry.stat(follow_symlinks=False)
                    found[name] = fingerprint(entry.path, info)
                    if stat.S_ISDIR(info.st_mode):
                        pending.append(name)

    # Read manifests only after fingerprinting the cards. If a writer replaces
    # one during the read, the second snapshot forces a fresh dependency list.
    cacheable = ".archived_backtest.json" not in found
    if dependencies is None:
        try:
            dependencies = tuple(_references(parent, prefixes, found))
        except (ValueError, KeyError, TypeError, AttributeError):
            dependencies, cacheable = (), False
    for relative in dependencies:
        name = ""
        for part in relative:
            name = name + "/" + part if name else part
            if name not in found:
                record(name)
            value = found[name]
            if value is None or not stat.S_ISDIR(value[2]):
                break
    return found, dependencies, cacheable


def _references(parent, prefixes, found):
    for prefix in prefixes:
        card = prefix + "run_card.json"
        if card not in found or not stat.S_ISREG(found[card][2]):
            continue
        data = evidence_json((parent / card).read_bytes())
        for entry in data.get("artifacts", []):
            name = entry["path"]
            if (not isinstance(name, str) or "\\" in name
                    or any(part in {"", ".", ".."} or ":" in part for part in name.split("/"))):
                raise ValueError("Invalid evidence path")
            # The entire artifacts tree already participates in the snapshot.
            if not name.startswith("artifacts/"):
                yield (prefix + name).split("/")


class MetadataIndex:
    """Reuse derived summaries while their actual local inputs remain unchanged."""

    def __init__(self):
        """Initialize a disposable index and serialize its refreshes."""
        self._roots = OrderedDict()
        self._lock = RLock()

    def rows(self, root, parents, load, errors):
        """Refresh changed runs and drop removed entries under one lock.

        Args:
            root: Trusted runs root.
            parents: Current, non-redirected direct children.
            load: Existing reader for one parent and its variants.
            errors: Request-local degraded source set.

        Returns:
            Independent metadata mappings, safe for request-local mutation.

        Raises:
            OSError: The trusted root cannot be inspected.
        """
        root = Path(root)
        info = root.stat()
        identity = (os.path.abspath(root), info.st_dev, info.st_ino)
        with self._lock:
            previous = self._roots.pop(identity, {})
            current, rows = {}, []
            for number, parent in enumerate(parents):
                old = previous.get(parent.name)
                local_errors: set[str]
                try:
                    before, dependencies, cacheable = _snapshot(parent, old[1] if old else None)
                    if old and old[0] == before:
                        result, local_errors = old[2], set()
                    else:
                        for attempt in range(2):
                            if old or attempt:
                                before, dependencies, cacheable = _snapshot(parent)
                            local_errors = set()
                            result = list(load(parent, number, local_errors))
                            if before == _snapshot(parent, dependencies)[0]:
                                break
                        else:
                            raise OSError("Report inputs changed during indexing")
                    # A transient read/validation error must be retried next time.
                    if cacheable and not local_errors:
                        current[parent.name] = (before, dependencies, result)
                    rows.extend(deepcopy(result))
                    errors.update(local_errors)
                except (OSError, ValueError, TypeError):
                    errors.add("backtest")
            self._roots[identity] = current
            # Bound independent host roots; each root retains only live runs.
            while len(self._roots) > 4:
                self._roots.popitem(last=False)
            return rows
