"""Defer optional Transformers imports in the managed model environment."""

from __future__ import annotations

import csv
import re
import sys
import sysconfig
from base64 import urlsafe_b64encode
from hashlib import sha256
from importlib.metadata import distributions
from io import StringIO
from pathlib import Path
from stat import S_IMODE
from tempfile import NamedTemporaryFile

MARKER = "\n# Simple Memory startup import patch\n"
# Review the import and call sites before enabling this for a new wheel version.
SUPPORTED = {"sentence-transformers": {"5.6.0"}, "transformers": {"4.57.6", "5.14.1"}}


def replace_once(source: str, original: str, replacement: str) -> str:
    if source.count(original) != 1:
        raise ValueError(f"Expected one occurrence of {original!r}")
    return source.replace(original, replacement, 1)


def assignment_solver(source: str) -> str:
    source = replace_once(
        source,
        "if is_scipy_available():\n    from scipy.optimize import linear_sum_assignment\n\n\n",
        "",
    )
    if "from ..utils import is_scipy_available\n" in source:
        source = source.replace("from ..utils import is_scipy_available\n\n", "", 1)
    else:
        source = replace_once(source, "is_scipy_available, ", "")
    source, count = re.subn(
        r"(?m)^( +)((?:group_)?indices = \[linear_sum_assignment\()",
        r"\1from scipy.optimize import linear_sum_assignment\n\n\1\2",
        source,
    )
    if count != 1:
        raise ValueError("Expected one object-detection assignment call")
    return source


def transformer_edits(version: str) -> dict[str, list[tuple[str, str]]]:
    edits = {
        # Match the Path cache key used by transformers/__init__.py. Passing the
        # __init__.py filename instead rescans the same tree before normalizing it.
        # Keep the distinct prefixed and unprefixed export maps.
        "models/__init__.py": [
            ("    import sys\n", "    import sys\n    from pathlib import Path\n"),
            ("define_import_structure(_file)", "define_import_structure(Path(_file).parent)"),
        ],
        "generation/candidate_generator.py": [
            ("if is_sklearn_available():\n    from sklearn.metrics import roc_curve\n\n", ""),
            (
                "                fpr, tpr, thresholds = roc_curve(",
                "                from sklearn.metrics import roc_curve\n\n"
                "                fpr, tpr, thresholds = roc_curve(",
            ),
        ],
        "data/metrics/__init__.py": [
            (
                "from ...utils import is_sklearn_available, requires_backends",
                "from ...utils import requires_backends",
            ),
            (
                "if is_sklearn_available():\n    from scipy.stats import pearsonr, spearmanr\n"
                "    from sklearn.metrics import f1_score, matthews_corrcoef\n\n\n",
                "",
            ),
            (
                "    acc = simple_accuracy(",
                "    from sklearn.metrics import f1_score\n\n    acc = simple_accuracy(",
            ),
            (
                "    pearson_corr = pearsonr(",
                "    from scipy.stats import pearsonr, spearmanr\n\n    pearson_corr = pearsonr(",
            ),
            (
                '        return {"mcc": matthews_corrcoef(',
                "        from sklearn.metrics import "
                'matthews_corrcoef\n\n        return {"mcc": matthews_corrcoef(',
            ),
        ],
    }
    if version == "5.14.1":
        edits["modeling_utils.py"] = [
            ("from .integrations.finegrained_fp8 import ALL_FP8_EXPERTS_FUNCTIONS\n", ""),
            (
                '        base_experts_fns = ["eager"] + list(set(ALL_EXPERTS_FUNCTIONS.keys()) | '
                "set(ALL_FP8_EXPERTS_FUNCTIONS.keys()))",
                '        base_experts_fns = ["eager", *ALL_EXPERTS_FUNCTIONS.keys()]\n'
                "        if applicable_experts not in base_experts_fns:\n"
                "            from .integrations.finegrained_fp8 import "
                "ALL_FP8_EXPERTS_FUNCTIONS\n\n"
                '            base_experts_fns = ["eager"] + list(\n'
                "                set(ALL_EXPERTS_FUNCTIONS.keys()) | "
                "set(ALL_FP8_EXPERTS_FUNCTIONS.keys())\n"
                "            )",
            ),
        ]
    return edits


SENTENCE_TRANSFORMER_EDITS = {
    "util/similarity.py": [
        ("from sklearn.metrics import pairwise_distances\n", ""),
        (
            "        dist = pairwise_distances(",
            "        from sklearn.metrics import pairwise_distances\n\n"
            "        dist = pairwise_distances(",
        ),
    ],
    "util/tensor.py": [
        ("from typing import Any, overload", "from typing import TYPE_CHECKING, Any, overload"),
        (
            "from scipy.sparse import coo_matrix\nfrom torch import Tensor, device",
            "from torch import Tensor, device\n\n"
            "if TYPE_CHECKING:\n    from scipy.sparse import coo_matrix",
        ),
        (
            "    return coo_matrix(",
            "    from scipy.sparse import coo_matrix\n\n    return coo_matrix(",
        ),
    ],
}


def write_atomic(path: Path, data: bytes) -> None:
    # uv can hard-link installed files to its wheel cache. Replace the directory
    # entry so the original cached wheel and other environments stay intact.
    with NamedTemporaryFile(dir=path.parent, delete=False) as pending:
        temporary = Path(pending.name)
    try:
        temporary.write_bytes(data)
        temporary.chmod(S_IMODE(path.stat().st_mode))
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def apply(site: Path) -> None:
    installed = {
        distribution.metadata["Name"].lower().replace("_", "-"): distribution
        for distribution in distributions(path=[str(site)])
    }
    changes: dict[Path, bytes] = {}
    for package, versions in SUPPORTED.items():
        distribution = installed[package]
        version = distribution.version
        if version not in versions:
            print(f"Skipping optional import patch for {package} {version}")
            continue
        package_dir = site / package.replace("-", "_")
        planned: dict[str, list[tuple[str, str]]]
        if package == "sentence-transformers":
            planned = SENTENCE_TRANSFORMER_EDITS
        else:
            planned = transformer_edits(version)
            for name in ("for_object_detection", "deformable_detr", "grounding_dino", "rt_detr"):
                planned[f"loss/loss_{name}.py"] = []
            if version == "5.14.1":
                planned.update({"loss/loss_lw_detr.py": [], "loss/loss_rf_detr.py": []})

        updated: dict[str, bytes] = {}
        for relative, edits in planned.items():
            path = package_dir / relative
            source = path.read_text(encoding="utf-8")
            if not source.endswith(MARKER):
                try:
                    if not edits:
                        source = assignment_solver(source)
                    for original, replacement in edits:
                        source = replace_once(source, original, replacement)
                    compile(source, str(path), "exec")
                except (ValueError, SyntaxError) as error:
                    raise ValueError(
                        f"Cannot patch {package} {version} at {relative}: {error}"
                    ) from error
                updated[path.relative_to(site).as_posix()] = (source + MARKER).encode("utf-8")

        if updated:
            record = next(file for file in distribution.files or () if file.name == "RECORD")
            rows = list(csv.reader(StringIO(record.read_text(encoding="utf-8"))))
            for row in rows:
                if row[0] in updated:
                    data = updated[row[0]]
                    digest = urlsafe_b64encode(sha256(data).digest()).decode().rstrip("=")
                    row[1:] = [f"sha256={digest}", str(len(data))]
            stream = StringIO(newline="")
            csv.writer(stream, lineterminator="\n").writerows(rows)
            changes[Path(record.locate())] = stream.getvalue().encode("utf-8")
            changes.update((site / relative, data) for relative, data in updated.items())
        print(f"{package} {version}: {len(updated)} startup import files patched")

    for path, data in changes.items():
        write_atomic(path, data)


if __name__ == "__main__":
    if sys.prefix == sys.base_prefix:
        raise SystemExit("Run this patch with the Simple Memory virtual environment's Python")
    apply(Path(sysconfig.get_path("purelib")))
