from __future__ import annotations

from huggingface_hub import try_to_load_from_cache
from transformers.utils import hub as transformers_hub

# Transformers 4.x can use a separate cache, notably on Intel macOS.
TRANSFORMERS_CACHE = getattr(transformers_hub, "TRANSFORMERS_CACHE", None)


def has_cached_files(
    model_id: str, revision: str, filenames: tuple[str, ...], *, cache_dir: str | None = None
) -> bool:
    return all(
        isinstance(try_to_load_from_cache(model_id, filename, cache_dir, revision), str)
        for filename in filenames
    )
