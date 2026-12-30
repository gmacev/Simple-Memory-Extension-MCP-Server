from __future__ import annotations

from collections.abc import Iterator, Mapping
from typing import Any, Protocol

MIN_RERANK_SPLIT_TOKENS = 256


class BatchTokenizer(Protocol):
    def __call__(self, texts: list[str], **options: object) -> Any: ...


def count_token_lengths(tokenizer: BatchTokenizer, texts: list[str]) -> list[int]:
    if not texts:
        return []
    encoded = tokenizer(
        texts,
        add_special_tokens=True,
        truncation=False,
        padding=False,
        return_length=True,
    )
    lengths = encoded.get("length")
    if not isinstance(lengths, list) or len(lengths) != len(texts):
        raise RuntimeError("Tokenizer returned an invalid length batch")
    return [int(length) for length in lengths]


def rerank_batches(
    indices: list[int], inputs: Mapping[str, Any]
) -> Iterator[tuple[list[int], Mapping[str, Any]]]:
    """Split a right-padded batch at most once, before transferring it to the device."""
    mask = inputs["attention_mask"]
    size, width = mask.shape
    if size < 2 or width < MIN_RERANK_SPLIT_TOKENS:
        yield indices, inputs
        return

    # Measure after truncation. Character lengths can misorder multilingual pairs.
    lengths = mask.sum(1).tolist()
    rows = sorted(range(size), key=lengths.__getitem__, reverse=True)
    # Only the shorter group loses columns. Require at least one third fewer
    # padded positions to justify a second model call.
    saved, split = max(((size - i) * (width - lengths[rows[i]]), i) for i in range(1, size))
    if saved * 3 < size * width:
        yield indices, inputs
        return

    for group in (rows[:split], rows[split:]):
        columns = lengths[group[0]]
        yield (
            [indices[i] for i in group],
            {name: value[group, :columns] for name, value in inputs.items()},
        )
