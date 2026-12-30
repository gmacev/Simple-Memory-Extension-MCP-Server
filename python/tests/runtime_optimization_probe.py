from __future__ import annotations

import sys
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock, patch

from simple_memory_models.tokenization import count_token_lengths, rerank_batches


class FakeTokenizer:
    def __init__(self) -> None:
        self.calls: list[tuple[list[str], dict[str, object]]] = []

    def __call__(self, texts: list[str], **options: object) -> dict[str, list[int]]:
        self.calls.append((texts, options))
        return {"length": [len(text) + 2 for text in texts]}


tokenizer = FakeTokenizer()
assert count_token_lengths(tokenizer, []) == []
assert tokenizer.calls == []
assert count_token_lengths(tokenizer, ["a", "abcd", ""]) == [3, 6, 2]
assert len(tokenizer.calls) == 1
texts, options = tokenizer.calls[0]
assert texts == ["a", "abcd", ""]
assert options == {
    "add_special_tokens": True,
    "truncation": False,
    "padding": False,
    "return_length": True,
}


class InvalidTokenizer:
    def __call__(self, _texts: list[str], **_options: object) -> dict[str, list[int]]:
        return {"length": [1]}


try:
    count_token_lengths(InvalidTokenizer(), ["one", "two"])
except RuntimeError as error:
    assert "invalid length batch" in str(error)
else:
    raise AssertionError("Invalid tokenizer batch response should fail")

# This probe also runs without an installed model environment.
standalone = Mock(side_effect=lambda *args, **kwargs: FakeTokenizer())
model = Mock(return_value=SimpleNamespace(tokenizer=FakeTokenizer()))
with patch.dict(
    sys.modules,
    {
        "numpy": Mock(),
        "torch": Mock(),
        "sentence_transformers": SimpleNamespace(SentenceTransformer=model),
        "transformers": SimpleNamespace(
            AutoTokenizer=SimpleNamespace(from_pretrained=standalone),
            PreTrainedTokenizerBase=FakeTokenizer,
        ),
        "simple_memory_models.model_cache": Mock(),
        "simple_memory_models.reranker": Mock(),
    },
):
    from simple_memory_models.runtime import (
        DEFAULT_EMBEDDING_MODEL,
        DEFAULT_EMBEDDING_REVISION,
        ModelRuntime,
        RuntimeConfig,
    )

config = RuntimeConfig(DEFAULT_EMBEDDING_MODEL, DEFAULT_EMBEDDING_REVISION, "", "cpu", 8, 4, True)
embed_first = ModelRuntime(config)
shared = embed_first._get_embedding().tokenizer
assert embed_first.count_tokens(["a"]) == [3]
assert embed_first._get_tokenizer() is shared
standalone.assert_not_called()

count_first = ModelRuntime(config)
assert count_first.count_tokens(["a"]) == [3]
assert not count_first.embedding_loaded
assert count_first._get_tokenizer() is not shared
assert count_first._get_embedding().tokenizer is count_first._get_tokenizer()
assert count_first.count_tokens(["abcd"]) == [6]
standalone.assert_called_once()

for custom in (replace(config, embedding_model="other"), replace(config, embedding_revision="v2")):
    runtime = ModelRuntime(custom)
    assert runtime._get_embedding().tokenizer is not runtime._get_tokenizer()

for unavailable in (None, object()):
    model.return_value.tokenizer = unavailable
    fallback = ModelRuntime(config)
    fallback._get_embedding()
    assert fallback.count_tokens(["a"]) == [3]


class PaddedRows:
    """Track row selection and trimming without requiring NumPy or PyTorch."""

    def __init__(self, lengths: list[int]) -> None:
        self.lengths = lengths
        self.shape = (len(lengths), max(lengths))

    def sum(self, axis: int) -> SimpleNamespace:
        assert axis == 1
        return SimpleNamespace(tolist=lambda: self.lengths)

    def __getitem__(self, key: tuple[list[int], slice]) -> tuple[list[int], int]:
        rows, columns = key
        assert columns == slice(None, max(self.lengths[i] for i in rows))
        return rows, columns.stop


for lengths in ([500], [255, 1], [300, 101], [400, 400, 400], [420, 330, 210, 110]):
    indices = list(range(len(lengths)))
    inputs = {"attention_mask": PaddedRows(lengths)}
    assert list(rerank_batches(indices, inputs)) == [(indices, inputs)]

for lengths in ([256, 1], [300, 100]):
    inputs = {"attention_mask": PaddedRows(lengths)}
    assert len(list(rerank_batches([0, 1], inputs))) == 2

# Token length order differs from both character order and original request order.
inputs = {name: PaddedRows([21, 512, 16, 492]) for name in ("input_ids", "attention_mask")}
large, small = rerank_batches([7, 4, 6, 5], inputs)
assert large == ([4, 5], {name: ([1, 3], 512) for name in inputs})
assert small == ([7, 6], {name: ([0, 2], 21) for name in inputs})

print("Python runtime optimization probe passed.")
