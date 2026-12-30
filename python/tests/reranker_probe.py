"""Check score placement using real tensor operations and deterministic model outputs."""

import sys
from pathlib import Path
from types import SimpleNamespace

import torch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from simple_memory_models.reranker import Reranker


def check_scores(*, onnx: bool) -> None:
    reranker = Reranker.__new__(Reranker)
    reranker.onnx = onnx
    reranker.batch_size = 4
    reranker.device = "cpu"
    shapes = []
    calls = []

    # Character order is 3, 0, 2, 1, 4. Token order within the first batch is 1, 2, 0, 3.
    lengths = [20, 512, 32, 16, 280]
    pairs = [(str(i), "x" * size) for i, size in enumerate([8, 4, 6, 10, 2])]

    def tokenize(queries, documents, **options):
        rows = [int(q) for q in queries]
        assert [pairs[i][1] for i in rows] == documents
        calls.append(rows)
        sizes = torch.tensor([lengths[i] for i in rows])
        mask = (torch.arange(sizes.max()) < sizes[:, None]).long()
        ids = mask * torch.tensor(rows)[:, None]
        tensors = {"input_ids": ids, "attention_mask": mask}
        if options["return_tensors"] == "np":
            return {key: value.numpy() for key, value in tensors.items()}
        return tensors

    def logits(input_ids, attention_mask):
        assert input_ids.shape == attention_mask.shape
        shapes.append(tuple(input_ids.shape))
        return torch.as_tensor(input_ids[:, :1]).float()

    def run(names, feeds):
        assert names == ["logits"]
        assert all(value.dtype == "int64" for value in feeds.values())
        return (logits(**feeds).numpy(),)

    reranker.tokenizer = tokenize
    reranker.model = lambda **inputs: SimpleNamespace(logits=logits(**inputs))
    reranker.session = SimpleNamespace(run=run)
    assert reranker.predict([]) == []
    scores = reranker.predict(pairs)
    assert calls == [[3, 0, 2, 1], [4]]
    assert shapes == [(1, 512), (3, 32), (1, 280)]
    torch.testing.assert_close(torch.tensor(scores), torch.arange(5).float().sigmoid())


check_scores(onnx=False)
check_scores(onnx=True)
print("Reranker score placement passed for PyTorch and ONNX inputs.")
