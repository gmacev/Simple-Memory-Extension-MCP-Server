"""Run in a fresh managed interpreter to check the installed Transformers patch."""

import importlib
import sys

import transformers
from transformers.utils.import_utils import create_import_structure_from_path

before = create_import_structure_from_path.cache_info()
models = importlib.import_module("transformers.models")
after = create_import_structure_from_path.cache_info()

assert after.misses == before.misses, "transformers.models rescanned the model tree"
assert models.BertConfig is transformers.BertConfig, "lazy model exports disagree"

# Exercise the same import path as the worker before calling any sparse utilities.
import torch  # noqa: E402
from sentence_transformers import SentenceTransformer  # noqa: E402, F401
from sentence_transformers.util import manhattan_sim  # noqa: E402

assert "sklearn.metrics" not in sys.modules, "eagerly loaded sparse similarity metrics"
assert "scipy.optimize" not in sys.modules, "eagerly loaded the detection assignment solver"
left = torch.tensor([[0.0, 2.0], [1.0, 0.0]]).to_sparse()
right = torch.tensor([[1.0, 2.0]]).to_sparse()
assert manhattan_sim(left, right).tolist() == [[-1.0], [-2.0]]
