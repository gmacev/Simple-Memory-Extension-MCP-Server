"""Run in a fresh managed interpreter to check the installed Transformers patch."""

import importlib

import transformers
from transformers.utils.import_utils import create_import_structure_from_path

before = create_import_structure_from_path.cache_info()
models = importlib.import_module("transformers.models")
after = create_import_structure_from_path.cache_info()

assert after.misses == before.misses, "transformers.models rescanned the model tree"
assert models.BertConfig is transformers.BertConfig, "lazy model exports disagree"
