from __future__ import annotations

import os
import threading
from dataclasses import dataclass
from hashlib import sha256
from typing import Any

import numpy as np
import torch
from sentence_transformers import SentenceTransformer
from transformers import AutoTokenizer, PreTrainedTokenizerBase

from .model_cache import TRANSFORMERS_CACHE, has_cached_files
from .reranker import Reranker
from .tokenization import count_token_lengths

DEFAULT_EMBEDDING_MODEL = "codefuse-ai/F2LLM-v2-330M"
DEFAULT_RERANKER_MODEL = "hindsight-ai/hs-rerank-1"
DEFAULT_EMBEDDING_REVISION = "1b8f03017b9f12220a3ab3a1d0b1fbe441cede93"
DEFAULT_RERANKER_REVISION = "927f5be31280298a51cf29af8a29cb111ed812c5"
DEFAULT_QUERY_INSTRUCTION = (
    "Given a memory query, retrieve stored information useful for answering the query "
    "or guiding an action."
)
EMBEDDING_TOKENIZER_FILES = (
    "config.json",
    "tokenizer_config.json",
    "tokenizer.json",
    "special_tokens_map.json",
    "added_tokens.json",
    "merges.txt",
    "vocab.json",
)
# Sentence Transformers can silently substitute default pooling when modules.json
# is missing. Require the complete inference configuration for the pinned model.
EMBEDDING_MODEL_FILES = (
    *EMBEDDING_TOKENIZER_FILES,
    "model.safetensors",
    "modules.json",
    "config_sentence_transformers.json",
    "1_Pooling/config.json",
)


def accelerator_available(name: str) -> bool:
    device_type, _, raw_index = name.partition(":")
    index = int(raw_index) if raw_index else 0
    if device_type == "cuda":
        return torch.cuda.is_available() and index < torch.cuda.device_count()
    if device_type == "xpu":
        xpu = getattr(torch, "xpu", None)
        return bool(xpu and xpu.is_available() and index < xpu.device_count())
    if device_type == "mps":
        mps = getattr(torch.backends, "mps", None)
        return bool(mps and mps.is_available())
    return device_type == "cpu"


def preferred_device() -> str:
    if getattr(torch.version, "hip", None):
        from .amd import MARKER, ranked_devices

        if MARKER.is_file():
            verified, _, arch = MARKER.read_text(encoding="ascii").partition(":")
            matches = [i for i, _ in ranked_devices(torch.cuda, {arch})]
            if not matches:
                return "cpu"
            index = next((i for i in matches if str(i) == verified), matches[0])
            torch.cuda.set_device(index)
            return f"cuda:{index}"
    for device in ("cuda", "xpu", "mps"):
        if accelerator_available(device):
            return device
    return "cpu"


@dataclass(frozen=True, slots=True)
class RuntimeConfig:
    embedding_model: str
    embedding_revision: str
    query_instruction: str
    device: str
    embedding_batch_size: int
    rerank_batch_size: int
    local_files_only: bool

    @classmethod
    def from_environment(cls) -> RuntimeConfig:
        requested_device = os.getenv("SIMPLE_MEMORY_DEVICE", "auto").strip().lower()
        device = preferred_device() if requested_device == "auto" else requested_device
        if not accelerator_available(device):
            raise RuntimeError(
                f"Requested device {device!r} is unavailable in the installed PyTorch backend"
            )
        return cls(
            embedding_model=os.getenv("SIMPLE_MEMORY_EMBEDDING_MODEL", DEFAULT_EMBEDDING_MODEL),
            embedding_revision=os.getenv(
                "SIMPLE_MEMORY_EMBEDDING_REVISION", DEFAULT_EMBEDDING_REVISION
            ),
            query_instruction=os.getenv(
                "SIMPLE_MEMORY_QUERY_INSTRUCTION", DEFAULT_QUERY_INSTRUCTION
            ),
            device=device,
            embedding_batch_size=int(os.getenv("SIMPLE_MEMORY_EMBED_BATCH_SIZE", "8")),
            rerank_batch_size=int(os.getenv("SIMPLE_MEMORY_RERANK_BATCH_SIZE", "4")),
            local_files_only=os.getenv("SIMPLE_MEMORY_LOCAL_FILES_ONLY", "false").lower() == "true",
        )


class ModelRuntime:
    def __init__(self, config: RuntimeConfig) -> None:
        self.config = config
        self._embedding: SentenceTransformer | None = None
        self._reranker: Reranker | None = None
        self._tokenizer: PreTrainedTokenizerBase | None = None
        self._lock = threading.RLock()

    @property
    def embedding_loaded(self) -> bool:
        return self._embedding is not None

    @property
    def reranker_loaded(self) -> bool:
        return self._reranker is not None

    def _model_kwargs(self) -> dict[str, Any]:
        device_type = self.config.device.partition(":")[0]
        if device_type == "cuda" and torch.cuda.is_bf16_supported():
            return {"torch_dtype": torch.bfloat16}
        if device_type == "xpu":
            xpu = getattr(torch, "xpu", None)
            supports_bf16 = getattr(xpu, "is_bf16_supported", None)
            if supports_bf16 and supports_bf16():
                return {"torch_dtype": torch.bfloat16}
        if device_type in {"cuda", "xpu", "mps"}:
            return {"torch_dtype": torch.float16}
        return {"torch_dtype": torch.float32}

    def _device_name(self) -> str:
        device_type, _, raw_index = self.config.device.partition(":")
        index = int(raw_index) if raw_index else 0
        if device_type == "cuda":
            return torch.cuda.get_device_name(index)
        if device_type == "xpu":
            xpu = getattr(torch, "xpu", None)
            return str(xpu.get_device_name(index)) if xpu else "Intel XPU"
        if device_type == "mps":
            return "Apple Metal"
        return "CPU"

    def _uses_default_embedding(self) -> bool:
        return (
            self.config.embedding_model == DEFAULT_EMBEDDING_MODEL
            and self.config.embedding_revision == DEFAULT_EMBEDDING_REVISION
        )

    def _get_embedding(self) -> SentenceTransformer:
        with self._lock:
            if self._embedding is None:
                self._embedding = SentenceTransformer(
                    self.config.embedding_model,
                    revision=self.config.embedding_revision,
                    device=self.config.device,
                    model_kwargs=self._model_kwargs(),
                    processor_kwargs={"padding_side": "left"},
                    trust_remote_code=True,
                    local_files_only=self._use_cached_embedding(tokenizer_only=False),
                )
                # Counting disables padding and truncation. For the pinned model we can
                # also release any standalone tokenizer loaded before the first embedding.
                if self._uses_default_embedding():
                    tokenizer = self._embedding.tokenizer
                    if isinstance(tokenizer, PreTrainedTokenizerBase):
                        self._tokenizer = tokenizer
            return self._embedding

    def _get_reranker(self) -> Reranker:
        with self._lock:
            if self._reranker is None:
                self._reranker = Reranker(
                    DEFAULT_RERANKER_MODEL,
                    revision=DEFAULT_RERANKER_REVISION,
                    device=self.config.device,
                    batch_size=self.config.rerank_batch_size,
                    local_files_only=self.config.local_files_only,
                )
            return self._reranker

    def _get_tokenizer(self) -> PreTrainedTokenizerBase:
        with self._lock:
            if self._tokenizer is None:
                self._tokenizer = AutoTokenizer.from_pretrained(
                    self.config.embedding_model,
                    revision=self.config.embedding_revision,
                    trust_remote_code=True,
                    local_files_only=self._use_cached_embedding(tokenizer_only=True),
                )
            return self._tokenizer

    def _use_cached_embedding(self, *, tokenizer_only: bool) -> bool:
        if self.config.local_files_only:
            return True

        model_id, revision = self.config.embedding_model, self.config.embedding_revision
        if not self._uses_default_embedding():
            return False
        if tokenizer_only:
            return has_cached_files(
                model_id, revision, EMBEDDING_TOKENIZER_FILES, cache_dir=TRANSFORMERS_CACHE
            )

        cache_dir = os.getenv("SENTENCE_TRANSFORMERS_HOME") or None
        # With no explicit Sentence Transformers cache, the two libraries can
        # resolve different directories. Only use offline loading if both are ready.
        return has_cached_files(
            model_id, revision, EMBEDDING_MODEL_FILES, cache_dir=cache_dir
        ) and (
            cache_dir is not None
            or TRANSFORMERS_CACHE is None
            or has_cached_files(
                model_id,
                revision,
                (*EMBEDDING_TOKENIZER_FILES, "model.safetensors"),
                cache_dir=TRANSFORMERS_CACHE,
            )
        )

    def count_tokens(self, texts: list[str]) -> list[int]:
        return count_token_lengths(self._get_tokenizer(), texts) if texts else []

    def embed_documents(self, texts: list[str]) -> np.ndarray:
        if not texts:
            return np.empty((0, 0), dtype=np.float32)
        model = self._get_embedding()
        vectors = model.encode(
            texts,
            batch_size=self.config.embedding_batch_size,
            normalize_embeddings=True,
            convert_to_numpy=True,
            show_progress_bar=False,
        )
        return vectors.astype("float32", copy=False)

    def embed_queries(self, texts: list[str]) -> np.ndarray:
        if not texts:
            return np.empty((0, 0), dtype=np.float32)
        if len(texts) == 1:
            return self.embed_query(texts[0])[None, :]
        model = self._get_embedding()
        prompt = f"Instruct: {self.config.query_instruction}\nQuery: "
        vectors = model.encode(
            texts,
            prompt=prompt,
            batch_size=self.config.embedding_batch_size,
            normalize_embeddings=True,
            convert_to_numpy=True,
            show_progress_bar=False,
        )
        return vectors.astype("float32", copy=False)

    def embed_query(self, text: str) -> np.ndarray:
        model = self._get_embedding()
        prompt = f"Instruct: {self.config.query_instruction}\nQuery: "
        vector = model.encode(
            [text],
            prompt=prompt,
            batch_size=1,
            normalize_embeddings=True,
            convert_to_numpy=True,
            show_progress_bar=False,
        )[0]
        return vector.astype("float32", copy=False)

    def rerank_pairs(self, pairs: list[tuple[str, str]]) -> list[float]:
        if not pairs:
            return []
        return self._get_reranker().predict(pairs)

    def rerank(self, query: str, documents: list[str]) -> list[float]:
        return self.rerank_pairs([(query, document) for document in documents])

    def model_info(self) -> dict[str, object]:
        embedding_dimension: int | None = None
        if self._embedding is not None:
            embedding_dimension = self._embedding.get_embedding_dimension()
        return {
            "embedding_model": self.config.embedding_model,
            "embedding_revision": self.config.embedding_revision,
            "reranker_model": DEFAULT_RERANKER_MODEL,
            "reranker_revision": DEFAULT_RERANKER_REVISION,
            "query_instruction_hash": sha256(
                self.config.query_instruction.encode("utf-8")
            ).hexdigest(),
            "rerank_instruction_hash": sha256(b"").hexdigest(),
            "device": self.config.device,
            "device_name": self._device_name(),
            "torch_version": torch.__version__,
            "torch_cuda_version": torch.version.cuda,
            "embedding_dimension": embedding_dimension,
            "embedding_loaded": self.embedding_loaded,
            "reranker_loaded": self.reranker_loaded,
        }
