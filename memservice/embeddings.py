"""Local ONNX embedding backend for M1/M3 (fastembed + BAAI/bge-small-zh-v1.5, 512d).

Kept strictly outside the M0 ingest path (F1: ingest.py / daemon.py must never import this).
"""

from __future__ import annotations

import os
import threading
from typing import Iterable

import numpy as np

os.environ.setdefault("HF_HUB_DISABLE_SYMLINKS_WARNING", "1")

DEFAULT_EMBED_MODEL = "BAAI/bge-small-zh-v1.5"
DEFAULT_EMBED_DIM = 512
DEFAULT_EMBED_NORMALIZATION = "l2"
BGE_ZH_QUERY_INSTRUCTION = "为这个句子生成表示以用于检索相关文章："

_SINGLETON_LOCK = threading.Lock()
_SINGLETON_CACHE: dict[str, "FastEmbedder"] = {}


class FastEmbedder:
    """Local CPU ONNX embedder backed by fastembed (default: BAAI/bge-small-zh-v1.5, 512d)."""

    def __init__(
        self,
        model_name: str = DEFAULT_EMBED_MODEL,
        *,
        cache_dir: str | None = None,
    ) -> None:
        from fastembed import TextEmbedding

        self.model_name = model_name
        self._query_prefix = BGE_ZH_QUERY_INSTRUCTION if "bge-" in model_name.lower() and "-zh" in model_name.lower() else ""
        resolved_cache = cache_dir or os.environ.get("MEMSERVICE_EMBED_CACHE_DIR")
        kwargs = {"cache_dir": resolved_cache} if resolved_cache else {}
        self._model = TextEmbedding(model_name=model_name, **kwargs)
        # Verify dimension once on init
        probe = next(self._model.embed(["init"]))
        self.dim = int(len(probe))
        self.normalization = DEFAULT_EMBED_NORMALIZATION

    def version_spec(self) -> dict[str, str | int]:
        """Pinned embedding version metadata required for future rollback fidelity (60 §4)."""
        return {
            "model_id": self.model_name,
            "dim": self.dim,
            "normalization": self.normalization,
        }

    def embed(self, text: str) -> np.ndarray:
        """Embed a document/passage text into an L2-normalized float32 unit vector."""
        vec = np.asarray(next(self._model.embed([text])), dtype=np.float32)
        norm = float(np.linalg.norm(vec))
        if norm > 0.0:
            vec = vec / norm
        return vec

    def embed_query(self, query: str) -> np.ndarray:
        """Embed a retrieval query (applies official BGE-zh query instruction when applicable)."""
        return self.embed(f"{self._query_prefix}{query}" if self._query_prefix else query)

    def embed_batch(self, texts: Iterable[str]) -> list[np.ndarray]:
        """Batch-embed texts into L2-normalized float32 unit vectors."""
        items = list(texts)
        if not items:
            return []
        out: list[np.ndarray] = []
        for raw_vec in self._model.embed(items):
            vec = np.asarray(raw_vec, dtype=np.float32)
            norm = float(np.linalg.norm(vec))
            if norm > 0.0:
                vec = vec / norm
            out.append(vec)
        return out


def get_default_embedder(model_name: str = DEFAULT_EMBED_MODEL) -> FastEmbedder:
    """Return a cached process-wide FastEmbedder instance to avoid repeated ONNX loads."""
    with _SINGLETON_LOCK:
        inst = _SINGLETON_CACHE.get(model_name)
        if inst is None:
            inst = FastEmbedder(model_name=model_name)
            _SINGLETON_CACHE[model_name] = inst
        return inst


def warmup_embedder(embedder: FastEmbedder | None = None) -> float:
    """Pre-load the embedder and execute one dummy query vector so first probe has no cold-start spike."""
    import time

    t0 = time.perf_counter()
    emb = embedder or get_default_embedder()
    emb.embed_query("warmup 预热查询向量")
    return (time.perf_counter() - t0) * 1000.0
