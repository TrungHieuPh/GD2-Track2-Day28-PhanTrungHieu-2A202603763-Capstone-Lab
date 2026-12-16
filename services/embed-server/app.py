"""Lightweight OpenAI-compatible 384-dim offline embedding server (PyTorch CPU).

Drop-in replacement for vllm-openai-cpu on <= 8 GiB Docker Desktop VMs:
serves the exact same local ./models/paraphrase-multilingual-MiniLM-L12-v2
model offline on the internal `models` network with ~400 MiB RAM (~6x lighter).
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any

import torch
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from transformers import AutoModel, AutoTokenizer

MODEL_PATH = os.environ.get("EMBED_MODEL_PATH", "/models/embed")
SERVED_NAME = os.environ.get("SERVED_MODEL_NAME", "embed")
MAX_LENGTH = int(os.environ.get("MAX_MODEL_LEN", "512"))

_tokenizer = None
_model = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _tokenizer, _model
    torch.set_num_threads(min(4, os.cpu_count() or 2))
    _tokenizer = AutoTokenizer.from_pretrained(MODEL_PATH, local_files_only=True)
    _model = AutoModel.from_pretrained(MODEL_PATH, local_files_only=True)
    _model.eval()
    yield


app = FastAPI(title="vin-day28-embed-server", version="1.0.0", lifespan=lifespan)


class EmbedRequest(BaseModel):
    model: str = SERVED_NAME
    input: str | list[str]


def _mean_pool(last_hidden: torch.Tensor, attention_mask: torch.Tensor) -> torch.Tensor:
    mask = attention_mask.unsqueeze(-1).expand(last_hidden.size()).float()
    summed = torch.sum(last_hidden * mask, dim=1)
    counts = torch.clamp(mask.sum(dim=1), min=1e-9)
    return summed / counts


@app.get("/health")
def health() -> dict[str, Any]:
    ready = _model is not None and _tokenizer is not None
    if not ready:
        raise HTTPException(status_code=503, detail="Model loading")
    return {"status": "ok", "model": SERVED_NAME, "dimensions": 384}


@app.get("/v1/models")
def list_models() -> dict[str, Any]:
    return {
        "object": "list",
        "data": [{"id": SERVED_NAME, "object": "model", "owned_by": "local"}],
    }


@app.post("/v1/embeddings")
def embeddings(req: EmbedRequest) -> dict[str, Any]:
    if _model is None or _tokenizer is None:
        raise HTTPException(status_code=503, detail="Model not ready")
    texts = [req.input] if isinstance(req.input, str) else list(req.input)
    if not texts:
        return {"object": "list", "data": [], "model": req.model, "usage": {"prompt_tokens": 0, "total_tokens": 0}}

    encoded = _tokenizer(
        texts,
        padding=True,
        truncation=True,
        max_length=MAX_LENGTH,
        return_tensors="pt",
    )
    prompt_tokens = int(encoded["attention_mask"].sum().item())
    with torch.no_grad():
        out = _model(**encoded)
        pooled = _mean_pool(out.last_hidden_state, encoded["attention_mask"])
        vectors = pooled.cpu().tolist()

    return {
        "object": "list",
        "data": [
            {"object": "embedding", "index": i, "embedding": vec}
            for i, vec in enumerate(vectors)
        ],
        "model": req.model,
        "usage": {"prompt_tokens": prompt_tokens, "total_tokens": prompt_tokens},
    }
