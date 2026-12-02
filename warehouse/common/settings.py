"""PROVISIONAL reconstruction of common.settings - see common/__init__.py.

Contract surface required by matching/run.py: layer_dir(layer) -> Path for
the medallion layer names "staging" and "processed".
"""
from __future__ import annotations

import os
from pathlib import Path


def data_root() -> Path:
    return Path(os.environ.get("DIR_DATA", "data"))


def layer_dir(layer: str) -> Path:
    layers = {
        "staging": data_root() / "staging",
        "processed": data_root() / "processed" / "matching",
    }
    try:
        return layers[layer]
    except KeyError:
        raise ValueError(f"unknown layer {layer!r}; expected one of {sorted(layers)}") from None
