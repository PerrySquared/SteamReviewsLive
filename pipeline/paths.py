"""Shared filesystem constants for the reviews pipeline."""

from pathlib import Path

# Project root (parent of the pipeline package)
BASE_PATH = Path(__file__).resolve().parent.parent
CHECKPOINT_FILENAME = "checkpoint.json"
