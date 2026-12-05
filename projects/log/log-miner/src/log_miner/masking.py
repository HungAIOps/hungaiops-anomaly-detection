"""Drain3 masking rules used identically by both roles."""

from pathlib import Path

import yaml
from drain3.masking import MaskingInstruction

DEFAULT_MASKS = [
    {
        "regex_pattern": (
            r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
            r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b"
        ),
        "mask_with": "UUID",
    },
    {"regex_pattern": r"\b(?:\d{1,3}\.){3}\d{1,3}\b", "mask_with": "IP"},
    {
        "regex_pattern": r"(?<![\w:])(?:[0-9a-fA-F]{0,4}:){2,7}[0-9a-fA-F]{0,4}(?![\w:])",
        "mask_with": "IP",
    },
    {"regex_pattern": r"\b\d{4}-\d\d-\d\d[T ][\d:.]+Z?\b", "mask_with": "TIME"},
    {"regex_pattern": r"\b(?:0x)?[0-9a-fA-F]{12,}\b", "mask_with": "HEX"},
    {"regex_pattern": r"(?<!\w)/(?:[\w.-]+/)*[\w.-]+", "mask_with": "PATH"},
]


def load_masks(path: Path | None) -> list[MaskingInstruction]:
    """Load a YAML list of regex_pattern/mask_with mappings."""
    entries = yaml.safe_load(path.read_text()) if path else DEFAULT_MASKS
    return [MaskingInstruction(x["regex_pattern"], x["mask_with"]) for x in entries]
