from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True)
class Emit:
    topic: Literal["decisions", "recon", "late", "dlq"]
    payload: bytes
