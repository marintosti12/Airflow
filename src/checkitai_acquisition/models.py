from __future__ import annotations
from dataclasses import dataclass, asdict
from typing import Any, Dict, Optional


@dataclass
class Post:
    id: str
    source: str
    url: str
    source_domain: str
    published_at: Optional[str]
    title: str
    text: str
    image_url: str
    image_path: Optional[str] = None
    language: Optional[str] = None
    label: Optional[str] = None
    metadata: Dict[str, Any] = None

    def to_dict(self) -> Dict[str, Any]:
        d = asdict(self)
        if d["metadata"] is None:
            d["metadata"] = {}
        return d
