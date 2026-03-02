from __future__ import annotations
from dataclasses import dataclass, asdict, field
from typing import Any, Dict, Optional


@dataclass
class Post:
    id: str
    source: str
    url: str
    source_domain: str = ""
    published_at: Optional[str] = None
    title: Optional[str] = None
    text: Optional[str] = None
    image_url: Optional[str] = None
    image_path: Optional[str] = None
    language: Optional[str] = None
    label: Optional[str] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
