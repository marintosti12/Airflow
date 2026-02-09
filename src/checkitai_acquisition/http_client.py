from __future__ import annotations
import logging
import time
from dataclasses import dataclass
from typing import Optional

import requests

logger = logging.getLogger("checkitai")


@dataclass
class HTTPClient:
    timeout_s: int = 15
    max_retries: int = 3
    user_agent: str = "CheckItAI-Collector/1.0"

    def __post_init__(self):
        self.sess = requests.Session()
        self.sess.headers.update({"User-Agent": self.user_agent})

    def get(self, url: str, stream: bool = False) -> Optional[requests.Response]:
        last_err = None
        for attempt in range(1, self.max_retries + 1):
            try:
                r = self.sess.get(url, timeout=self.timeout_s, stream=stream, allow_redirects=True)
                if r.status_code >= 400:
                    raise requests.HTTPError(f"HTTP {r.status_code} for {url}")
                return r
            except Exception as e:
                last_err = e
                logger.debug("GET fail %s/%s url=%s err=%s", attempt, self.max_retries, url, e)
                time.sleep(0.7 * attempt)
        logger.warning("GET abandoned url=%s err=%s", url, last_err)
        return None
