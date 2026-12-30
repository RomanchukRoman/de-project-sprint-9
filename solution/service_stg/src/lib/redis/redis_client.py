import json
import time
from typing import Any, Dict, Optional

import redis


class RedisClient:
    def __init__(self, host: str, port: int, password: str, cert_path: str) -> None:
        self._client = redis.StrictRedis(
            host=host,
            port=port,
            password=password,
            ssl=True,
            ssl_ca_certs=cert_path,
            socket_connect_timeout=15,
            socket_timeout=15,
        )

    def get(self, key: str) -> Optional[Dict[str, Any]]:
        last_error = None
        raw = None
        for attempt in range(3):
            try:
                raw = self._client.get(key)
                last_error = None
                break
            except redis.RedisError as err:
                last_error = err
                if attempt == 2:
                    break
                time.sleep(2)
        if last_error is not None:
            raise last_error
        if raw is None:
            return None
        if isinstance(raw, bytes):
            raw = raw.decode('utf-8')
        return json.loads(raw)
