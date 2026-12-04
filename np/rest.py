"""소스 REST 호출 — 명세의 오류 처리(설계 D8)를 따른다."""
import json
import time
import urllib.error
import urllib.parse
import urllib.request


class ConfigError(Exception):
    """재시도해도 풀리지 않는 오류 (400·403·404) → 종료 코드 2."""


class TransientError(Exception):
    """재시도를 다 써도 풀리지 않은 일시 오류 → 종료 코드 1."""


BACKOFF = (1, 2, 4, 8, 16)
STATS = {"retries": 0}  # 실행 요약용


def get_json(url, params=None, *, sleep=time.sleep, opener=urllib.request.urlopen, timeout=30):
    if params:
        url = f"{url}?{urllib.parse.urlencode(params)}"
    last = None
    for attempt in range(len(BACKOFF) + 1):
        try:
            with opener(url, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code in (400, 403, 404):
                raise ConfigError(f"HTTP {e.code} {url}") from e
            last = e
            if e.code == 429:
                wait = float(e.headers.get("Retry-After", "1") or 1)
            elif 500 <= e.code < 600:
                wait = BACKOFF[min(attempt, len(BACKOFF) - 1)]
            else:
                raise ConfigError(f"HTTP {e.code} {url}") from e
        except (urllib.error.URLError, ConnectionError, TimeoutError) as e:
            last = e
            wait = BACKOFF[min(attempt, len(BACKOFF) - 1)]
        if attempt == len(BACKOFF):
            break
        STATS["retries"] += 1
        sleep(wait)
    raise TransientError(f"재시도 {len(BACKOFF)}회 초과: {url} ({last})")
