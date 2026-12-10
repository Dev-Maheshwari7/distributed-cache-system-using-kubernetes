"""Keep serving transfer traffic during Kubernetes graceful termination."""
import os
import time
from urllib.error import URLError
from urllib.request import urlopen

url = "http://router:8000/internal/drained/" + os.environ["CACHE_NODE_ID"]
while True:
    try:
        with urlopen(url, timeout=3) as response:
            if response.status == 200:
                break
    except (URLError, TimeoutError):
        pass
    time.sleep(1)
