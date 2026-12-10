import os


bind = os.environ.get("NODA_BIND", "127.0.0.1:5000")
# Keep one web worker on a 2 GB VPS. Heavy work is isolated by
# background_jobs.py rather than consuming the request worker's heap.
workers = max(1, int(os.environ.get("NODA_WEB_WORKERS", "1")))
worker_class = "geventwebsocket.gunicorn.workers.GeventWebSocketWorker"
worker_connections = max(50, int(os.environ.get("NODA_WORKER_CONNECTIONS", "500")))
timeout = max(30, int(os.environ.get("NODA_HTTP_TIMEOUT", "60")))
graceful_timeout = max(15, int(os.environ.get("NODA_GRACEFUL_TIMEOUT", "30")))
keepalive = max(1, int(os.environ.get("NODA_KEEPALIVE", "2")))
# Periodic recycling limits damage from native-library leaks and fragmentation.
max_requests = max(100, int(os.environ.get("NODA_MAX_REQUESTS", "2000")))
max_requests_jitter = max(0, int(os.environ.get("NODA_MAX_REQUESTS_JITTER", "200")))
worker_tmp_dir = os.environ.get("NODA_WORKER_TMP_DIR", "/dev/shm")
preload_app = False
