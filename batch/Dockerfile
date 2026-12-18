# PublicQuery batch image — the full-lake person-safe re-mask job. linux/amd64 (CF Containers).
# Build context is the public-query dir (see wrangler.jsonc image_build_context: "..").
FROM --platform=linux/amd64 python:3.13-slim

WORKDIR /app
RUN pip install --no-cache-dir duckdb==1.5.4 pyarrow pyiceberg requests

# The CF container runtime ships no /dev/shm, so Python multiprocessing's POSIX semaphores
# (SemLock -> sem_open under /dev/shm) fail with ENOENT and Pool() can't start. Create it so the
# parallel mask can use it. If the runtime still blocks it, remask_lake.py degrades to serial.
RUN mkdir -p /dev/shm && chmod 1777 /dev/shm

# the ONE mask definition + the parallel engine + the full-lake job + the suppression list
COPY server/store.py               /app/server/store.py
COPY data/suppressions.json        /app/data/suppressions.json
COPY ingest/mask_at_write_parallel.py /app/ingest/mask_at_write_parallel.py
COPY ingest/remask_lake.py         /app/ingest/remask_lake.py

# store.py resolves its data dir from PQ_DATA_DIR (suppressions.json is the only file the mask
# path needs; cmap/pmap/geo joins are disabled in the re-mask).
ENV PQ_DATA_DIR=/app/data
# standard-4 = 4 vCPU; the Worker overrides this via env, but keep the image default saturating.
ENV MASK_WORKERS=4

# Run to completion, then exit (batch model). REMASK_ARGS is passed as an env var by the Worker
# (e.g. "--rebuild"). httpfs is downloaded at runtime (container has internet).
CMD ["sh", "-c", "python ingest/remask_lake.py $REMASK_ARGS"]
