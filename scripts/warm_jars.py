"""Download and verify every pinned jar into the Ivy cache.

CI runs this once in the ``warm-jars`` job, before the test matrix starts, so
the matrix jobs restore a verified cache instead of each asking Maven Central
for the same jars. Each jar goes through the same download path as a real
run: retries on HTTP 429 and 5xx, a private temp file, and a SHA-256 check
against the pin in ``src/qa_core_recon/spark.py``.

Every supported PySpark line is warmed (3.5 for Glue 5.0, 4.1 for Glue 6.0),
so one cache serves the jobs on either line. Exit code 0 means every jar is
in the cache and matches its pin.
"""

import sys

from qa_core_recon.spark import (
    SPARK_LINES,
    SessionStartError,
    ivy_cache_dir,
    resolve_verified_jars,
)


def main() -> int:
    cache = ivy_cache_dir()
    try:
        paths = tuple(
            path
            for line in SPARK_LINES.values()
            for path in resolve_verified_jars(cache, iceberg=True, s3=True, delta=True, line=line)
        )
    except SessionStartError as exc:
        print(f"warm-jars: {exc}", file=sys.stderr)
        return 1
    for path in paths:
        print(f"verified {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
