"""Synthetic local throughput comparison; not a distributed-service benchmark."""
import argparse
import concurrent.futures
import json
import os
import platform
import sqlite3
import tempfile
import time
from relay.store import Store


def worker(path):
    store = Store(path)
    count = 0
    try:
        while (job := store.claim(60)) is not None:
            store.complete(job['id'], job['token'], sum(json.loads(job['payload'])['numbers']))
            count += 1
    finally:
        store.close()
    return count


def measure(count, workers):
    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, 'jobs.db')
        store = Store(path)
        ids = [store.submit(str(i), {'numbers': [i, 1, 2]}) for i in range(count)]
        start = time.perf_counter()
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            completed = sum(pool.map(worker, [path] * workers))
        elapsed = time.perf_counter() - start
        assert completed == count
        assert store.metrics() == {'succeeded': count}
        for i, job_id in enumerate(ids):
            assert json.loads(store.get(job_id)['result']) == i + 3
            assert len(store.events(job_id)) == 3
        store.close()
        return {'workers': workers, 'jobs': count, 'seconds': round(elapsed, 6),
                'jobs_per_second': round(count / elapsed, 2), 'verified_results': count}


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--jobs', type=int, default=500)
    args = parser.parse_args()
    if not 1 <= args.jobs <= 100000:
        parser.error('--jobs must be in 1..100000')
    print(json.dumps({'python': platform.python_version(), 'sqlite': sqlite3.sqlite_version,
                      'platform': platform.platform(), 'cpu_count': os.cpu_count(),
                      'results': [measure(args.jobs, n) for n in (1, 4)]}, indent=2))
