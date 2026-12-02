"""Reproducible process-crash, lease recovery, retry and dead-letter demo."""
import json
import os
import subprocess
import sys
import tempfile
import time
from relay.store import Store, LeaseLost


def main():
    with tempfile.TemporaryDirectory() as folder:
        path = os.path.join(folder, 'jobs.db')
        store = Store(path)
        job_id = store.submit('crash-demo', {'numbers': [2, 3, 5]})
        assert job_id == store.submit('crash-demo', {'numbers': [2, 3, 5]})
        # Exit without closing SQLite or acknowledging the claim.
        code = ('import os,sys; from relay.store import Store; '
                's=Store(sys.argv[1]); j=s.claim(0.1); '
                'print(j["token"],flush=True); os._exit(17)')
        child = subprocess.run([sys.executable, '-c', code, path], capture_output=True, text=True)
        assert child.returncode == 17, child.stderr
        stale = child.stdout.strip()
        assert store.get(job_id)['state'] == 'running'
        time.sleep(0.15)
        recovered = store.claim()
        assert recovered['id'] == job_id and recovered['attempts'] == 2
        try:
            store.complete(job_id, stale, -1)
        except LeaseLost:
            pass
        else:
            raise AssertionError('stale worker was accepted')
        store.complete(job_id, recovered['token'], 10)
        poison = store.submit('poison', {}, max_attempts=2)
        first = store.claim()
        assert first['id'] == poison
        store.fail(poison, first['token'], 'injected handler failure', base_delay=0.01)
        assert store.claim() is None
        time.sleep(0.02)
        retry = store.claim()
        store.fail(poison, retry['token'], 'injected handler failure')
        assert store.metrics() == {'dead': 1, 'succeeded': 1}
        assert json.loads(store.get(job_id)['result']) == 10
        print(json.dumps({'metrics': store.metrics(),
                          'recovery_events': [e['kind'] for e in store.events(job_id)],
                          'failure_events': [e['kind'] for e in store.events(poison)],
                          'stale_completion_rejected': True}, indent=2))
        store.close()


if __name__ == '__main__':
    main()
