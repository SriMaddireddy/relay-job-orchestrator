import concurrent.futures
import json
import os
import subprocess
import sys
import tempfile
import unittest
from relay.store import Store, Conflict, LeaseLost


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, 'jobs.db')
        self.now = 100.0
        self.store = Store(self.path, clock=lambda: self.now)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_idempotency_and_conflict(self):
        job = self.store.submit('k', {'a': 1, 'b': 2})
        self.assertEqual(job, self.store.submit('k', {'b': 2, 'a': 1}))
        for payload, attempts in [({'a': 2}, 3), ({'a': 1, 'b': 2}, 4)]:
            with self.assertRaises(Conflict):
                self.store.submit('k', payload, attempts)
        self.assertEqual(len(self.store.events(job)), 1)

    def test_success_and_duplicate_completion(self):
        job_id = self.store.submit('k', {})
        job = self.store.claim()
        self.store.complete(job_id, job['token'], {'ok': True})
        self.assertIsNone(self.store.claim())
        self.assertEqual(self.store.metrics(), {'succeeded': 1})
        with self.assertRaises(LeaseLost):
            self.store.complete(job_id, job['token'], 2)

    def test_backoff_and_dead_letter(self):
        job_id = self.store.submit('k', {}, 3)
        for attempt, delay in [(1, 1), (2, 2), (3, 4)]:
            job = self.store.claim()
            self.assertEqual(job['attempts'], attempt)
            self.store.fail(job_id, job['token'], 'bad')
            self.assertIsNone(self.store.claim())
            self.now += delay
        self.assertEqual(self.store.get(job_id)['state'], 'dead')
        self.assertEqual([e['kind'] for e in self.store.events(job_id)],
                         ['submitted', 'claimed', 'retry_scheduled', 'claimed', 'retry_scheduled', 'claimed', 'exhausted'])

    def test_expired_worker_cannot_complete_fail_or_heartbeat(self):
        job_id = self.store.submit('k', {})
        old = self.store.claim(5)
        self.now += 5
        for operation in [lambda: self.store.complete(job_id, old['token'], 1),
                          lambda: self.store.fail(job_id, old['token'], 'bad'),
                          lambda: self.store.heartbeat(job_id, old['token'])]:
            with self.assertRaises(LeaseLost):
                operation()
        replacement = self.store.claim()
        self.assertNotEqual(old['token'], replacement['token'])
        with self.assertRaises(LeaseLost):
            self.store.complete(job_id, old['token'], 1)
        self.store.complete(job_id, replacement['token'], 2)

    def test_heartbeat_extends_lease(self):
        self.store.submit('k', {})
        job = self.store.claim(5)
        self.now += 4
        self.store.heartbeat(job['id'], job['token'], 10)
        self.now += 2
        self.assertIsNone(self.store.claim())
        self.store.complete(job['id'], job['token'], 1)

    def test_crash_reopen_and_exhaustion(self):
        job_id = self.store.submit('k', {}, 1)
        self.store.claim(1)
        self.store.close()
        self.now += 1
        self.store = Store(self.path, clock=lambda: self.now)
        self.assertIsNone(self.store.claim())
        self.assertEqual(self.store.get(job_id)['state'], 'dead')
        self.assertEqual(self.store.events(job_id)[-1]['kind'], 'exhausted')

    def test_transaction_rolls_back_when_event_write_fails(self):
        self.store.db.execute("CREATE TRIGGER reject_event BEFORE INSERT ON events BEGIN SELECT RAISE(ABORT,'injected'); END")
        with self.assertRaises(Exception):
            self.store.submit('rollback', {})
        self.assertEqual(self.store.metrics(), {})

    def test_claim_event_failure_rolls_back_ownership(self):
        job_id = self.store.submit('k', {})
        self.store.db.execute("CREATE TRIGGER reject_claim BEFORE INSERT ON events WHEN NEW.kind='claimed' BEGIN SELECT RAISE(ABORT,'injected'); END")
        with self.assertRaises(Exception):
            self.store.claim()
        job = self.store.get(job_id)
        self.assertEqual(job['state'], 'queued')
        self.assertEqual(job['attempts'], 0)
        self.assertIsNone(job['token'])

    def test_reopen_recovers_work_and_preserves_idempotency(self):
        job_id = self.store.submit('k', {}, 2)
        old = self.store.claim(1)
        self.store.close()
        self.now += 1
        self.store = Store(self.path, clock=lambda: self.now)
        self.assertEqual(self.store.submit('k', {}, 2), job_id)
        job = self.store.claim()
        self.assertEqual(job['attempts'], 2)
        self.assertNotEqual(job['token'], old['token'])
        self.store.complete(job_id, job['token'], 42)
        self.assertEqual(json.loads(self.store.get(job_id)['result']), 42)

    def test_invalid_result_leaves_lease_available_for_failure(self):
        job_id = self.store.submit('k', {})
        job = self.store.claim()
        with self.assertRaises(ValueError):
            self.store.complete(job_id, job['token'], float('inf'))
        self.assertEqual(self.store.get(job_id)['state'], 'running')
        self.store.fail(job_id, job['token'], 'invalid result')
        self.assertEqual(self.store.get(job_id)['state'], 'queued')

    def test_validation(self):
        for attempts in [0, True, 101, 1.5]:
            with self.assertRaises(ValueError):
                self.store.submit('k', {}, attempts)
        for duration in [0, -1, float('nan'), float('inf'), True]:
            with self.assertRaises(ValueError):
                self.store.claim(duration)
        with self.assertRaises(ValueError):
            self.store.submit('k', {'v': float('nan')})
        with self.assertRaises(ValueError):
            self.store.submit('k', 'x' * 65537)

    def test_parallel_connections_never_claim_same_job(self):
        expected = {self.store.submit(str(i), {}) for i in range(80)}
        def worker(_):
            store = Store(self.path)
            claimed = []
            try:
                while (job := store.claim()) is not None:
                    claimed.append(job['id'])
                    store.complete(job['id'], job['token'], 1)
            finally:
                store.close()
            return claimed
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            actual = sum(pool.map(worker, range(8)), [])
        self.assertEqual(len(actual), len(expected))
        self.assertEqual(set(actual), expected)

    def test_parallel_idempotent_submission(self):
        def submit(_):
            store = Store(self.path)
            try:
                return store.submit('same', {'numbers': [1, 2]})
            finally:
                store.close()
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            ids = list(pool.map(submit, range(20)))
        self.assertEqual(len(set(ids)), 1)
        self.assertEqual(self.store.metrics(), {'queued': 1})

    def test_cli_across_processes(self):
        def run(*args):
            return subprocess.check_output([sys.executable, '-m', 'relay', '--db', self.path, *args], text=True).strip()
        job_id = run('submit', 'demo', '{"numbers":[2,3,5]}')
        self.assertEqual(run('submit', 'demo', '{"numbers":[2,3,5]}'), job_id)
        self.assertEqual(json.loads(run('drain')), {'succeeded': 1})
        record = json.loads(run('show', job_id))
        self.assertEqual(json.loads(record['job']['result']), 10)
        self.assertEqual([e['kind'] for e in record['events']], ['submitted', 'claimed', 'succeeded'])


if __name__ == '__main__':
    unittest.main()
