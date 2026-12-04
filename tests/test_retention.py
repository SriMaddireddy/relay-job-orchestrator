import unittest
from tests import test_store


class RetentionTests(unittest.TestCase):
    setUp = test_store.QueueTests.setUp
    tearDown = test_store.QueueTests.tearDown

    def test_compaction_preserves_active_and_idempotency(self):
        done = self.store.submit('done', {})
        job = self.store.claim()
        self.store.complete(done, job['token'], 1)
        active = self.store.submit('active', {})
        self.store.claim()
        self.assertEqual(self.store.compact_events(1), 2)
        self.assertEqual([e['kind'] for e in self.store.events(done)], ['succeeded'])
        self.assertEqual(len(self.store.events(active)), 2)
        self.assertEqual(self.store.submit('done', {}), done)
        self.assertEqual(self.store.get(done)['result'], '1')
        self.assertEqual(self.store.compact_events(1), 0)

    def test_dead_history_and_validation(self):
        job_id = self.store.submit('dead', {}, 1)
        job = self.store.claim()
        self.store.fail(job_id, job['token'], 'failure')
        self.assertEqual(self.store.compact_events(2), 1)
        self.assertEqual([e['kind'] for e in self.store.events(job_id)], ['claimed', 'exhausted'])
        for bad in [0, -1, True, 1.5]:
            with self.assertRaises(ValueError):
                self.store.compact_events(bad)
