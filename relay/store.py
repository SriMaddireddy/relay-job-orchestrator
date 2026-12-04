"""SQLite queue with transactional claims and fenced, expiring leases."""
import json
import math
import sqlite3
import time
import uuid
from contextlib import contextmanager


class Conflict(ValueError):
    """An idempotency key was reused for different work."""


class LeaseLost(RuntimeError):
    """A worker no longer owns a live lease."""


class Store:
    def __init__(self, path, clock=time.time):
        self.clock = clock
        self.db = sqlite3.connect(path, timeout=10, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY, key TEXT UNIQUE NOT NULL,
                payload TEXT NOT NULL, max_attempts INTEGER NOT NULL,
                state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                available REAL NOT NULL, token TEXT, expires REAL,
                result TEXT, error TEXT);
            CREATE INDEX IF NOT EXISTS ready ON jobs(state, available);
            CREATE TABLE IF NOT EXISTS events (
                seq INTEGER PRIMARY KEY, job_id TEXT NOT NULL,
                kind TEXT NOT NULL, at REAL NOT NULL, attempt INTEGER NOT NULL);
        ''')

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        self.db.execute('BEGIN IMMEDIATE')
        try:
            yield
            self.db.execute('COMMIT')
        except BaseException:
            self.db.execute('ROLLBACK')
            raise

    def event(self, job_id, kind, now, attempt):
        self.db.execute('INSERT INTO events(job_id,kind,at,attempt) VALUES(?,?,?,?)',
                        (job_id, kind, now, attempt))

    @staticmethod
    def positive(value):
        if isinstance(value, bool) or not isinstance(value, (float, int)) or not math.isfinite(value) or value <= 0:
            raise ValueError('duration must be finite and positive')

    def submit(self, key, payload, max_attempts=3):
        if not isinstance(key, str) or not key or len(key) > 200:
            raise ValueError('key must contain 1..200 characters')
        if type(max_attempts) is not int or not 1 <= max_attempts <= 100:
            raise ValueError('max_attempts must be an integer in 1..100')
        encoded = json.dumps(payload, sort_keys=True, separators=(',', ':'), allow_nan=False)
        if len(encoded.encode()) > 65536:
            raise ValueError('payload exceeds 64 KiB')
        with self.transaction():
            old = self.db.execute('SELECT * FROM jobs WHERE key=?', (key,)).fetchone()
            if old:
                if old['payload'] != encoded or old['max_attempts'] != max_attempts:
                    raise Conflict('key already identifies different work')
                return old['id']
            job_id, now = uuid.uuid4().hex, self.clock()
            self.db.execute('INSERT INTO jobs(id,key,payload,max_attempts,state,available) VALUES(?,?,?,?,?,?)',
                            (job_id, key, encoded, max_attempts, 'queued', now))
            self.event(job_id, 'submitted', now, 0)
            return job_id

    def claim(self, lease_seconds=30):
        self.positive(lease_seconds)
        with self.transaction():
            now = self.clock()
            expired = self.db.execute("SELECT * FROM jobs WHERE state='running' AND expires<=?", (now,)).fetchall()
            for job in expired:
                state = 'dead' if job['attempts'] >= job['max_attempts'] else 'queued'
                self.db.execute('UPDATE jobs SET state=?,token=NULL,expires=NULL,available=?,error=? WHERE id=?',
                                (state, now, 'lease expired', job['id']))
                self.event(job['id'], 'exhausted' if state == 'dead' else 'lease_expired', now, job['attempts'])
            job = self.db.execute("SELECT * FROM jobs WHERE state='queued' AND available<=? ORDER BY available,id LIMIT 1", (now,)).fetchone()
            if job is None:
                return None
            token = uuid.uuid4().hex
            self.db.execute("UPDATE jobs SET state='running',attempts=attempts+1,token=?,expires=? WHERE id=?",
                            (token, now + lease_seconds, job['id']))
            self.event(job['id'], 'claimed', now, job['attempts'] + 1)
            return self.get(job['id'])

    def owned(self, job_id, token, now):
        job = self.db.execute("SELECT * FROM jobs WHERE id=? AND state='running' AND token=? AND expires>?",
                              (job_id, token, now)).fetchone()
        if job is None:
            raise LeaseLost('lease expired or ownership changed')
        return job

    def heartbeat(self, job_id, token, lease_seconds=30):
        self.positive(lease_seconds)
        with self.transaction():
            now = self.clock()
            self.owned(job_id, token, now)
            self.db.execute('UPDATE jobs SET expires=? WHERE id=?', (now + lease_seconds, job_id))

    def complete(self, job_id, token, result):
        encoded = json.dumps(result, allow_nan=False)
        if len(encoded.encode()) > 65536:
            raise ValueError('result exceeds 64 KiB')
        with self.transaction():
            now = self.clock()
            job = self.owned(job_id, token, now)
            self.db.execute("UPDATE jobs SET state='succeeded',result=?,token=NULL,expires=NULL,error=NULL WHERE id=?", (encoded, job_id))
            self.event(job_id, 'succeeded', now, job['attempts'])

    def fail(self, job_id, token, error, base_delay=1):
        self.positive(base_delay)
        with self.transaction():
            now = self.clock()
            job = self.owned(job_id, token, now)
            state = 'dead' if job['attempts'] >= job['max_attempts'] else 'queued'
            delay = min(base_delay * 2 ** (job['attempts'] - 1), 3600)
            self.db.execute('UPDATE jobs SET state=?,available=?,error=?,token=NULL,expires=NULL WHERE id=?',
                            (state, now + delay, str(error)[:2000], job_id))
            self.event(job_id, 'exhausted' if state == 'dead' else 'retry_scheduled', now, job['attempts'])

    def get(self, job_id):
        row = self.db.execute('SELECT * FROM jobs WHERE id=?', (job_id,)).fetchone()
        return dict(row) if row else None

    def metrics(self):
        return dict(self.db.execute('SELECT state,COUNT(*) FROM jobs GROUP BY state').fetchall())

    def events(self, job_id):
        return [dict(row) for row in self.db.execute('SELECT * FROM events WHERE job_id=? ORDER BY seq', (job_id,))]

    def compact_events(self, keep_terminal=3):
        """Bound terminal event histories without deleting idempotency records.

        Active job histories are preserved. The last N terminal events survive;
        this is logical compaction, not a promise to shrink the database file.
        """
        if type(keep_terminal) is not int or keep_terminal < 1:
            raise ValueError('keep_terminal must be a positive integer')
        with self.transaction():
            cursor = self.db.execute('''
                DELETE FROM events WHERE seq IN (
                    SELECT seq FROM (
                        SELECT e.seq, ROW_NUMBER() OVER (
                            PARTITION BY e.job_id ORDER BY e.seq DESC) AS rank
                        FROM events e JOIN jobs j ON j.id=e.job_id
                        WHERE j.state IN ('succeeded','dead')
                    ) WHERE rank > ?
                )''', (keep_terminal,))
            return cursor.rowcount
