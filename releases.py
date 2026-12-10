"""Freeze independent calibration reviews with each artifact admission."""

import json
import re
import sqlite3
from contextlib import closing, contextmanager

REVIEWERS = ('range', 'sequence')


class Conflict(ValueError):
    pass


class Releases:
    def __init__(self, path):
        self.path = path
        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('requires SQLite WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS rules(
                    id INTEGER PRIMARY KEY CHECK (id=1), generation INTEGER, required TEXT
                );
                INSERT OR IGNORE INTO rules VALUES (1,0,'["range"]');
                CREATE TABLE IF NOT EXISTS artifacts(
                    id TEXT PRIMARY KEY, data TEXT, generation INTEGER, required TEXT
                );
                CREATE TABLE IF NOT EXISTS reviews(
                    artifact TEXT, reviewer TEXT, accepted INTEGER, PRIMARY KEY (artifact, reviewer)
                );
            ''')

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute('PRAGMA synchronous=FULL')
        return db

    @contextmanager
    def transaction(self, write=False):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @staticmethod
    def policy_row(db):
        return db.execute('SELECT generation, required FROM rules').fetchone()

    def change(self, generation, required):
        if (type(generation) is not int or not isinstance(required, list) or not required
                or any(item not in REVIEWERS for item in required) or len(set(required)) != len(required)):
            raise ValueError('invalid reviewer policy')
        with self.transaction(write=True) as db:
            old, _ = self.policy_row(db)
            if old != generation:
                raise Conflict('stale reviewer policy')
            db.execute('UPDATE rules SET generation=?, required=?', (old + 1, json.dumps(sorted(required))))
            return {'generation': old + 1, 'required': sorted(required)}

    @staticmethod
    def artifact(db, name):
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,40}', name):
            raise ValueError('invalid artifact identifier')
        row = db.execute('SELECT data, generation, required FROM artifacts WHERE id=?', (name,)).fetchone()
        if not row:
            raise KeyError(name)
        data, generation, required = row
        return {'samples': json.loads(data), 'generation': generation, 'required': json.loads(required)}

    def admit(self, name, samples):
        if not isinstance(samples, list) or not 1 <= len(samples) <= 64 or any(
                type(n) is not int or not -32768 <= n <= 32767 for n in samples):
            raise ValueError('expected 1–64 signed integer calibration points')
        with self.transaction(write=True) as db:
            try:
                current = self.artifact(db, name)
            except KeyError:
                generation, required = self.policy_row(db)
                db.execute('INSERT INTO artifacts VALUES (?,?,?,?)', (name, json.dumps(samples), generation, required))
                return self.artifact(db, name)
            if current['samples'] != samples:
                raise Conflict('different sample payload on replay')
            return current

    def admit_batch_frozen(self, entries):
        """Admit many artifacts under one shared current policy generation.

        Used by handoff reception: every transferred artifact is frozen with
        the receiving lab's single current rule set and starts with no local
        verdicts.  ``entries`` is a list of ``(name, samples)``.  An id that
        already exists is a :class:`Conflict` even when the samples match; the
        whole batch commits atomically.
        """
        with self.transaction(write=True) as db:
            generation, required = self.policy_row(db)
            for name, samples in entries:
                if not re.fullmatch(r'[A-Za-z0-9_-]{1,40}', name):
                    raise ValueError('invalid artifact identifier')
                if (not isinstance(samples, list) or not 1 <= len(samples) <= 64
                        or any(type(n) is not int or not -32768 <= n <= 32767
                               for n in samples)):
                    raise ValueError('expected 1–64 signed integer calibration points')
                exists = db.execute(
                    'SELECT 1 FROM artifacts WHERE id=?', (name,)).fetchone()
                if exists is not None:
                    raise Conflict(f'artifact {name} is already admitted')
                db.execute('INSERT INTO artifacts VALUES (?,?,?,?)',
                           (name, json.dumps(samples), generation, required))
            return {'generation': generation, 'required': json.loads(required)}

    @staticmethod
    def outcome(db, name, target):
        scores = {key: bool(value) for key, value in db.execute(
            'SELECT reviewer,accepted FROM reviews WHERE artifact=?', (name,))}
        if not all(scores.values()):
            stage = 'rejected'
        elif all(key in scores for key in target['required']):
            stage = 'released'
        else:
            stage = 'pending'
        return {**target, 'stage': stage, 'reviews': scores}

    def inspect(self, name):
        with self.transaction() as db:
            return self.outcome(db, name, self.artifact(db, name))

    def review(self, name, reviewer, generation, accepted):
        if type(generation) is not int or type(accepted) is not bool:
            raise ValueError('invalid review receipt')
        with self.transaction(write=True) as db:
            target = self.artifact(db, name)
            if target['generation'] != generation or reviewer not in target['required']:
                raise Conflict('reviewer or generation differs from admission policy')
            result = self.outcome(db, name, target)['reviews']
            if reviewer in result and result[reviewer] != accepted:
                raise Conflict('review conflicts with stored verdict')
            db.execute('INSERT OR IGNORE INTO reviews VALUES (?,?,?)', (name, reviewer, accepted))
            return self.outcome(db, name, target)
