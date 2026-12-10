import tempfile
import unittest
from pathlib import Path

from demo import main
from releases import Conflict, Releases


class ReleaseTests(unittest.TestCase):
    def test_real_http_rollout(self):
        main()

    def test_requirements_and_verdict_persist(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'reviews.sqlite'
            broker = Releases(path)
            old = broker.admit('old', [1, 2])
            broker.change(0, ['range', 'sequence'])
            new = broker.admit('new', [1, 2])
            self.assertEqual(broker.review('new', 'range', new['generation'], True)['stage'], 'pending')
            reopened = Releases(path)
            self.assertEqual(reopened.review('old', 'range', old['generation'], True)['stage'], 'released')
            self.assertEqual(reopened.review('new', 'sequence', 1, True)['stage'], 'released')
            self.assertEqual(reopened.review('new', 'sequence', 1, True), reopened.inspect('new'))
            with self.assertRaises(Conflict):
                reopened.review('new', 'sequence', 1, False)
            with self.assertRaises(Conflict):
                reopened.admit('new', [1])
            self.assertEqual(reopened.inspect('new')['stage'], 'released')
