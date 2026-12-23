from __future__ import annotations

import datetime
import unittest
from unittest.mock import MagicMock, patch

from peewee import SqliteDatabase

from agent.job import JobModel, StepModel, delete_jobs_before, prune_old_jobs

MODELS = (JobModel, StepModel)
NOW = datetime.datetime(2026, 12, 23, 12, 0)
CUTOFF = NOW - datetime.timedelta(days=3)


class TestPruneJobs(unittest.TestCase):
    def setUp(self):
        self.db = SqliteDatabase(":memory:")
        self.db.bind(MODELS, bind_refs=False, bind_backrefs=False)
        self.db.connect()
        self.db.create_tables(MODELS)

    def tearDown(self):
        self.db.drop_tables(MODELS)
        self.db.close()

    def add_job(self, days_ago, status="Success"):
        enqueue = NOW - datetime.timedelta(days=days_ago)
        record = JobModel.create(name="Run Remote Builder", status=status, enqueue=enqueue)
        StepModel.create(name="Build Image", job=record, status=status, start=enqueue)
        return record.id

    def remaining(self):
        return [row.id for row in JobModel.select().order_by(JobModel.id)]

    def test_deletes_old_finished_jobs_with_their_steps(self):
        old_success = self.add_job(10)
        old_failure = self.add_job(9, "Failure")
        old_running = self.add_job(8, "Running")
        new = self.add_job(1)
        newest = self.add_job(0)

        delete_jobs_before(CUTOFF, batch_size=2)

        self.assertEqual(self.remaining(), [old_running, new, newest])
        self.assertFalse(StepModel.select().where(StepModel.job.in_([old_success, old_failure])).exists())

    def test_keeps_the_newest_job_so_its_id_is_not_reused(self):
        self.add_job(10)
        newest = self.add_job(9)

        delete_jobs_before(CUTOFF)

        self.assertEqual(self.remaining(), [newest])

    def test_does_nothing_without_job_retention_days(self):
        self.add_job(10)
        self.add_job(9)
        redis = MagicMock()

        with patch("agent.job._configured_job_retention_days", return_value=0), patch(
            "agent.job.connection", return_value=redis
        ):
            prune_old_jobs()

        self.assertEqual(len(self.remaining()), 2)
        redis.set.assert_not_called()

    def test_prunes_once_an_hour(self):
        self.add_job(10)
        self.add_job(9)
        redis = MagicMock()
        redis.set.return_value = None  # Another worker pruned within the hour

        with patch("agent.job._configured_job_retention_days", return_value=3), patch(
            "agent.job.connection", return_value=redis
        ):
            prune_old_jobs()

        self.assertEqual(len(self.remaining()), 2)
