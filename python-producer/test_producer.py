"""Unit-тести для Python-виробника задач."""

import json
import unittest
from unittest.mock import patch

import producer


class FakeResponse:
    """Проста заглушка HTTP-відповіді для тестів без реального сервера."""

    def __init__(self, status: int):
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class ProducerTests(unittest.TestCase):
    """Набір тестів, що перевіряє формування payload та enqueue-логіку."""

    def test_build_task_payload_range(self):
        """Тривалість має лишатися в межах 8..14 секунд."""
        payload = producer.build_task_payload(7, 8, 14)
        self.assertEqual(payload["id"], "task-7")
        self.assertGreaterEqual(payload["duration_seconds"], 8)
        self.assertLessEqual(payload["duration_seconds"], 14)

    @patch("urllib.request.urlopen")
    def test_enqueue_task_success(self, mocked_urlopen):
        """Успішна відповідь 202 повинна позначати enqueue як успішний."""
        mocked_urlopen.return_value = FakeResponse(202)
        ok, task_id = producer.enqueue_task("http://localhost:8080", {"id": "task-1", "duration_seconds": 8})
        self.assertTrue(ok)
        self.assertEqual(task_id, "task-1")

    @patch("urllib.request.urlopen")
    def test_produce_tasks_collects_stats(self, mocked_urlopen):
        """Статистика має правильно рахувати кількість accepted/rejected задач."""
        mocked_urlopen.side_effect = [FakeResponse(202), FakeResponse(202), FakeResponse(500), FakeResponse(202)]
        cfg = producer.ProducerConfig(total_tasks=4, producer_threads=2, seed=1)
        stats = producer.produce_tasks(cfg)
        self.assertEqual(stats["accepted"], 3)
        self.assertEqual(stats["rejected"], 1)
        self.assertEqual(len(stats["accepted_ids"]) + len(stats["rejected_ids"]), 4)

    def test_output_is_json_serializable(self):
        """Повернена статистика має коректно серіалізуватися у JSON для логування."""
        cfg = producer.ProducerConfig(total_tasks=0, producer_threads=1, seed=1)
        stats = producer.produce_tasks(cfg)
        dumped = json.dumps(stats)
        self.assertIsInstance(dumped, str)


if __name__ == "__main__":
    unittest.main()
