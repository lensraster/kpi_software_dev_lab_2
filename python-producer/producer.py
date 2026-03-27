"""
Модуль Python-виробника задач для пулу потоків на Go.

Сценарій відповідає вимогам лабораторної:
- код додавання задач виконується окремо від коду пулу;
- задачі додаються з декількох потоків;
- використовується єдиний інтерфейс додавання задач (/enqueue).
"""

from __future__ import annotations

import argparse
import json
import random
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass


@dataclass(frozen=True)
class ProducerConfig:
    """Конфігурація генератора задач для керування навантаженням."""

    base_url: str = "http://localhost:8080"
    total_tasks: int = 18
    producer_threads: int = 3
    min_duration: int = 8
    max_duration: int = 14
    timeout_seconds: int = 5
    seed: int | None = 42


def build_task_payload(task_id: int, min_duration: int, max_duration: int) -> dict:
    """Формує JSON payload задачі з тривалістю в межах 8..14 секунд."""
    duration = random.randint(min_duration, max_duration)
    return {"id": f"task-{task_id}", "duration_seconds": duration}


def enqueue_task(base_url: str, payload: dict, timeout_seconds: int = 5) -> tuple[bool, str]:
    """Надсилає одну задачу в Go-виконавець через HTTP POST /enqueue."""
    data = json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        url=f"{base_url}/enqueue",
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            if response.status == 202:
                return True, payload["id"]
            return False, payload["id"]
    except (urllib.error.URLError, TimeoutError):
        return False, payload["id"]


def produce_tasks(config: ProducerConfig) -> dict:
    """
    Паралельно додає задачі з кількох потоків.

    Повертає статистику успішних/неуспішних enqueue для звітності.
    """
    if config.seed is not None:
        random.seed(config.seed)

    started_at = time.time()
    lock = threading.Lock()
    accepted_ids: list[str] = []
    rejected_ids: list[str] = []

    # Використовуємо pool потоків саме для багатопотокового додавання задач.
    with ThreadPoolExecutor(max_workers=config.producer_threads) as executor:
        futures = []
        for task_id in range(1, config.total_tasks + 1):
            payload = build_task_payload(task_id, config.min_duration, config.max_duration)
            futures.append(executor.submit(enqueue_task, config.base_url, payload, config.timeout_seconds))

        for future in as_completed(futures):
            success, task_id = future.result()
            with lock:
                if success:
                    accepted_ids.append(task_id)
                else:
                    rejected_ids.append(task_id)

    elapsed = time.time() - started_at
    return {
        "accepted": len(accepted_ids),
        "rejected": len(rejected_ids),
        "accepted_ids": sorted(accepted_ids),
        "rejected_ids": sorted(rejected_ids),
        "elapsed_seconds": round(elapsed, 3),
    }


def parse_args() -> ProducerConfig:
    """Читає аргументи CLI та перетворює їх у структуру конфігурації."""
    parser = argparse.ArgumentParser(description="Python producer for Go thread pool executor")
    parser.add_argument("--base-url", default="http://localhost:8080")
    parser.add_argument("--total-tasks", type=int, default=18)
    parser.add_argument("--producer-threads", type=int, default=3)
    parser.add_argument("--min-duration", type=int, default=8)
    parser.add_argument("--max-duration", type=int, default=14)
    parser.add_argument("--timeout-seconds", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    return ProducerConfig(
        base_url=args.base_url,
        total_tasks=args.total_tasks,
        producer_threads=args.producer_threads,
        min_duration=args.min_duration,
        max_duration=args.max_duration,
        timeout_seconds=args.timeout_seconds,
        seed=args.seed,
    )


def main() -> None:
    """Точка входу CLI: запускає багатопотокове додавання задач і друкує статистику."""
    config = parse_args()
    stats = produce_tasks(config)
    print(json.dumps(stats, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
