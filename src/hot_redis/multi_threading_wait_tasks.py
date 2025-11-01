#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# Xiang Wang <ramwin@qq.com>


from __future__ import annotations


import logging
import os
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor, Future
from threading import Semaphore, Event
from typing import Generic, TypeVar, Union

import redis
from redis import Redis
from rediscluster import RedisCluster  # type: ignore

T = TypeVar("T")


RedisClient = Union[Redis, RedisCluster]  # 兼容单机和集群


class RedisWorker(Generic[T]):
    """
    泛型 Redis 任务消费者
    外部负责创建 redis_client（Redis 或 RedisCluster），
    本类只负责消费 + 线程池调度 + 异常策略
    """

    def __init__(
        self,
        redis_client: RedisClient,
        queue_key: str,
        max_workers: int = 10,
    ):
        self.redis_client = redis_client
        self.queue_key = queue_key
        self.max_workers = max_workers

        self._sem = Semaphore(max_workers)
        self._fail_event = Event()
        self._shutdown = False
        self._futures: set[Future[None]] = set()

        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    # ------------------ 子类必须实现 ------------------
    def parse_task(self, raw: str) -> T:
        raise NotImplementedError

    def process_task(self, item: T) -> None:
        raise NotImplementedError

    # ------------------ 公共入口 ------------------
    def run(self) -> None:
        exit_code = 0
        logging.info("Worker started (PID=%s)", os.getpid())
        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            while not (self._shutdown or self._fail_event.is_set()):
                if not self._sem.acquire(timeout=1):
                    continue
                try:
                    result = self.redis_client.blpop(self.queue_key, timeout=5)
                    if not result:
                        self._sem.release()
                        continue
                    _, raw = result
                    task = self.parse_task(raw)
                    fut = pool.submit(self._worker_wrapper, task)
                    self._futures.add(fut)
                except Exception as e:
                    logging.error("Error while getting task: %s", e)
                    self._sem.release()

                # 非阻塞扫完成态 Future
                done = {ff for ff in self._futures if ff.done()}
                for ff in done:
                    exc = ff.exception()
                    if exc:
                        logging.error("Task failed: %s", exc)
                        self._fail_event.set()
                    self._futures.remove(ff)

            # --------- 退出阶段 ---------
            if self._fail_event.is_set():
                logging.warning("Failure detected; stop taking new tasks")
                exit_code = 1
            else:
                logging.info("No more tasks; waiting for running ones...")
            pool.shutdown(wait=True)

        logging.info("All running tasks finished. Exit %d", exit_code)
        sys.exit(exit_code)

    # ------------------ 内部辅助 ------------------
    def _worker_wrapper(self, item: T) -> None:
        try:
            self.process_task(item)
        finally:
            self._sem.release()

    def _signal_handler(self, sig, frame) -> None:
        logging.info("Received shutdown signal")
        self._shutdown = True


# ----------------------------------------------------------------------
# 使用示例：两种场景
# ----------------------------------------------------------------------
class ImageTaskWorker(RedisWorker[dict]):
    def parse_task(self, raw: str) -> dict:
        import json
        return json.loads(raw)

    def process_task(self, item: dict) -> None:
        url = item["url"]
        width = item["width"]
        logging.info("[Image] %s -> width=%s", url, width)
        time.sleep(2)
        if "bad" in url:
            raise RuntimeError(f"Bad image: {url}")


class EmailTaskWorker(RedisWorker[str]):
    def parse_task(self, raw: str) -> str:
        return raw.strip()

    def process_task(self, item: str) -> None:
        logging.info("[Email] Sending to %s", item)
        time.sleep(1)
        if "spam" in item:
            raise RuntimeError(f"Spam email: {item}")


# ----------------------------------------------------------------------
# 入口：外部创建 redis_client，再注入
# ----------------------------------------------------------------------
if __name__ == "__main__":
    # 1. 单机 Redis
    redis_client: RedisClient = Redis(host="localhost", port=6379, decode_responses=True)

    # 2. 集群 Redis（需要时打开）
    # from rediscluster import RedisCluster
    # redis_client = RedisCluster(startup_nodes=[{"host": "127.0.0.1", "port": 7000}])

    worker = ImageTaskWorker(redis_client=redis_client, queue_key="image_tasks")
    worker.run()
