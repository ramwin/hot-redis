from __future__ import annotations

import asyncio
import logging
import os
import signal
from asyncio import Task
from typing import Generic, TypeVar, Union, Optional, Any

logger = logging.getLogger(__name__)

T = TypeVar("T")

# 兼容单机 & 集群（aioredis 2.x 统一接口）
try:
    from aioredis import Redis
except ImportError:  # pragma: no cover
    Redis = None

RedisClient = Union["Redis[Any]", "aioredis.Redis"]  # type: ignore


class AsyncRedisWorker(Generic[T]):
    """
    异步泛型 Redis 列表消费器（第三方库版）
    1. redis_client 外部创建并传入（aioredis.Redis 或集群）
    2. 不配置日志
    3. 异常立即抛，已启动任务全部完成后退出
    4. 全程 debug 日志：任务内容、协程 ID、结果/异常
    """

    def __init__(
        self,
        redis_client: RedisClient,
        queue_key: str,
        max_concurrency: int = 10,
    ) -> None:
        self.redis_client = redis_client
        self.queue_key = queue_key
        self.max_concurrency = max_concurrency

        self._sem = asyncio.Semaphore(max_concurrency)
        self._running_tasks: set[asyncio.Task[None]] = set()
        self._shutdown = False

    # ---------- 子类必须实现 ----------
    def parse_task(self, raw: str) -> T:
        raise NotImplementedError

    async def process_task(self, item: T) -> None:
        raise NotImplementedError

    # ---------- 公共入口 ----------
    async def run(self) -> None:
        logger.debug("Async worker started (PID=%s)", os.getpid())
        # 主循环
        while not self._shutdown:
            if not await self._sem_acquire(timeout=1):
                continue

            # 裸调，异常直接抛
            raw = await self.redis_client.blpop(self.queue_key, timeout=1)
            if raw is None:
                self._sem.release()
                continue

            _, payload = raw
            logger.debug("Got task: %s", payload)
            task = self.parse_task(payload)

            # 创建协程并跟踪
            coro = self._worker_wrapper(task)
            asyncio_task = asyncio.create_task(coro)
            self._running_tasks.add(asyncio_task)

        logger.debug("Stop taking new tasks; waiting for running ones...")
        # 等待所有已启动任务完成（无论成功/异常）
        if self._running_tasks:
            await asyncio.gather(*self._running_tasks, return_exceptions=True)
        logger.debug("Async worker finished")

    # ---------- 内部辅助 ----------
    async def _worker_wrapper(self, item: T) -> None:
        try:
            logger.debug("[coro-%s] Start processing", id(asyncio.current_task()))
            await self.process_task(item)
            logger.debug("[coro-%s] Done", id(asyncio.current_task()))
        except Exception as e:
            logger.debug("[coro-%s] Exception: %s", id(asyncio.current_task()), e)
            raise
        finally:
            self._sem.release()

    async def _sem_acquire(self, timeout: float) -> bool:
        """带超时的信号量获取"""
        try:
            await asyncio.wait_for(self._sem.acquire(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    def shutdown(self) -> None:
        logger.debug("Shutdown requested")
        self._shutdown = True


# ----------------------------------------------------------------------
# 使用示例
# ----------------------------------------------------------------------
class ImageTaskWorker(AsyncRedisWorker[dict]):
    def parse_task(self, raw: str) -> dict:
        import json
        return json.loads(raw)

    async def process_task(self, item: dict) -> None:
        url = item["url"]
        width = item["width"]
        logger.info("[Image] %s -> width=%s", url, width)
        await asyncio.sleep(2)  # 模拟 IO
        if "bad" in url:
            raise RuntimeError(f"Bad image: {url}")
        logger.info("[Image] Completed %s", url)


# ----------------------------------------------------------------------
# 入口：外部创建 redis_client，再注入
# ----------------------------------------------------------------------
async def main() -> None:
    import aioredis

    # 单机
    redis_client = aioredis.from_url("redis://localhost:6379", decode_responses=True)

    # 集群（需要时打开）
    # redis_client = aioredis.Redis.from_url(
    #     "redis://localhost:7000", decode_responses=True
    # )

    worker = ImageTaskWorker(redis_client=redis_client, queue_key="image_tasks")
    try:
        await worker.run()
    except Exception:
        # 任何异常（含任务异常）都会直接抛到此处
        logger.exception("Worker crashed")
        raise
    finally:
        await redis_client.close()


if __name__ == "__main__":
    # 使用方自己配置日志
    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s [%(levelname)s] %(name)s | %(message)s",
    )
    asyncio.run(main())
