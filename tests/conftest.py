import pytest_asyncio

from aiotasks.job_log import SqliteJobLog

# The caller owns the job log: tests open it and close it, never the queue.
_open_logs: list[SqliteJobLog] = []


async def open_log(path: str) -> SqliteJobLog:
    log = SqliteJobLog(path)
    await log.start()
    _open_logs.append(log)
    return log


@pytest_asyncio.fixture(autouse=True)
async def _close_logs():
    yield
    while _open_logs:
        await _open_logs.pop().stop()
