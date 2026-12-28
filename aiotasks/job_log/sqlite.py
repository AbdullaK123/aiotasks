from collections.abc import AsyncIterator
import aiosqlite


class SqliteJobLog:
    def __init__(self, path: str):
        self._path = path
        self._running = False
        self._db: aiosqlite.Connection | None = None

    @property
    def running(self) -> bool:
        return self._running

    async def start(self):
        self._db = await aiosqlite.connect(self._path, isolation_level=None)
        try:
            async with self._db.execute("PRAGMA journal_mode=WAL") as cursor:
                await cursor.fetchone()
            await self._db.execute("PRAGMA synchronous=FULL")
            await self._db.execute("BEGIN IMMEDIATE")
            await self._initialize_schema(self._db)
            await self._db.commit()
            self._running = True
        except BaseException:
            try:
                await self._db.rollback()
            finally:
                await self.stop()
            raise

    @staticmethod
    async def _initialize_schema(db: aiosqlite.Connection):
        # Rename legacy tables in place to preserve pending jobs and row order.
        async with db.execute("SELECT name FROM sqlite_master WHERE type='table'") as cursor:
            tables = {row[0] for row in await cursor.fetchall()}
        if "events" in tables:
            if "jobs" in tables:
                raise RuntimeError("Both events and jobs exist. Resolve the table conflict before migration.")
            await db.execute("ALTER TABLE events RENAME TO jobs")

        await db.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                job_name TEXT NOT NULL,
                payload JSON NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                error TEXT,
                created_at REAL DEFAULT (unixepoch('subsec'))
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS dead_letters (
                id TEXT PRIMARY KEY,
                job_name TEXT NOT NULL,
                payload JSON NOT NULL,
                error TEXT,
                attempts INTEGER,
                died_at REAL DEFAULT (unixepoch('subsec'))
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS idempotency_keys (
                key TEXT PRIMARY KEY,
                job_id TEXT NOT NULL,
                created_at REAL DEFAULT (unixepoch('subsec'))
            )
        """)

        for table in ("jobs", "dead_letters"):
            async with db.execute(f"PRAGMA table_info({table})") as cursor:
                columns = {row[1] for row in await cursor.fetchall()}
            if "event" in columns:
                await db.execute(f"ALTER TABLE {table} RENAME COLUMN event TO job_name")
            if "attempts" not in columns:
                await db.execute(f"ALTER TABLE {table} ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0")
            if "error" not in columns:
                await db.execute(f"ALTER TABLE {table} ADD COLUMN error TEXT")

    async def cleanup_expired_keys(
        self,
        ttl: int
    ):
        async with self._db.execute("DELETE FROM idempotency_keys WHERE created_at < unixepoch('subsec') - ?", (ttl,)):
            pass

    async def get_job_id(
        self,
        idempotency_key: str
    ) -> str | None:
        result = await self._db.execute_fetchall(
            "SELECT job_id FROM idempotency_keys WHERE key = ?",
            (idempotency_key,)
        )
        if len(result) == 0:
            return None
        return result[0][0]

    async def write(
        self, 
        job_id: str, 
        job_name: str, 
        payload: str,
        idempotency_key: str | None = None
    ) -> str:
        async with aiosqlite.connect(self._path, isolation_level=None) as db:
            await db.execute("PRAGMA synchronous=FULL")
            try:
                await db.execute("BEGIN IMMEDIATE")
                if idempotency_key is not None:
                    try:
                        await db.execute(
                            """
                            INSERT INTO idempotency_keys (key, job_id) 
                            VALUES (?, ?)
                            """,
                            (idempotency_key, job_id)
                        )
                    except aiosqlite.IntegrityError:
                        await db.rollback()
                        result = await db.execute_fetchall(
                            "SELECT job_id FROM idempotency_keys WHERE key = ?",
                            (idempotency_key,)
                        )
                        assert len(result) > 0
                        return result[0][0]
                await db.execute(
                    "INSERT INTO jobs (id, job_name, payload) VALUES (?, ?, ?)",
                    (job_id, job_name, payload),
                )
                await db.commit()
                return job_id
            except BaseException:
                await db.rollback()
                raise

    async def done(self, job_id: str):
        async with self._db.execute("DELETE FROM jobs WHERE id = ?", (job_id,)):
            pass

    async def write_to_deadletter(self, job_id: str):
        # A separate connection isolates this transaction from producers.
        async with aiosqlite.connect(self._path, isolation_level=None) as db:
            await db.execute("PRAGMA synchronous=FULL")
            try:
                await db.execute("BEGIN IMMEDIATE")
                await db.execute("""
                    INSERT INTO dead_letters (id, job_name, payload, error, attempts)
                    SELECT id, job_name, payload, error, attempts
                    FROM jobs WHERE id = ?
                """, (job_id,))
                await db.execute("DELETE FROM jobs WHERE id = ?", (job_id,))
                await db.commit()
            except BaseException:
                await db.rollback()
                raise

    async def replay_deadletter(self, job_id: str) -> tuple[str, str, str] | None:
        async with aiosqlite.connect(self._path, isolation_level=None) as db:
            await db.execute("PRAGMA synchronous=FULL")
            try:
                await db.execute("BEGIN IMMEDIATE")
                await db.execute("""
                    INSERT INTO jobs (id, job_name, payload)
                    SELECT id, job_name, payload FROM dead_letters
                    WHERE id = ?
                """, (job_id,))
                result = await db.execute_fetchall("DELETE FROM dead_letters WHERE id = ? RETURNING id, job_name, payload", (job_id, ))
                await db.commit()
                if len(result) == 0:
                    return None
                job_id, job_name, payload = result[0]
                return (
                    job_id,
                    job_name,
                    payload
                )
            except BaseException:
                await db.rollback()
                raise

    async def update(self, job_id: str, attempts: int, last_error: str):
        async with self._db.execute(
            "UPDATE jobs SET attempts=?, error=? WHERE id=?",
            (attempts, last_error, job_id),
        ):
            pass

    async def recover(self) -> AsyncIterator[tuple[str, str, str]]:
        last_rowid = 0
        while True:
            async with self._db.execute("""
                SELECT rowid, id, job_name, payload FROM jobs
                WHERE rowid > ? ORDER BY rowid LIMIT 100
            """, (last_rowid,)) as cursor:
                rows = await cursor.fetchall()
            if not rows:
                break
            for rowid, job_id, job_name, payload in rows:
                last_rowid = rowid
                yield job_id, job_name, payload

    async def stop(self):
        if self._db is not None:
            await self._db.close()
            self._db = None
            self._running = False
