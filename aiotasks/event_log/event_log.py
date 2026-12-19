import aiosqlite


class EventLog:
    def __init__(self, path: str):
        self._path = path
        self._db: aiosqlite.Connection | None = None

    async def start(self):
        self._db = await aiosqlite.connect(self._path, isolation_level=None)
        try:
            async with self._db.execute('PRAGMA journal_mode=WAL') as cursor:
                await cursor.fetchone()
            async with self._db.execute('PRAGMA synchronous=FULL'):
                pass
            async with self._db.executescript('''
                CREATE TABLE IF NOT EXISTS events (
                    id TEXT PRIMARY KEY,
                    event TEXT NOT NULL,
                    payload JSON NOT NULL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    error TEXT,
                    created_at REAL DEFAULT (unixepoch('subsec'))
                );
                CREATE TABLE IF NOT EXISTS dead_letters (
                    id TEXT PRIMARY KEY,
                    event TEXT NOT NULL,
                    payload JSON NOT NULL,
                    error TEXT,
                    attempts INTEGER,
                    died_at REAL DEFAULT (unixepoch('subsec'))
                );
            '''):
                pass
            async with self._db.execute('PRAGMA table_info(events)') as cursor:
                columns = {row[1] for row in await cursor.fetchall()}
            if 'attempts' not in columns:
                async with self._db.execute('ALTER TABLE events ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0'):
                    pass
            if 'error' not in columns:
                async with self._db.execute('ALTER TABLE events ADD COLUMN error TEXT'):
                    pass
        except BaseException:
            await self.stop()
            raise

    async def write(self, event_id: str, event: str, payload: str):
        async with self._db.execute(
            'INSERT INTO events (id, event, payload) VALUES (?, ?, ?)',
            (event_id, event, payload)
        ):
            pass

    async def done(self, event_id: str):
        async with self._db.execute('DELETE FROM events WHERE id = ?', (event_id,)):
            pass

    async def write_to_deadletter(self, event_id: str):
        # A separate connection keeps this transaction isolated from publishers.
        async with aiosqlite.connect(self._path, isolation_level=None) as db:
            async with db.execute('PRAGMA synchronous=FULL'):
                pass
            try:
                async with db.execute('BEGIN IMMEDIATE'):
                    pass
                async with db.execute('''
                    INSERT INTO dead_letters (id, event, payload, error, attempts)
                    SELECT id, event, payload, error, attempts
                    FROM events WHERE id = ?
                ''', (event_id,)):
                    pass
                async with db.execute('DELETE FROM events WHERE id = ?', (event_id,)):
                    pass
                await db.commit()
            except BaseException:
                await db.rollback()
                raise

    async def update(self, event_id: str, attempts: int, last_error: str):
        async with self._db.execute(
            'UPDATE events SET attempts=?, error=? WHERE id=?',
            (attempts, last_error, event_id)
        ):
            pass

    async def recover(self):
        last_rowid = 0
        while True:
            async with self._db.execute('''
                SELECT rowid, id, event, payload FROM events
                WHERE rowid > ? ORDER BY rowid LIMIT 100
            ''', (last_rowid,)) as cursor:
                rows = await cursor.fetchall()
            if not rows:
                break
            for rowid, event_id, event, payload in rows:
                last_rowid = rowid
                yield event_id, event, payload

    async def stop(self):
        if self._db is not None:
            await self._db.close()
            self._db = None
