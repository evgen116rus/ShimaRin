"""Persistent FIFO for a single bot and destination. One row per media item."""

import base64
import hashlib
import json
import re
import sqlite3
import time
from uuid import uuid4

MAX_BACKUP = 19 * 1024 * 1024
FIELDS = "chat_id,user_id,message_id,part,media_type,file_id,content,created_at"
KINDS = {"photo", "video", "animation", "gif_document", "document", "video_document", "copy"}
IMAGE_FILTER = "media_type IN ('photo','document')"


RUN_FILTER = "id<=? AND (NOT EXISTS(SELECT 1 FROM selected) OR id IN (SELECT id FROM selected))"


class Queue:
    def __init__(self, path, bot_id, channel, unknown="tail"):
        self.owner = [bot_id, str(channel)]
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS config(owner TEXT PRIMARY KEY, paused INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS publication_run(
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                remaining INTEGER NOT NULL, cutoff INTEGER NOT NULL, size INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS selected(id INTEGER PRIMARY KEY);
            CREATE TRIGGER IF NOT EXISTS end_selection AFTER DELETE ON publication_run
                BEGIN DELETE FROM selected; END;
            CREATE TABLE IF NOT EXISTS queue(
                id INTEGER PRIMARY KEY, group_id TEXT NOT NULL,
                chat_id INTEGER, user_id INTEGER, message_id INTEGER, part TEXT,
                media_type TEXT, file_id TEXT, content BLOB, created_at INTEGER,
                status TEXT DEFAULT 'pending', batch TEXT, capacity INTEGER,
                ready REAL DEFAULT 0, error TEXT,
                UNIQUE(chat_id,message_id,part)
            );
            CREATE INDEX IF NOT EXISTS fifo ON queue(status,id);
            CREATE INDEX IF NOT EXISTS groups_idx ON queue(group_id);
            CREATE INDEX IF NOT EXISTS open_batches ON queue(batch) WHERE batch IS NOT NULL;
        """)
        with self.db:
            self.db.execute(
                "INSERT INTO config(owner) SELECT ? WHERE NOT EXISTS(SELECT 1 FROM config)",
                (json.dumps(self.owner),),
            )
            if json.loads(self.one("SELECT owner FROM config")[0]) != self.owner:
                raise ValueError("Очередь принадлежит другому боту или каналу")
            columns = {r["name"] for r in self.db.execute("PRAGMA table_info(queue)")}
            for name in ("unique_id", "digest", "visual", "similar_to"):
                if name not in columns:
                    self.db.execute(f"ALTER TABLE queue ADD COLUMN {name} TEXT")
            for name in ("unique_id", "digest", "file_id"):
                self.db.execute(
                    f"CREATE INDEX IF NOT EXISTS idx_{name} ON queue({name}) WHERE {name} IS NOT NULL"
                )
            self.db.execute(
                "CREATE INDEX IF NOT EXISTS visual_history ON queue(visual) WHERE visual IS NOT NULL AND status!='discarded'"
            )
            self.db.execute("UPDATE queue SET status='review' WHERE status='sending'")

            self._resolve_unknown(unknown)
            self._check_run()

    def _resolve_unknown(self, mode):
        """Called inside the transaction that records the uncertain outcome."""
        if mode == "review":
            return
        if mode == "discard":
            # Keep the source key so importing an old snapshot cannot revive the file.
            self.db.execute(
                "UPDATE queue SET status='discarded',content=NULL,batch=NULL,ready=0 "
                "WHERE status='review'"
            )
            return
        if mode != "tail":
            raise ValueError("Unknown queue policy")
        # id defines FIFO order. Keep group_id and source keys stable.
        ids = self.db.execute("SELECT id FROM queue WHERE status='review' ORDER BY id").fetchall()
        if ids:
            last = self.one("SELECT max(id) FROM queue")[0]
            self.db.executemany(
                "UPDATE queue SET id=?,status='pending',batch=NULL,ready=0 WHERE id=?",
                ((last + i, row[0]) for i, row in enumerate(ids, 1)),
            )

    def resolve_unknown(self, mode):
        with self.db:
            self._resolve_unknown(mode)

    def one(self, sql, args=()):
        return self.db.execute(sql, args).fetchone()

    @property
    def paused(self):
        return bool(self.one("SELECT paused FROM config")[0])

    def pause(self, value):
        with self.db:
            if value:
                self.db.execute("DELETE FROM publication_run")
            self.db.execute("UPDATE config SET paused=?", (value,))

    def run(self):
        return self.one("SELECT remaining,cutoff,size FROM publication_run")

    def publish(self, count, size):
        with self.db:
            if self.run():
                return "Выгрузка уже идёт. Проверь /queue или нажми «Пауза» для отмены."
            last = self.one(
                f"SELECT max(id) FROM queue WHERE status IN ('pending','sending') AND {IMAGE_FILTER}"
            )[0]
            if last is None:
                return "В очереди нет картинок для отправки."
            self.db.execute("INSERT INTO publication_run VALUES(1,?,?,?)", (count, last, size))
            self.db.execute("UPDATE config SET paused=0")
            # New photos must not join groups selected for this run.
            self.db.execute(
                "UPDATE queue SET batch=NULL,ready=0 WHERE status='pending' AND batch LIKE 'auto:%'"
            )
        return None

    def select_images(self, first, last):
        if not 1 <= first <= last <= self.pending_images():
            return []
        return [
            tuple(row)
            for row in self.db.execute(
                f"SELECT id,group_id FROM queue WHERE status='pending' AND {IMAGE_FILTER} "
                "ORDER BY id LIMIT ? OFFSET ?",
                (last - first + 1, first - 1),
            )
        ]

    def unindexed(self):
        return self.db.execute(
            f"SELECT id,group_id FROM queue WHERE status='pending' AND {IMAGE_FILTER} AND visual IS NULL ORDER BY id"
        )

    def save_fingerprint(self, key, digest, visual):
        with self.db:
            return self.db.execute(
                "UPDATE queue SET digest=?,visual=? WHERE id=? AND group_id=? AND status='pending' AND visual IS NULL",
                (digest, visual, *key),
            ).rowcount

    def selection_row(self, key):
        return self.one(
            f"SELECT * FROM queue WHERE id=? AND group_id=? AND status='pending' AND {IMAGE_FILTER}",
            key,
        )

    def publish_selection(self, selection, size):
        with self.db:
            if self.run() or self.one("SELECT 1 FROM queue WHERE status='sending'"):
                return "Дождись завершения текущей отправки и повтори выбор."
            if not selection or any(
                not self.one(
                    f"SELECT 1 FROM queue WHERE id=? AND group_id=? AND status='pending' AND {IMAGE_FILTER}",
                    key,
                )
                for key in selection
            ):
                return "Выбор устарел. Запроси отрезок заново."
            self.db.executemany("INSERT INTO selected VALUES(?)", ((i,) for i, _ in selection))
            self.db.execute(
                "INSERT INTO publication_run VALUES(1,?,?,?)",
                (len(selection), selection[-1][0], size),
            )
            self.db.execute("UPDATE config SET paused=0")
            self.db.execute(
                "UPDATE queue SET batch=NULL,ready=0 WHERE id IN (SELECT id FROM selected)"
            )
        return None

    def _check_run(self):
        run = self.run()
        if run and (
            run["remaining"] <= 0
            or not self.one(
                f"SELECT 1 FROM queue WHERE {RUN_FILTER} AND status IN ('pending','sending') AND {IMAGE_FILTER} LIMIT 1",
                (run["cutoff"],),
            )
        ):
            self.db.execute("DELETE FROM publication_run")
            self.db.execute("UPDATE config SET paused=1")

    def pending_images(self):
        return self.one(f"SELECT count(*) FROM queue WHERE status='pending' AND {IMAGE_FILTER}")[0]

    def counts(self):
        return dict(
            self.db.execute(
                "SELECT status,count(DISTINCT group_id) FROM queue WHERE status NOT IN ('sent','discarded') GROUP BY status"
            )
        )

    def clear_candidates(self):
        # Include the group key because SQLite may reuse deleted integer IDs.
        return [
            tuple(row)
            for row in self.db.execute(
                "SELECT id,group_id FROM queue WHERE status IN ('pending','failed','review','similar')"
            )
        ]

    def clear_confirmed(self, candidates):
        with self.db:
            removed = self.db.executemany(
                "DELETE FROM queue WHERE id=? AND group_id=? "
                "AND status IN ('pending','failed','review','similar')",
                candidates,
            ).rowcount
            if removed:
                self.db.execute("DELETE FROM publication_run")
                self.db.execute("UPDATE config SET paused=1")
        return removed

    def seal(self):
        with self.db:
            self.db.execute(
                "UPDATE queue SET batch=NULL,ready=0 WHERE status='pending' AND batch LIKE 'auto:%'"
            )

    def exact(self, fid, unique_id, digest):
        return self.one(
            "SELECT id FROM queue WHERE (file_id=? OR unique_id=? OR digest=?) "
            "AND status!='discarded' LIMIT 1",
            (fid, unique_id, digest),
        )

    def closest(self, visual):
        if not visual:
            return None
        # 64 dHash bits followed by a 4x4 RGB thumbnail. Require both a
        # Hamming distance <= 6 and mean channel difference <= 14.
        bits = int(visual[:16], 16)
        colors = bytes.fromhex(visual[16:])
        best, score = None, 7
        for row in self.db.execute(
            "SELECT visual FROM queue WHERE visual IS NOT NULL AND status!='discarded'"
        ):
            other = row[0]
            distance = (bits ^ int(other[:16], 16)).bit_count()
            if distance < score and sum(
                abs(a - b) for a, b in zip(colors, bytes.fromhex(other[16:]))
            ) <= 14 * len(colors):
                best, score = other, distance
                if not score:
                    break
        return best

    def similar(self, gid=None):
        return self.one(
            "SELECT * FROM queue WHERE status='similar' AND (? IS NULL OR group_id=?) ORDER BY id LIMIT 1",
            (gid, gid),
        )

    def decide(self, gid, keep):
        with self.db:
            if keep:
                return self.db.execute(
                    "UPDATE queue SET status='pending',similar_to=NULL,id=(SELECT max(id)+1 FROM queue) WHERE group_id=? AND status='similar'",
                    (gid,),
                ).rowcount
            return self.db.execute(
                "UPDATE queue SET status='discarded',content=NULL WHERE group_id=? AND status='similar'",
                (gid,),
            ).rowcount

    def add(
        self,
        chat,
        user,
        message,
        items,
        limit,
        wait,
        album=None,
        prefix="",
        auto=False,
        fingerprints=None,
    ):
        added, duplicates, held = 0, 0, []
        now = time.time()
        with self.db:
            group = None
            for index, (kind, value) in enumerate(items):
                part = f"{prefix}{index}"
                if self.one(
                    "SELECT 1 FROM queue WHERE chat_id=? AND message_id=? AND part=?",
                    (chat, message, part),
                ):
                    continue
                unique_id, digest, visual = (
                    fingerprints[index] if fingerprints else (None, None, None)
                )
                blob = isinstance(value, bytes)
                fid = None if blob else value
                if fingerprints and self.exact(fid, unique_id, digest):
                    duplicates += 1
                    continue
                match = self.closest(visual)
                if match:
                    gid = uuid4().hex
                    self.db.execute(
                        f"INSERT INTO queue(group_id,{FIELDS},capacity,status,unique_id,digest,visual,similar_to) VALUES(?,?,?,?,?,?,?,?,?,?,'similar',?,?,?,?)",
                        (
                            gid,
                            chat,
                            user,
                            message,
                            part,
                            kind,
                            fid,
                            value if blob else None,
                            int(now),
                            limit,
                            unique_id,
                            digest,
                            visual,
                            match,
                        ),
                    )
                    held.append(gid)
                    continue
                batch = None
                capacity = limit
                if album:
                    batch = f"album:{chat}:{user}:{album}"
                    run = self.run()
                    if run:
                        batch += f":after:{run['cutoff']}"
                    capacity = 10
                elif auto and limit > 1:
                    batch = f"auto:{chat}:{user}:{kind}"
                if batch:
                    row = self.one(
                        "SELECT group_id FROM queue WHERE status='pending' AND batch=? "
                        "AND (? OR id=(SELECT max(id) FROM queue)) ORDER BY id DESC LIMIT 1",
                        (batch, bool(album)),
                    )
                    group = row[0] if row else None
                if group is None or (not batch and added % capacity == 0):
                    group = uuid4().hex
                added += 1
                self.db.execute(
                    f"INSERT INTO queue(group_id,{FIELDS},batch,capacity,ready,unique_id,digest,visual) "
                    "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        group,
                        chat,
                        user,
                        message,
                        part,
                        kind,
                        None if blob else value,
                        value if blob else None,
                        int(now),
                        batch,
                        limit,
                        now + wait if batch else 0,
                        unique_id,
                        digest,
                        visual,
                    ),
                )
                if (
                    batch
                    and self.one("SELECT count(*) FROM queue WHERE group_id=?", (group,))[0]
                    >= capacity
                ):
                    self.db.execute(
                        "UPDATE queue SET batch=NULL,ready=0 WHERE group_id=?", (group,)
                    )

        return added, duplicates, held

    def head(self):
        run = self.run()
        if run:
            return self.one(
                f"SELECT group_id,ready FROM queue WHERE status='pending' AND {IMAGE_FILTER} "
                f"AND {RUN_FILTER} ORDER BY id LIMIT 1",
                (run["cutoff"],),
            )
        return self.one(
            "SELECT group_id,ready FROM queue WHERE status='pending' ORDER BY id LIMIT 1"
        )

    def _claim_images(self, group, run):
        limit = min(run["size"], run["remaining"])
        items = self.db.execute(
            f"SELECT id,group_id,chat_id,user_id,media_type,ready FROM queue WHERE status='pending' "
            f"AND {IMAGE_FILTER} AND {RUN_FILTER} ORDER BY id LIMIT ?",
            (run["cutoff"], limit),
        ).fetchall()
        if not items or items[0]["group_id"] != group:
            return []
        first = items[0]
        ids = []
        for item in items:
            if (
                item["chat_id"] != first["chat_id"]
                or item["user_id"] != first["user_id"]
                or item["media_type"] != first["media_type"]
                or item["ready"] > time.time()
            ):
                break
            ids.append(item["id"])
        # Give only the selected images a new group. The source album may
        # still contain unselected photos or videos, which must stay pending.
        gid = uuid4().hex
        self.db.executemany(
            "UPDATE queue SET group_id=?,status='sending',batch=NULL,capacity=? WHERE id=?",
            ((gid, run["size"], i) for i in ids),
        )
        return list(self.db.execute("SELECT * FROM queue WHERE group_id=? ORDER BY id", (gid,)))

    def claim(self, group):
        with self.db:
            run = self.run()
            if run:
                return self._claim_images(group, run)
            rows = list(
                self.db.execute(
                    "SELECT * FROM queue WHERE group_id=? AND status='pending' ORDER BY id",
                    (group,),
                )
            )
            if not rows:
                return []
            photos = all(r["media_type"] == "photo" for r in rows)
            limit = rows[0]["capacity"] if photos else 10
            if len(rows) > limit:
                self.db.execute(
                    "UPDATE queue SET group_id=?,batch=NULL,ready=0 WHERE group_id=? AND id>?",
                    (uuid4().hex, group, rows[limit - 1]["id"]),
                )
            self.db.execute(
                "UPDATE queue SET status='sending',batch=NULL WHERE group_id=?", (group,)
            )
            return rows[:limit]

    def finish(self, group, status, error=None, unknown="tail", sent_files=()):
        with self.db:
            if status == "sent":
                self.db.executemany(
                    "UPDATE queue SET file_id=coalesce(file_id,?), unique_id=coalesce(unique_id,?) WHERE id=? AND group_id=?",
                    ((fid, unique, i, group) for i, fid, unique in sent_files),
                )
                self.db.execute(
                    "UPDATE publication_run SET remaining=remaining-(SELECT count(*) FROM queue "
                    f"WHERE group_id=? AND status='sending' AND {IMAGE_FILTER})",
                    (group,),
                )
            self.db.execute(
                "UPDATE queue SET status=?,error=?,ready=0,batch=NULL,"
                "content=CASE WHEN ?='sent' THEN NULL ELSE content END WHERE group_id=?",
                (status, error, status, group),
            )
            if status == "review":
                self._resolve_unknown(unknown)
            self._check_run()

    def issue(self):
        return self.one(
            "SELECT id,group_id,status,message_id,error,created_at,user_id FROM queue "
            "WHERE status IN ('review','failed') ORDER BY id LIMIT 1"
        )

    def export(self):
        groups = {}
        size = 0
        for row in self.db.execute(
            f"SELECT group_id,status,capacity,unique_id,digest,visual,similar_to,{FIELDS} FROM queue WHERE status NOT IN ('sent','discarded') ORDER BY id"
        ):
            status = "review" if row["status"] == "sending" else row["status"]
            group = groups.setdefault(
                row["group_id"], {"status": status, "limit": row["capacity"], "items": []}
            )
            item = {k: row[k] for k in FIELDS.split(",")}
            item.update(
                {
                    key: row[key]
                    for key in ("unique_id", "digest", "visual", "similar_to")
                    if row[key]
                }
            )
            if item["content"] is not None:
                if len(item["content"]) * 4 // 3 + size > MAX_BACKUP:
                    raise ValueError("Снимок больше 19 МиБ")
                item["content"] = base64.b64encode(item["content"]).decode()
            size += len(json.dumps(item))
            if size > MAX_BACKUP:
                raise ValueError("Снимок больше 19 МиБ")
            group["items"].append(item)
        data = json.dumps(
            {"version": 1, "owner": self.owner, "groups": list(groups.values())}
        ).encode()
        if len(data) > MAX_BACKUP:
            raise ValueError("Снимок больше 19 МиБ")
        return data

    def parse(self, data):
        if len(data) > MAX_BACKUP:
            raise ValueError
        obj = json.loads(data)
        if (
            type(obj["version"]) is not int
            or obj["version"] != 1
            or obj["owner"] != self.owner
            or not isinstance(obj["groups"], list)
        ):
            raise ValueError
        for group in obj["groups"]:
            items = group["items"]
            if (
                type(group["limit"]) is not int
                or not 1 <= group["limit"] <= 10
                or group["status"] not in ("pending", "failed", "review", "similar")
                or not isinstance(items, list)
                or not 1 <= len(items) <= 10
            ):
                raise ValueError
            kinds = {i["media_type"] for i in items}
            if (
                not kinds <= KINDS
                or len(items) > 1
                and not (kinds <= {"photo", "video"} or kinds == {"document"})
            ):
                raise ValueError
            if group["status"] == "similar" and (
                len(items) != 1 or not kinds <= {"photo", "document"}
            ):
                raise ValueError
            for item in items:
                for name, pattern in (
                    ("unique_id", r"[A-Za-z0-9_-]{1,1024}"),
                    ("digest", r"[a-f0-9]{64}"),
                    ("visual", r"[a-f0-9]{112}"),
                    ("similar_to", r"[a-f0-9]{112}"),
                ):
                    if name in item and not re.fullmatch(pattern, item[name]):
                        raise ValueError
                for key in ("chat_id", "user_id", "message_id", "created_at"):
                    if type(item[key]) is not int or not -(2**63) < item[key] < 2**63:
                        raise ValueError
                if not re.fullmatch(r"[0-9:]{1,64}", item["part"]):
                    raise ValueError
                fid = item["file_id"]
                if item["content"] is not None:
                    if fid is not None or item["media_type"] not in ("photo", "video", "animation"):
                        raise ValueError
                    item["content"] = base64.b64decode(item["content"], validate=True)
                    if not item["content"]:
                        raise ValueError
                elif item["media_type"] == "copy":
                    if not re.fullmatch(
                        r"(?:@[a-zA-Z0-9_]{4,32}|-100[0-9]{1,16}):[0-9]{1,10}", fid
                    ):
                        raise ValueError
                elif not re.fullmatch(r"[A-Za-z0-9_-]{1,1024}", fid):
                    raise ValueError
        return obj["groups"]

    def restore(self, groups, unknown="tail"):
        added = 0
        with self.db:
            for group in groups:
                gid = uuid4().hex
                for item in group["items"]:
                    values = [item[k] for k in FIELDS.split(",")]
                    digest = (
                        hashlib.sha256(item["content"]).hexdigest()
                        if item["content"]
                        else item.get("digest")
                    )
                    if self.exact(item["file_id"], item.get("unique_id"), digest):
                        continue
                    added += self.db.execute(
                        f"INSERT INTO queue(group_id,status,capacity,unique_id,digest,visual,similar_to,{FIELDS}) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                        "ON CONFLICT(chat_id,message_id,part) DO NOTHING",
                        (
                            gid,
                            group["status"],
                            group["limit"],
                            item.get("unique_id"),
                            digest,
                            item.get("visual"),
                            item.get("similar_to"),
                            *values,
                        ),
                    ).rowcount
            self._resolve_unknown(unknown)
        return added
