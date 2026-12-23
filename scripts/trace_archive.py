"""Content-addressed, local cassette backups. Use a private trusted directory."""

import argparse
import gzip
import hashlib
import io
import json
import os
import sqlite3
import stat
import subprocess
import sys
import zlib
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from trace_lab import review

LIMIT = 64 * 1024 * 1024


def read_file(path, limit):
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError("Expected a regular file")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("File too large")
    return data


def cipher(key):
    if key is None:
        return None
    from cryptography.fernet import Fernet

    if os.name == "posix" and key.stat().st_mode & 0o077:
        raise ValueError("Use an owner-only key file")
    return Fernet(read_file(key, 128).strip())


@contextmanager
def verified_snapshot(data, directory):
    # Validate the same private bytes that will be archived or published.
    with TemporaryDirectory(dir=directory) as tmp:
        path = Path(tmp) / "snapshot.ctrace"
        with path.open("xb") as stream:
            if os.name == "posix":
                os.fchmod(stream.fileno(), 0o600)
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        review(path)
        yield path


def unpack(payload, digest, box):
    if box:
        from cryptography.fernet import InvalidToken

        try:
            payload = box.decrypt(payload)
        except InvalidToken:
            raise ValueError("Key mismatch or damaged backup") from None
    with gzip.GzipFile(fileobj=io.BytesIO(payload)) as stream:
        data = stream.read(LIMIT + 1)
    if len(data) > LIMIT or hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("Invalid snapshot")
    return data


def archive(args):
    box = cipher(args.key_file)
    db = args.database
    if args.command == "backup" and not db.exists():
        os.close(os.open(db, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
    mode = db.lstat().st_mode
    if not stat.S_ISREG(mode) or (os.name == "posix" and mode & 0o077):
        raise ValueError("Expected a private regular database")
    uri = db.absolute().as_uri() + (
        "?mode=ro" if args.command == "restore" else "?mode=rw"
    )
    with closing(sqlite3.connect(uri, uri=True)) as conn, conn:
        conn.execute("PRAGMA trusted_schema=OFF")
        if args.command == "backup":
            data = read_file(args.source, LIMIT)
            with verified_snapshot(data, db.parent):
                digest = hashlib.sha256(data).hexdigest()
                payload = gzip.compress(data, compresslevel=6, mtime=0)
                if box:
                    payload = box.encrypt(payload)
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS snapshots_v1 "
                    "(digest TEXT PRIMARY KEY, encrypted INTEGER, payload BLOB)"
                )
                conn.execute("BEGIN IMMEDIATE")
                if conn.execute(
                    "SELECT 1 FROM snapshots_v1 WHERE encrypted != ? LIMIT 1",
                    (bool(box),),
                ).fetchone():
                    raise ValueError("Cannot mix plaintext and encrypted snapshots")
                inserted = conn.execute(
                    "INSERT OR IGNORE INTO snapshots_v1 VALUES(?,?,?)",
                    (digest, bool(box), payload),
                ).rowcount
                stored = conn.execute(
                    "SELECT payload FROM snapshots_v1 WHERE digest=?", (digest,)
                ).fetchone()
                if not stored or unpack(stored[0], digest, box) != data:
                    raise ValueError("Backup verification failed")
                result = {
                    "digest": digest,
                    "created": bool(inserted),
                    "encrypted": bool(box),
                }
        else:
            row = conn.execute(
                "SELECT encrypted,payload FROM snapshots_v1 "
                "WHERE digest=? AND length(payload)<=?",
                (args.digest, 2 * LIMIT),
            ).fetchone()
            if not row or bool(row[0]) != bool(box):
                raise ValueError("Snapshot missing or wrong encryption mode")
            data = unpack(row[1], args.digest, box)
            with verified_snapshot(data, args.output.parent) as path:
                os.link(path, args.output)
            result = {"restored": True}
    print(json.dumps(result))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True, type=Path)
    parser.add_argument(
        "--key-file", type=Path, help="Private Fernet key for encrypted archives"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("backup").add_argument("source", type=Path)
    restore = commands.add_parser("restore")
    restore.add_argument("digest")
    restore.add_argument("output", type=Path)
    try:
        archive(parser.parse_args())
    except ImportError:
        sys.exit("CT501 install cryptography for encrypted snapshots")
    except (
        sqlite3.Error,
        zlib.error,
        ValueError,
        OSError,
        EOFError,
        subprocess.TimeoutExpired,
    ) as error:
        sys.exit(f"CT502 archive operation failed: {error}")


if __name__ == "__main__":
    main()
