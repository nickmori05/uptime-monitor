"""`backup` copies a live WAL database into one standalone file."""

from contextlib import redirect_stderr, redirect_stdout
import io
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

import monitor


def observation(second: int) -> monitor.Check:
    return monitor.Check("https://example.com", f"2026-12-21T12:00:{second:02d}+00:00", "up", 204, 1.0, None)


class BackupTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.database = self.directory / "checks.sqlite3"
        self.destination = self.directory / "backup.sqlite3"

    def cli(self, *arguments, database=None):
        output, errors = io.StringIO(), io.StringIO()
        with redirect_stdout(output), redirect_stderr(errors):
            code = monitor.main(["--database", str(database or self.database), *arguments])
        return code, output.getvalue(), errors.getvalue()

    def leftovers(self):
        return sorted(path.name for path in self.directory.iterdir()
                      if path.name.endswith(".backup") or path.name.endswith(".backup-wal")
                      or path.name.endswith(".backup-shm"))

    def test_a_live_wal_backup_keeps_uncheckpointed_rows_in_one_file(self):
        connection = monitor.connect(self.database)
        self.addCleanup(connection.close)
        monitor.save(connection, observation(0))
        monitor.add_target(connection, "example", "https://example.com", 5.0)
        self.assertEqual(connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0], 0)
        monitor.save(connection, observation(1))
        wal = Path(str(self.database) + "-wal")
        self.assertTrue(wal.exists())
        self.assertGreater(wal.stat().st_size, 0)
        copied = self.directory / "copy.sqlite3"
        shutil.copy(self.database, copied)
        raw = sqlite3.connect(copied)
        self.addCleanup(raw.close)
        self.assertEqual(raw.execute("SELECT COUNT(*) FROM checks").fetchone()[0], 1)

        code, output, errors = self.cli("backup", str(self.destination))
        self.assertEqual(code, 0)
        self.assertEqual(errors, "")
        report = json.loads(output)
        self.assertEqual(report, {
            "source": str(self.database),
            "destination": str(self.destination),
            "bytes": self.destination.stat().st_size,
            "targets": 1,
            "checks": 2,
            "alerts": 0,
        })
        self.assertFalse(Path(str(self.destination) + "-wal").exists())
        self.assertFalse(Path(str(self.destination) + "-shm").exists())
        self.assertEqual(self.leftovers(), [])
        backup = sqlite3.connect(self.destination)
        self.addCleanup(backup.close)
        self.assertEqual(backup.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.assertEqual(backup.execute("SELECT COUNT(*) FROM checks").fetchone()[0], 2)
        self.assertEqual(backup.execute("SELECT COUNT(*) FROM targets").fetchone()[0], 1)
        self.assertEqual(connection.execute("SELECT COUNT(*) FROM checks").fetchone()[0], 2)

    def test_a_missing_source_database_is_not_created(self):
        missing = self.directory / "missing.sqlite3"
        code, output, errors = self.cli("backup", str(self.destination), database=missing)
        self.assertEqual(code, 2)
        self.assertEqual(output, "")
        self.assertIn("Error:", errors)
        self.assertIn("does not exist", errors)
        self.assertFalse(missing.exists())
        self.assertFalse(self.destination.exists())

    def test_an_existing_destination_is_refused_without_force(self):
        connection = monitor.connect(self.database)
        self.addCleanup(connection.close)
        monitor.save(connection, observation(0))
        self.destination.write_text("keep me")
        code, output, errors = self.cli("backup", str(self.destination))
        self.assertEqual(code, 2)
        self.assertEqual(output, "")
        self.assertIn("already exists", errors)
        self.assertEqual(self.destination.read_text(), "keep me")
        self.assertEqual(self.leftovers(), [])

    def test_force_overwrites_an_existing_destination(self):
        connection = monitor.connect(self.database)
        self.addCleanup(connection.close)
        monitor.save(connection, observation(0))
        self.destination.write_bytes(b"old backup")
        Path(str(self.destination) + "-wal").write_bytes(b"stale wal")
        code, output, errors = self.cli("backup", str(self.destination), "--force")
        self.assertEqual(code, 0)
        self.assertEqual(errors, "")
        report = json.loads(output)
        self.assertEqual(report["checks"], 1)
        self.assertFalse(Path(str(self.destination) + "-wal").exists())
        backup = sqlite3.connect(self.destination)
        self.addCleanup(backup.close)
        self.assertEqual(backup.execute("PRAGMA integrity_check").fetchone()[0], "ok")
        self.assertEqual(backup.execute("SELECT COUNT(*) FROM checks").fetchone()[0], 1)

    def test_backing_up_onto_the_source_is_refused(self):
        connection = monitor.connect(self.database)
        self.addCleanup(connection.close)
        monitor.save(connection, observation(0))
        before = self.database.read_bytes()
        code, output, errors = self.cli("backup", str(self.database), "--force")
        self.assertEqual(code, 2)
        self.assertEqual(output, "")
        self.assertIn("source database", errors)
        self.assertEqual(self.database.read_bytes(), before)
        alias = self.directory / "alias.sqlite3"
        alias.symlink_to(self.database)
        code, output, errors = self.cli("backup", str(alias), "--force")
        self.assertEqual(code, 2)
        self.assertEqual(output, "")
        self.assertIn("source database", errors)
        self.assertEqual(self.database.read_bytes(), before)

    def test_a_destination_directory_is_refused(self):
        connection = monitor.connect(self.database)
        self.addCleanup(connection.close)
        monitor.save(connection, observation(0))
        folder = self.directory / "folder"
        folder.mkdir()
        code, output, errors = self.cli("backup", str(folder))
        self.assertEqual(code, 2)
        self.assertEqual(output, "")
        self.assertIn("directory", errors)
        self.assertTrue(folder.is_dir())
        self.assertEqual(list(folder.iterdir()), [])

    def test_parent_directories_are_created(self):
        connection = monitor.connect(self.database)
        self.addCleanup(connection.close)
        monitor.save(connection, observation(0))
        nested = self.directory / "saved" / "copies" / "backup.sqlite3"
        code, output, errors = self.cli("backup", str(nested))
        self.assertEqual(code, 0)
        self.assertEqual(errors, "")
        self.assertTrue(nested.is_file())
        self.assertEqual(json.loads(output)["checks"], 1)

    def test_a_failed_backup_leaves_no_temporary_file(self):
        self.database.write_bytes(b"not a database")
        code, output, errors = self.cli("backup", str(self.destination))
        self.assertEqual(code, 2)
        self.assertEqual(output, "")
        self.assertIn("Error:", errors)
        self.assertFalse(self.destination.exists())
        self.assertEqual(self.leftovers(), [])

        self.database.unlink()
        connection = monitor.connect(self.database)
        self.addCleanup(connection.close)
        monitor.save(connection, observation(0))
        with patch("monitor.os.replace", side_effect=OSError("disk full")):
            code, output, errors = self.cli("backup", str(self.destination))
        self.assertEqual(code, 2)
        self.assertEqual(output, "")
        self.assertIn("Error:", errors)
        self.assertFalse(self.destination.exists())
        self.assertEqual(self.leftovers(), [])
        self.assertEqual(connection.execute("SELECT COUNT(*) FROM checks").fetchone()[0], 1)


if __name__ == "__main__":
    unittest.main()
