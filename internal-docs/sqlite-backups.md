# SQLite backups outside file synchronization

Keep live SQLite databases outside Dropbox. Point the database filename options in the
private `taxonomy.ini` at their local locations. Keep the configuration and the backup
encryption key in recovery materials, separately from the encrypted backup.

`scripts/backup_sqlite.py` is a standalone standard-library program. Install a copy
outside Dropbox so a sync outage cannot prevent it from running. It accepts
`--config /absolute/path/to/config.json`; `--status` displays the last run's result. It
never imports taxonomy and opens source databases with SQLite `mode=ro` and
`query_only`. It writes only snapshot, state, log, and restic repository files.

Example configuration (replace every path and repository value):

```json
{
  "restic_binary": "/absolute/path/to/restic",
  "repository": "s3:s3.us-east-1.amazonaws.com/example-backups/restic",
  "aws_profile": "backup-profile",
  "aws_region": "us-east-1",
  "password_file": "/private/local/path/restic-password",
  "state_dir": "/private/local/path/backup-state",
  "host": "taxonomy-mac",
  "retention": { "daily": 14, "monthly": 6 },
  "databases": [{ "name": "taxonomy.db", "path": "/local/database/path/taxonomy.db" }]
}
```

The restic repository must already be initialized. Use a dedicated private bucket or
prefix. The AWS profile needs list/read/write/delete access to that repository; deletion
is required for restic locks and retention. Keep the password file and state directory
private. Save the restic password somewhere recoverable without this Mac; an S3 backup
cannot be decrypted without it.

## Change detection and failures

Each run checks the main database, `-wal`, and `-journal` metadata. The `-shm` file is
not used to detect content changes. If signatures and the staged snapshot are unchanged,
the database is neither recopied nor uploaded. If metadata changes, the SQLite backup
API creates a consistent snapshot, including committed WAL data, and `quick_check`
validates it. SHA-256 equality with the previous successful backup suppresses
unnecessary uploads after metadata-only changes.

Signatures are saved only after a successful remote backup. If a source changes during
the copy, the next run rechecks it instead of treating unbacked-up changes as saved.
Missing, zero-byte, online-only, or corrupt sources fail visibly. A failed or partial
restic upload never advances the recorded successful backup. Runs use an exclusive local
lock, so a slow initial upload cannot overlap another run.

`status.json` distinguishes the last check from the last actual backup. An old backup is
expected when there have been no changes. The scheduler should report nonzero exits;
inspect `status.json` and `state.json` when troubleshooting.

Retention runs daily, or immediately after a policy change. The example keeps 14 daily
and 6 monthly restore points using restic's policy, with no hourly retention. These are
overlapping selections of existing snapshots, not a promise of a new snapshot each day
when the database is unchanged. Retention may contact S3 on an otherwise unchanged run.
It is scoped to this host and the `taxonomy-sqlite` tag. A retention failure is reported
and retried; a completed backup remains recorded as successful.

For macOS launchd, install `scripts/run_sqlite_backup.sh` beside the installed Python
runner. Invoke it with `/bin/sh`, followed by the Python executable and configuration
path. It sends a macOS notification with sound on a nonzero backup exit, including
interpreter startup failures, and preserves the failing exit code. Successful and
unchanged runs are silent. Notification delivery requires macOS notification permission
for the AppleScript notification sender and may be silenced by Focus. Status and errors
remain in local logs if delivery fails.

## Restore verification

Before switching production paths, run a real backup and restore it into an empty
directory outside Dropbox. Compare restored file hashes with `state.json`, and run
SQLite `PRAGMA quick_check` on the restored files. Repeat restore checks periodically.
Run restic with the repository, password file, and AWS profile from the private
configuration; never print or include credentials in a command line.

The source database files are independent SQLite databases. Each is consistent, but
their snapshots do not constitute a cross-database atomic transaction. Keep the original
database files and pre-migration configuration until the first off-device backup has
been restored and verified.
