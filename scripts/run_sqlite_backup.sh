#!/bin/sh
# Keep notification handling outside Python so interpreter startup failures alert too.
if [ "$#" -ne 2 ]; then
    echo "Usage: $0 PYTHON CONFIG" >&2
    exit 2
fi
script_dir=$(CDPATH= cd "$(dirname "$0")" && pwd) || exit 2
"$1" "$script_dir/backup_sqlite.py" --config "$2"
backup_status=$?
if [ "$backup_status" -ne 0 ]; then
    osascript -e 'display notification "The SQLite backup failed. Check status.json and launchd.stderr.log in the taxonomy backup folder." with title "Taxonomy backup failed" sound name "Basso"' ||
        echo "Could not deliver the backup failure notification." >&2
fi
exit "$backup_status"
