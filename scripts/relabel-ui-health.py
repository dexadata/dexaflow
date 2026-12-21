#!/usr/bin/env python3
"""Label the Airflow UI's Triggerer health badge for what it reports.

Dexaflow has no separate triggerer: the scheduler runs the triggers, so
/api/v2/monitor/health sends the scheduler status as `triggerer` (#2770). The
bundled UI always draws that badge, so each shipped locale's
`health.triggerer` gets the scheduler's name appended, in that locale's own
word for it: "Triggerer (via Scheduler)" in English.

`make fetch-airflow-ui` runs this after extracting a new bundle (through
`make rebrand-ui`), and internal/ui's TestTriggererBadgeNamesTheScheduler fails
if an upgrade dropped the label. Running it twice changes nothing.

Usage: scripts/relabel-ui-health.py [<locales-dir>]
"""

import glob
import json
import os
import sys

DEFAULT_DIR = "internal/ui/assets/i18n/locales"


def label(locale, triggerer, scheduler):
    if locale == "en":
        return "Triggerer (via Scheduler)"
    return f"{triggerer} ({scheduler})"


def relabel(locales_dir):
    changed = 0
    for path in sorted(glob.glob(os.path.join(locales_dir, "*", "dashboard.json"))):
        locale = os.path.basename(os.path.dirname(path))
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        health = data.get("health")
        if not isinstance(health, dict) or "triggerer" not in health or "scheduler" not in health:
            continue
        scheduler = health["scheduler"]
        current = health["triggerer"]
        if scheduler in current:
            continue
        health["triggerer"] = label(locale, current, scheduler)
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
        changed += 1
    return changed


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_DIR
    if not os.path.isdir(target):
        sys.exit(f"FAIL: {target} is not a directory")
    print(f"relabeled the Triggerer health badge in {relabel(target)} locales")
