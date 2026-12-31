#!/usr/bin/env python3
"""Offer only "Drain then pause" in the Airflow 3.4 UI's pause prompt.

Pausing an active DAG that has runs in progress opens a prompt in the 3.4 UI
with two choices: "Drain then pause" (scheduling_state draining: the runs
finish, and no new run starts) and "Pause now" (scheduling_state paused: the
scheduler also stops starting tasks of the runs in progress). A Dexaflow
pause lets the runs in progress finish (see concepts/core-concepts.md,
"Running runs"), which is the drain; it cannot hold them. The prompt's footer
keeps only the drain button, and each shipped locale's text says the runs in
progress finish.

`make fetch-airflow-ui` runs this after extracting a new bundle (through
`make rebrand-ui`), and internal/ui's TestPausePromptOffersOnlyDrain fails if
an upgrade dropped the patch. Running it twice changes nothing.

Usage: scripts/relabel-ui-drain.py [<locales-dir>] [<bundle-assets-dir>]
"""

import glob
import json
import os
import re
import sys

DEFAULT_DIR = "internal/ui/assets/i18n/locales"

# locale -> the prompt's text.
PROMPTS = {
    "en": "This Dag has Dag runs in progress. Pausing it will let them finish: no new Dag run starts until the Dag is resumed.",
    "ar": "يحتوي هذا الDag على تشغيلات قيد التنفيذ. إيقافه مؤقتاً يتركها تكتمل: لا يبدأ تشغيل جديد حتى يُستأنف الDag.",
    "ca": "Aquest Dag té execucions en curs. Pausar-lo les deixa acabar: cap execució nova no comença fins que es reprengui el Dag.",
    "de": "Dieser Dag hat laufende Dag-Läufe. Beim Pausieren laufen sie zu Ende: kein neuer Dag-Lauf startet, bis der Dag fortgesetzt wird.",
    "el": "Αυτό το Dag έχει εκτελέσεις σε εξέλιξη. Η παύση τις αφήνει να ολοκληρωθούν: καμία νέα εκτέλεση δεν ξεκινά μέχρι να συνεχιστεί το Dag.",
    "es": "Este Dag tiene ejecuciones en curso. Pausarlo las deja terminar: ninguna ejecución nueva empieza hasta que se reanude el Dag.",
    "fr": "Ce Dag a des exécutions en cours. Le mettre en pause les laisse se terminer : aucune nouvelle exécution ne démarre avant la reprise du Dag.",
    "he": "ל-Dag הזה יש הרצות פעילות. השהיה מאפשרת להן להסתיים: שום הרצה חדשה לא מתחילה עד שה-Dag יחודש.",
    "hi": "इस Dag के Dag रन चल रहे हैं। इसे रोकने पर वे पूरे होने दिए जाते हैं: Dag के फिर से शुरू होने तक कोई नया Dag रन शुरू नहीं होता।",
    "it": "Questo Dag ha esecuzioni in corso. Metterlo in pausa le lascia terminare: nessuna nuova esecuzione parte finché il Dag non riprende.",
    "ko": "이 Dag에는 진행 중인 Dag 실행이 있습니다. 일시 중지해도 이 실행은 끝까지 진행되며, Dag가 재개될 때까지 새 실행은 시작되지 않습니다.",
    "nl": "Deze Dag heeft lopende Dag-runs. Pauzeren laat ze afronden: er start geen nieuwe Dag-run tot de Dag wordt hervat.",
    "pl": "Ten Dag ma uruchomienia w toku. Wstrzymanie pozwala im się zakończyć: żadne nowe uruchomienie nie zacznie się do wznowienia Daga.",
    "pt": "Este Dag tem execuções em andamento. Pausar deixa essas execuções terminarem: nenhuma execução nova começa até o Dag ser retomado.",
    "zh-CN": "此 Dag 有正在进行的 Dag 运行。暂停会让它们运行完成：在 Dag 恢复之前不会启动新的运行。",
    "zh-TW": "此 Dag 有進行中的 Dag 執行。暫停會讓它們執行完成：在 Dag 恢復之前不會啟動新的執行。",
}

# The prompt's footer: a fragment of the drain button and the "Pause now"
# button, right after the latter is built. Names are minified, so captured.
FOOTER = re.compile(
    r"(?P<pause_btn>\"data-testid\":`pause-dag-now`.{0,300}?)"
    r"(?P<open>\(0,[\w$]+\.jsxs\)\([\w$]+\.Fragment,\{children:\[)"
    r"(?P<drain>[\w$]+),(?P<pause>[\w$]+)(?P<close>\]\}\))",
    re.S,
)
PATCHED = re.compile(r"\"data-testid\":`pause-dag-now`.{0,300}?\.Fragment,\{children:\[[\w$]+\]\}\)", re.S)


def patch_bundle(bundle_dir):
    """Keep only the drain button in the pause prompt; returns files changed."""
    changed = 0
    for path in sorted(glob.glob(os.path.join(bundle_dir, "index-*.js"))):
        with open(path, encoding="utf-8") as fh:
            src = fh.read()
        if "pause-dag-now" not in src:
            continue
        m = FOOTER.search(src)
        if m is None:
            if PATCHED.search(src):
                continue  # already patched
            sys.exit(f"FAIL: {path}: the pause prompt footer moved; update FOOTER")
        g = m.groupdict()
        src = src[: m.start()] + g["pause_btn"] + g["open"] + g["drain"] + g["close"] + src[m.end():]
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(src)
        changed += 1
    return changed


def relabel(locales_dir):
    changed = 0
    for path in sorted(glob.glob(os.path.join(locales_dir, "*", "dags.json"))):
        locale = os.path.basename(os.path.dirname(path))
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        actions = data.get("schedulingActions")
        if not isinstance(actions, dict):
            continue
        want = PROMPTS.get(locale, PROMPTS["en"])
        if actions.get("drainPrompt") == want:
            continue
        actions["drainPrompt"] = want
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
        changed += 1
    return changed


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_DIR
    bundle = sys.argv[2] if len(sys.argv) > 2 else os.path.join(os.path.dirname(os.path.dirname(target.rstrip("/"))), "assets")
    for d in (target, bundle):
        if not os.path.isdir(d):
            sys.exit(f"FAIL: {d} is not a directory")
    print(f"relabeled the pause prompt in {relabel(target)} locales")
    print(f"kept only the drain choice in {patch_bundle(bundle)} bundle files")
