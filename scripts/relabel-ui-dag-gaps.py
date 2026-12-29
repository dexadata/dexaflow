#!/usr/bin/env python3
"""Fill two gaps of the Airflow UI's Dag strings for Dexaflow (#2915).

- Backfill: the Trigger dialog's Backfill option is disabled because
  Dexaflow does not run backfills (is_backfillable is false), and its tooltip
  said "This Dag's schedule does not support backfills", which blames the
  schedule. `backfill.scheduleNotBackfillable` in components.json now says
  what to do instead.
- Bundle version: the full screen Code view reads `dagDetails.bundleVersion`
  from dag.json, where the bundle has no such string (Airflow shows the line
  only when a bundle has a version, which Dexaflow always has), so the raw key
  showed. It is copied from the same label in components.json
  (`versionDetails.bundleVersion`), already translated.

`make fetch-airflow-ui` runs this after extracting a new bundle (through
`make rebrand-ui`), and internal/ui's TestDagStringsGaps fails if an upgrade
dropped them. Running it twice changes nothing.

Usage: scripts/relabel-ui-dag-gaps.py [<locales-dir>]
"""

import glob
import json
import os
import sys

DEFAULT_DIR = "internal/ui/assets/i18n/locales"

CATCHUP = "catchup=True"

# locale -> the Backfill option's tooltip. The DAG argument stays in English.
BACKFILL = {
    "ar": f"لا يشغّل Dexaflow التعبئة الرجعية بعد: شغّل تشغيلاً لكل تاريخ سابق، أو اضبط {CATCHUP} على الDag",
    "ca": f"Dexaflow encara no executa reompliments: llanceu una execució per a cada data passada o poseu {CATCHUP} al Dag",
    "de": f"Dexaflow führt noch keine Auffüllungen aus: Lösen Sie für jedes vergangene Datum einen Lauf aus oder setzen Sie {CATCHUP} am Dag",
    "el": f"Το Dexaflow δεν εκτελεί ακόμη backfills: ξεκινήστε μια εκτέλεση για κάθε παλαιότερη ημερομηνία ή ορίστε {CATCHUP} στο Dag",
    "en": f"Dexaflow does not run backfills yet: trigger a run for each past date, or set {CATCHUP} on the Dag",
    "es": f"Dexaflow aún no ejecuta backfills: lanza una ejecución por cada fecha pasada o define {CATCHUP} en el Dag",
    "fr": f"Dexaflow n'exécute pas encore de rattrapages : déclenchez une exécution pour chaque date passée ou définissez {CATCHUP} sur le Dag",
    "he": f"Dexaflow עדיין לא מריץ השלמה למפרע: הפעילו הרצה לכל תאריך שעבר, או הגדירו {CATCHUP} ב-Dag",
    "hi": f"Dexaflow अभी बैकफिल नहीं चलाता: हर पिछली तारीख के लिए एक रन ट्रिगर करें, या Dag पर {CATCHUP} सेट करें",
    "hu": f"A Dexaflow még nem futtat backfillt: indítson egy futást minden korábbi dátumra, vagy állítsa be a {CATCHUP} értéket a Dagon",
    "it": f"Dexaflow non esegue ancora i backfill: avvia un'esecuzione per ogni data passata o imposta {CATCHUP} sul Dag",
    "ja": f"Dexaflow はまだバックフィルを実行しません。過去の日付ごとに実行をトリガーするか、Dag に {CATCHUP} を設定してください",
    "ko": f"Dexaflow는 아직 백필을 실행하지 않습니다. 지난 날짜마다 실행을 트리거하거나 Dag에 {CATCHUP}을 설정하세요",
    "nl": f"Dexaflow voert nog geen backfills uit: start een run voor elke eerdere datum of zet {CATCHUP} op de Dag",
    "pl": f"Dexaflow nie uruchamia jeszcze uzupełnień: uruchom przebieg dla każdej minionej daty lub ustaw {CATCHUP} w Dagu",
    "pt": f"O Dexaflow ainda não executa backfills: dispare uma execução para cada data passada ou defina {CATCHUP} no Dag",
    "ru": f"Dexaflow пока не выполняет дозаполнения: запустите выполнение для каждой прошлой даты или задайте {CATCHUP} в Dag",
    "th": f"Dexaflow ยังไม่รัน backfill: ให้สั่งรันสำหรับแต่ละวันที่ผ่านมา หรือกำหนด {CATCHUP} ใน Dag",
    "tr": f"Dexaflow henüz geriye dönük doldurma çalıştırmıyor: her geçmiş tarih için bir çalıştırma tetikleyin veya Dag'de {CATCHUP} ayarlayın",
    "zh-CN": f"Dexaflow 暂不运行回填：请为每个过去的日期触发一次运行，或在 Dag 上设置 {CATCHUP}",
    "zh-TW": f"Dexaflow 尚不執行回填：請為每個過去的日期觸發一次執行，或在 Dag 上設定 {CATCHUP}",
}


def load(path):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def save(path, data):
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def relabel(locales_dir):
    changed = 0
    english = load(os.path.join(locales_dir, "en", "components.json"))
    for loc_dir in sorted(glob.glob(os.path.join(locales_dir, "*"))):
        locale = os.path.basename(loc_dir)
        comp_path, dag_path = os.path.join(loc_dir, "components.json"), os.path.join(loc_dir, "dag.json")
        if not (os.path.exists(comp_path) and os.path.exists(dag_path)):
            continue
        comp, dag = load(comp_path), load(dag_path)
        backfill = comp.setdefault("backfill", {})
        tooltip = BACKFILL.get(locale, BACKFILL["en"])
        label = comp.get("versionDetails", {}).get("bundleVersion") or english["versionDetails"]["bundleVersion"]
        details = dag.setdefault("dagDetails", {})
        if backfill.get("scheduleNotBackfillable") != tooltip:
            backfill["scheduleNotBackfillable"] = tooltip
            save(comp_path, comp)
            changed += 1
        if details.get("bundleVersion") != label:
            details["bundleVersion"] = label
            save(dag_path, dag)
            changed += 1
    return changed


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_DIR
    if not os.path.isdir(target):
        sys.exit(f"FAIL: {target} is not a directory")
    print(f"filled the Dag string gaps in {relabel(target)} locale files")
