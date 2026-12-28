#!/usr/bin/env python3
"""Label the Airflow UI's DAG delete action for what Dexaflow does.

The bundled UI's trash button on a DAG calls DELETE /api/v2/dags/{dag_id},
which in Dexaflow clears the DAG's run history and keeps the DAG registered
(ADR 0020), and the scheduler then starts the DAG's schedule over. Airflow's
strings say the DAG is deleted, so each shipped locale's
`dagActions.delete.button` and `dagActions.delete.warning` in dags.json are
replaced with text that says what happens and how to remove a DAG.

The confirmation dialog is the UI's generic delete dialog, whose body says
"Are you sure you want to delete <name>?" and whose button says "Delete"
(#2915). The bundle is patched so the DAG's dialog passes the action's own
label as the button text and "the run history of <dag>" (a new
`dagActions.delete.resource` string in every locale) as the name.

`make fetch-airflow-ui` runs this after extracting a new bundle (through
`make rebrand-ui`), and internal/ui's TestDagDeleteSaysItClearsHistory fails
if an upgrade dropped the label or the patch. Running it twice changes
nothing.

Usage: scripts/relabel-ui-dag-delete.py [<locales-dir>] [<bundle-assets-dir>]
"""

import glob
import json
import os
import re
import sys

DEFAULT_DIR = "internal/ui/assets/i18n/locales"
DEFAULT_BUNDLE_DIR = "internal/ui/assets/assets"

CLI = "dexaflow dags delete --deregister"

# locale -> (button, warning). The warning keeps the CLI command in English.
LABELS = {
    "en": (
        "Clear Dag history",
        "This deletes the Dag's runs, task instances and XCom, and keeps the Dag "
        "registered. Its schedule starts over: the latest run runs again, or with "
        "catchup its whole history. To remove the Dag, remove it from its source "
        f"and run {CLI}.",
    ),
    "ar": (
        "مسح سجل الDag",
        "سيؤدي هذا إلى حذف تشغيلات الDag ومهامه وXCom مع إبقاء الDag مسجلاً. "
        "يبدأ جدوله من جديد: يُعاد آخر تشغيل، أو مع catchup سجله بالكامل. "
        f"لإزالة الDag، احذفه من مصدره ثم نفّذ {CLI}.",
    ),
    "ca": (
        "Esborrar l'historial del Dag",
        "Això elimina les execucions, les tasques i els XCom del Dag i el manté "
        "registrat. La seva planificació torna a començar: l'última execució es "
        "repeteix, o amb catchup tot l'historial. Per eliminar el Dag, treu-lo de "
        f"la seva font i executa {CLI}.",
    ),
    "de": (
        "Dag-Verlauf löschen",
        "Dies löscht die Läufe, Task-Instanzen und XComs des Dags; der Dag bleibt "
        "registriert. Sein Zeitplan beginnt von vorn: der letzte Lauf läuft erneut, "
        "mit catchup der gesamte Verlauf. Um den Dag zu entfernen, entferne ihn aus "
        f"seiner Quelle und führe {CLI} aus.",
    ),
    "el": (
        "Εκκαθάριση ιστορικού Dag",
        "Αυτό διαγράφει τις εκτελέσεις, τις εργασίες και τα XCom του Dag και το "
        "κρατά καταχωρημένο. Το πρόγραμμά του ξεκινά από την αρχή: η τελευταία "
        "εκτέλεση τρέχει ξανά, ή με catchup όλο το ιστορικό. Για να αφαιρέσετε το "
        f"Dag, αφαιρέστε το από την πηγή του και εκτελέστε {CLI}.",
    ),
    "es": (
        "Borrar historial del Dag",
        "Esto elimina las ejecuciones, tareas y XCom del Dag y lo mantiene "
        "registrado. Su planificación vuelve a empezar: la última ejecución se "
        "repite, o con catchup todo su historial. Para eliminar el Dag, quítalo de "
        f"su fuente y ejecuta {CLI}.",
    ),
    "fr": (
        "Effacer l'historique du Dag",
        "Cela supprime les exécutions, les tâches et les XCom du Dag, qui reste "
        "enregistré. Sa planification repart de zéro : la dernière exécution est "
        "relancée, ou avec catchup tout son historique. Pour supprimer le Dag, "
        f"retirez-le de sa source et lancez {CLI}.",
    ),
    "he": (
        "ניקוי היסטוריית Dag",
        "פעולה זו מוחקת את הריצות, המשימות וה-XCom של ה-Dag ומשאירה אותו רשום. "
        "התזמון שלו מתחיל מחדש: הריצה האחרונה רצה שוב, או עם catchup כל "
        f"ההיסטוריה. כדי להסיר את ה-Dag, הסירו אותו מהמקור והריצו {CLI}.",
    ),
    "hi": (
        "डैग इतिहास साफ़ करें",
        "यह डैग के रन्स, टास्क्स और XCom हटा देगा, पर डैग पंजीकृत रहेगा। इसका "
        "शेड्यूल फिर से शुरू होगा: आखिरी रन दोबारा चलेगा, या catchup के साथ पूरा "
        f"इतिहास। डैग हटाने के लिए उसे उसके स्रोत से हटाएं और {CLI} चलाएं।",
    ),
    "hu": (
        "Dag előzmények törlése",
        "Ez törli a Dag futásait, feladatait és XCom-jait, a Dag regisztrálva "
        "marad. Az ütemezése elölről kezdődik: az utolsó futás újra lefut, catchup "
        "esetén a teljes előzmény. A Dag eltávolításához töröld a forrásából, és "
        f"futtasd: {CLI}.",
    ),
    "it": (
        "Cancella cronologia del Dag",
        "Questo elimina i run, le task e gli XCom del Dag e lo lascia registrato. "
        "La sua pianificazione riparte da capo: l'ultimo run viene rieseguito, o con "
        "catchup tutta la cronologia. Per rimuovere il Dag, toglilo dalla sua "
        f"sorgente ed esegui {CLI}.",
    ),
    "ja": (
        "Dag の履歴をクリア",
        "Dag の実行、タスク、XCom を削除しますが、Dag は登録されたままです。"
        "スケジュールは最初からやり直しになり、最新の実行が再実行されます"
        "（catchup が有効なら全履歴）。Dag を削除するには、ソースから取り除き "
        f"{CLI} を実行してください。",
    ),
    "ko": (
        "Dag 기록 지우기",
        "Dag의 실행, 태스크, XCom을 삭제하고 Dag은 등록된 상태로 유지합니다. "
        "스케줄이 처음부터 다시 시작되어 마지막 실행이 다시 실행되며, catchup이 "
        "켜져 있으면 전체 기록이 다시 실행됩니다. Dag을 제거하려면 소스에서 "
        f"제거한 뒤 {CLI} 을(를) 실행하세요.",
    ),
    "nl": (
        "Dag-geschiedenis wissen",
        "Dit verwijdert de runs, taken en XComs van de Dag; de Dag blijft "
        "geregistreerd. Het schema begint opnieuw: de laatste run draait opnieuw, of "
        "met catchup de hele geschiedenis. Om de Dag te verwijderen, haal hem uit "
        f"zijn bron en voer {CLI} uit.",
    ),
    "pl": (
        "Wyczyść historię Daga",
        "To usuwa wykonania, zadania i XComy Daga, a Dag pozostaje "
        "zarejestrowany. Jego harmonogram zaczyna się od nowa: ostatnie wykonanie "
        "uruchomi się ponownie, a z catchup cała historia. Aby usunąć Daga, usuń go "
        f"ze źródła i uruchom {CLI}.",
    ),
    "pt": (
        "Limpar histórico do Dag",
        "Isso exclui as execuções, tarefas e XComs do Dag e o mantém registrado. "
        "O agendamento recomeça: a última execução roda de novo, ou com catchup "
        "todo o histórico. Para remover o Dag, tire-o da origem e execute "
        f"{CLI}.",
    ),
    "ru": (
        "Очистить историю Dag",
        "Это удалит запуски, задачи и XCom этого Dag, но Dag останется "
        "зарегистрированным. Его расписание начнётся заново: последний запуск "
        "выполнится снова, а с catchup вся история. Чтобы удалить Dag, уберите его "
        f"из источника и выполните {CLI}.",
    ),
    "th": (
        "ล้างประวัติ Dag",
        "การดำเนินการนี้จะลบการทำงาน งาน และ XCom ของ Dag แต่ Dag ยังคงลงทะเบียนอยู่ "
        "ตารางเวลาจะเริ่มใหม่: การทำงานล่าสุดจะทำงานอีกครั้ง หรือเมื่อเปิด catchup "
        f"จะทำงานทั้งประวัติ หากต้องการลบ Dag ให้นำออกจากแหล่งที่มาแล้วรัน {CLI}",
    ),
    "tr": (
        "Dag geçmişini temizle",
        "Bu işlem Dag'ın çalıştırmalarını, görevlerini ve XCom'larını siler, Dag "
        "kayıtlı kalır. Zamanlaması baştan başlar: son çalıştırma yeniden çalışır, "
        "catchup açıksa tüm geçmiş. Dag'ı kaldırmak için kaynağından çıkarın ve "
        f"{CLI} çalıştırın.",
    ),
    "zh-CN": (
        "清除 Dag 历史",
        "这将删除此 Dag 的执行、任务和 XCom，但 Dag 仍保持注册。其调度会从头开始："
        "最近一次执行会再次运行，开启 catchup 时会重跑全部历史。要移除 Dag，请从其"
        f"源中删除并运行 {CLI}。",
    ),
    "zh-TW": (
        "清除 Dag 歷史",
        "這將刪除此 Dag 的執行、任務與 XCom，但 Dag 仍保持註冊。其排程會從頭開始："
        "最近一次執行會再次執行，啟用 catchup 時會重跑全部歷史。要移除 Dag，請從其"
        f"來源中刪除並執行 {CLI}。",
    ),
}


# locale -> what the dialog deletes, put in the generic "Are you sure you
# want to delete {{resourceName}}?" sentence of that locale.
RESOURCES = {
    "ar": "سجل تشغيلات {{dagName}}",
    "ca": "l'historial d'execucions de {{dagName}}",
    "de": "den Ausführungsverlauf von {{dagName}}",
    "el": "το ιστορικό εκτελέσεων του {{dagName}}",
    "en": "the run history of {{dagName}}",
    "es": "el historial de ejecuciones de {{dagName}}",
    "fr": "l'historique des exécutions de {{dagName}}",
    "he": "היסטוריית ההרצות של {{dagName}}",
    "hi": "{{dagName}} का रन इतिहास",
    "hu": "{{dagName}} futási előzményei",
    "it": "la cronologia delle esecuzioni di {{dagName}}",
    "ja": "{{dagName}} の実行履歴",
    "ko": "{{dagName}}의 실행 기록",
    "nl": "de rungeschiedenis van {{dagName}}",
    "pl": "historię uruchomień {{dagName}}",
    "pt": "o histórico de execuções de {{dagName}}",
    "ru": "историю запусков {{dagName}}",
    "th": "ประวัติการรันของ {{dagName}}",
    "tr": "{{dagName}} çalıştırma geçmişi",
    "zh-CN": "{{dagName}} 的运行历史",
    "zh-TW": "{{dagName}} 的執行歷史",
}

# The DAG delete dialog of the bundle: the generic dialog called with the
# DAG's display name as resourceName and no deleteButtonText, right after the
# warning string is read. The names are minified, so they are captured.
DIALOG_CALL = re.compile(
    r"(dagActions\.delete\.warning`\)[^;]{0,80};.{0,400}?\(0,c\.jsx\)\((?P<dialog>[\w$]+),\{)"
    r"isDeleting:(?P<deleting>[\w$]+),onClose:(?P<close>[\w$]+),onDelete:(?P<delete>[\w$]+),"
    r"open:(?P<open>[\w$]+),resourceName:(?P<name>[\w$]+),title:(?P<title>[\w$]+),"
    r"warningText:(?P<warning>[\w$]+)\}\)",
    re.S,
)
PATCHED = "deleteButtonText:"


def patch_bundle(bundle_dir):
    """Make the DAG delete dialog say what it does; returns files changed."""
    changed = 0
    for path in sorted(glob.glob(os.path.join(bundle_dir, "index-*.js"))):
        with open(path, encoding="utf-8") as fh:
            src = fh.read()
        m = DIALOG_CALL.search(src)
        if m is None:
            if "dagActions.delete.resource" in src:
                continue  # already patched
            sys.exit(f"FAIL: {path}: the Dag delete dialog call moved; update DIALOG_CALL")
        # The translator of the dialog's own component reads dags.json.
        t = re.search(r"\{t:([\w$]+)\}=rF\(`dags`\)", src[max(0, m.start() - 2500):m.start()])
        if t is None:
            sys.exit(f"FAIL: {path}: no dags translator before the Dag delete dialog")
        tr = t.group(1)
        g = m.groupdict()
        call = (
            f"{m.group(1)}deleteButtonText:{g['title']},isDeleting:{g['deleting']},onClose:{g['close']},"
            f"onDelete:{g['delete']},open:{g['open']},"
            f"resourceName:{tr}(`dagActions.delete.resource`,{{dagName:{g['name']}}}),"
            f"title:{g['title']},warningText:{g['warning']}}})"
        )
        src = src[: m.start()] + call + src[m.end():]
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
        delete = data.get("dagActions", {}).get("delete")
        if not isinstance(delete, dict):
            continue
        button, warning = LABELS.get(locale, LABELS["en"])
        resource = RESOURCES.get(locale, RESOURCES["en"])
        if delete.get("button") == button and delete.get("warning") == warning and delete.get("resource") == resource:
            continue
        delete["button"], delete["warning"], delete["resource"] = button, warning, resource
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
    print(f"relabeled the Dag delete action in {relabel(target)} locales")
    print(f"patched the Dag delete dialog in {patch_bundle(bundle)} bundle files")
