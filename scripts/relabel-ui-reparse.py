#!/usr/bin/env python3
"""Say why the Airflow UI's Reparse Dag button does nothing in Dexaflow.

The bundled UI's Reparse Dag button calls PUT /api/v2/parseDagFile/{token}.
Airflow re-reads the DAG file then; Dexaflow has no DAG file on the server to
re-read (a DAG is the dag.json a deploy registered, and dexaflow local
registers again on every save), so the route answers 409 (#2909). The UI
shows its own error toast for any failure, "Dag parsing request failed",
which reads as a broken server. Each shipped locale's
`parse.toaster.error.title` and `parse.toaster.error.description` in dag.json
are replaced with text that says how a Dag changes instead.

`make fetch-airflow-ui` runs this after extracting a new bundle (through
`make rebrand-ui`), and internal/ui's TestReparseSaysHowADagChanges fails if
an upgrade dropped the label. Running it twice changes nothing.

Usage: scripts/relabel-ui-reparse.py [<locales-dir>]
"""

import glob
import json
import os
import sys

DEFAULT_DIR = "internal/ui/assets/i18n/locales"

DEPLOY = "dexaflow deploy"
LOCAL = "dexaflow local"

# locale -> (title, description). The commands stay in English.
LABELS = {
    "en": (
        "Nothing to reparse",
        f"Dexaflow has no Dag file to reparse. A Dag changes when a new version is "
        f"deployed ({DEPLOY}); {LOCAL} reloads a Dag each time its files are saved.",
    ),
    "ar": (
        "لا يوجد ما يُعاد تحليله",
        f"لا يحتوي Dexaflow على ملف Dag لإعادة تحليله. يتغير الDag عند نشر إصدار "
        f"جديد ({DEPLOY})؛ ويعيد {LOCAL} تحميل الDag في كل مرة تُحفظ فيها ملفاته.",
    ),
    "ca": (
        "No hi ha res per tornar a analitzar",
        f"Dexaflow no té cap fitxer de Dag per tornar a analitzar. Un Dag canvia quan "
        f"es desplega una versió nova ({DEPLOY}); {LOCAL} recarrega un Dag cada cop "
        "que se'n desen els fitxers.",
    ),
    "de": (
        "Nichts neu zu parsen",
        f"Dexaflow hat keine Dag-Datei zum erneuten Parsen. Ein Dag ändert sich, wenn "
        f"eine neue Version bereitgestellt wird ({DEPLOY}); {LOCAL} lädt einen Dag "
        "bei jedem Speichern seiner Dateien neu.",
    ),
    "el": (
        "Τίποτα για επανανάλυση",
        f"Το Dexaflow δεν έχει αρχείο Dag για επανανάλυση. Ένα Dag αλλάζει όταν "
        f"αναπτύσσεται νέα έκδοση ({DEPLOY}); το {LOCAL} φορτώνει ξανά ένα Dag κάθε "
        "φορά που αποθηκεύονται τα αρχεία του.",
    ),
    "es": (
        "Nada que volver a analizar",
        f"Dexaflow no tiene un archivo de Dag que volver a analizar. Un Dag cambia "
        f"cuando se despliega una nueva versión ({DEPLOY}); {LOCAL} recarga un Dag "
        "cada vez que se guardan sus archivos.",
    ),
    "fr": (
        "Rien à réanalyser",
        f"Dexaflow n'a pas de fichier de Dag à réanalyser. Un Dag change quand une "
        f"nouvelle version est déployée ({DEPLOY}) ; {LOCAL} recharge un Dag à chaque "
        "enregistrement de ses fichiers.",
    ),
    "he": (
        "אין מה לנתח מחדש",
        f"ל-Dexaflow אין קובץ Dag לניתוח מחדש. Dag משתנה כאשר נפרסת גרסה חדשה "
        f"({DEPLOY}); {LOCAL} טוען Dag מחדש בכל שמירה של הקבצים שלו.",
    ),
    "hi": (
        "दोबारा पार्स करने के लिए कुछ नहीं",
        f"Dexaflow में दोबारा पार्स करने के लिए कोई Dag फ़ाइल नहीं है। नया संस्करण "
        f"डिप्लॉय होने पर Dag बदलता है ({DEPLOY}); {LOCAL} हर बार फ़ाइलें सहेजने पर "
        "Dag को फिर से लोड करता है।",
    ),
    "hu": (
        "Nincs mit újraelemezni",
        f"A Dexaflow-ban nincs újraelemezhető Dag-fájl. Egy Dag akkor változik, ha új "
        f"verziót telepítenek ({DEPLOY}); a {LOCAL} minden mentéskor újratölti a Dag-ot.",
    ),
    "it": (
        "Niente da rianalizzare",
        f"Dexaflow non ha un file di Dag da rianalizzare. Un Dag cambia quando viene "
        f"distribuita una nuova versione ({DEPLOY}); {LOCAL} ricarica un Dag ogni volta "
        "che i suoi file vengono salvati.",
    ),
    "ja": (
        "再解析するものはありません",
        f"Dexaflow には再解析する Dag ファイルがありません。Dag は新しいバージョンを"
        f"デプロイしたときに変わります（{DEPLOY}）。{LOCAL} はファイルを保存するたびに "
        "Dag を再読み込みします。",
    ),
    "ko": (
        "다시 파싱할 항목이 없습니다",
        f"Dexaflow에는 다시 파싱할 Dag 파일이 없습니다. Dag은 새 버전을 배포할 때 "
        f"바뀝니다({DEPLOY}). {LOCAL} 은(는) 파일을 저장할 때마다 Dag을 다시 불러옵니다.",
    ),
    "nl": (
        "Niets om opnieuw te parsen",
        f"Dexaflow heeft geen Dag-bestand om opnieuw te parsen. Een Dag verandert "
        f"wanneer een nieuwe versie wordt uitgerold ({DEPLOY}); {LOCAL} laadt een Dag "
        "opnieuw telkens als de bestanden worden opgeslagen.",
    ),
    "pl": (
        "Nie ma czego ponownie parsować",
        f"Dexaflow nie ma pliku Daga do ponownego parsowania. Dag zmienia się po "
        f"wdrożeniu nowej wersji ({DEPLOY}); {LOCAL} przeładowuje Daga przy każdym "
        "zapisaniu jego plików.",
    ),
    "pt": (
        "Nada para reanalisar",
        f"O Dexaflow não tem um arquivo de Dag para reanalisar. Um Dag muda quando "
        f"uma nova versão é implantada ({DEPLOY}); o {LOCAL} recarrega o Dag sempre "
        "que os arquivos dele são salvos.",
    ),
    "ru": (
        "Нечего перечитывать",
        f"В Dexaflow нет файла Dag для повторного разбора. Dag меняется при "
        f"развертывании новой версии ({DEPLOY}); {LOCAL} перезагружает Dag при "
        "каждом сохранении его файлов.",
    ),
    "th": (
        "ไม่มีอะไรให้แยกวิเคราะห์ใหม่",
        f"Dexaflow ไม่มีไฟล์ Dag ให้แยกวิเคราะห์ใหม่ Dag จะเปลี่ยนเมื่อมีการ deploy "
        f"เวอร์ชันใหม่ ({DEPLOY}) และ {LOCAL} จะโหลด Dag ใหม่ทุกครั้งที่บันทึกไฟล์",
    ),
    "tr": (
        "Yeniden ayrıştırılacak bir şey yok",
        f"Dexaflow'da yeniden ayrıştırılacak bir Dag dosyası yok. Bir Dag, yeni bir "
        f"sürüm dağıtıldığında değişir ({DEPLOY}); {LOCAL} dosyaları her "
        "kaydedildiğinde Dag'ı yeniden yükler.",
    ),
    "zh-CN": (
        "无需重新解析",
        f"Dexaflow 没有可重新解析的 Dag 文件。部署新版本时 Dag 才会变化（{DEPLOY}）；"
        f"{LOCAL} 会在每次保存文件时重新加载 Dag。",
    ),
    "zh-TW": (
        "無需重新解析",
        f"Dexaflow 沒有可重新解析的 Dag 檔案。部署新版本時 Dag 才會變更（{DEPLOY}）；"
        f"{LOCAL} 會在每次儲存檔案時重新載入 Dag。",
    ),
}


def relabel(locales_dir):
    changed = 0
    for path in sorted(glob.glob(os.path.join(locales_dir, "*", "dag.json"))):
        locale = os.path.basename(os.path.dirname(path))
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        error = data.get("parse", {}).get("toaster", {}).get("error")
        if not isinstance(error, dict):
            continue
        title, description = LABELS.get(locale, LABELS["en"])
        if error.get("title") == title and error.get("description") == description:
            continue
        error["title"], error["description"] = title, description
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
        changed += 1
    return changed


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_DIR
    if not os.path.isdir(target):
        sys.exit(f"FAIL: {target} is not a directory")
    print(f"relabeled the Reparse Dag error in {relabel(target)} locales")
