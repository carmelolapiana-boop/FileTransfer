# C:\FileTransfer\python\worker.py
import os
import sys
import requests
import time
import shutil
import hashlib
import json
import sqlite3
import configparser
from datetime import datetime, date, timedelta
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor, wait
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import threading

# --- LETTURA DELLA CONFIGURAZIONE ---
config = configparser.ConfigParser()
config_path = os.path.join(os.path.dirname(__file__), '..', 'config', 'config.ini')
config.read(config_path)

PROJECT_PATH = config.get('General', 'PROJECT_PATH')
API_KEY = config.get('General', 'API_KEY')
BASE_DESTINATION_PATH = config.get('Worker', 'BASE_DESTINATION_PATH')
MAX_WORKERS = config.getint('Worker', 'MAX_WORKERS')
WEB_APP_URL = config.get('WebApp', 'NOTIFY_URL')

DB_FOLDER = os.path.join(PROJECT_PATH, 'data', 'db')
os.makedirs(DB_FOLDER, exist_ok=True)

STATUS_FILE = os.path.join(PROJECT_PATH, 'status.json')
STATIONS_FILE = os.path.join(PROJECT_PATH, 'config', 'stations.json')
PID_FILE = os.path.join(PROJECT_PATH, 'worker.pid')
LAST_RESET_FILE = os.path.join(PROJECT_PATH, 'last_daily_task.txt')
# ------------------------------------

# --- Concurrency / readiness globals ---
DB_READY = False
DB_READY_LOCK = threading.Lock()        # per settare/leggere DB_READY in sicurezza
LOG_BUFFER = deque()                    # buffer per log mentre DB non pronto
LOG_BUFFER_LOCK = threading.Lock()      # lock per buffer
LOG_BUFFER_MAX = 5000                   # dimensione massima buffer (safety)
# ---------------------------------------

def get_current_db_path():
    # usa datetime.now() così il DB cambia a mezzanotte in automatico
    return os.path.join(DB_FOLDER, datetime.now().strftime('history_%Y_%m_%d.db'))

def create_pid_file():
    try:
        with open(PID_FILE, 'w', encoding='ascii') as f:
            f.write(str(os.getpid()))
    except Exception as e:
        with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
            log_f.write(f"{datetime.now()}: Impossibile creare il file PID: {e}\n")

def setup_database():
    """Crea il database giornaliero se non esiste, con gestione errori fatale."""
    db_path = get_current_db_path()
    try:
        conn = sqlite3.connect(db_path, timeout=10)
        cursor = conn.cursor()
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp DATETIME NOT NULL,
                station_name TEXT,
                level TEXT NOT NULL,
                message TEXT NOT NULL,
                filename TEXT,
                filesize_kb REAL
            )
        ''')
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS station_status (
                station_name TEXT PRIMARY KEY,
                current_status TEXT,
                last_contact DATETIME,
                files_today INTEGER DEFAULT 0,
                consecutive_errors INTEGER DEFAULT 0
            )
        ''')
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS folders_to_delete (
                folder_path TEXT PRIMARY KEY,
                station_name TEXT NOT NULL,
                added_timestamp DATETIME NOT NULL
            )
        ''')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_logs_timestamp ON logs(timestamp)')
        conn.commit()
        conn.close()
    except Exception as e:
        with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
            log_f.write(f"{datetime.now()}: ERRORE FATALE (setup_database): {e}\n")
        raise  # Ferma il worker se il DB non è accessibile

def _flush_log_buffer():
    """Trasferisce i log buffered nel DB (chiamare quando DB_READY == True)."""
    global LOG_BUFFER
    # prendi una snapshot atomica del buffer
    with LOG_BUFFER_LOCK:
        items = list(LOG_BUFFER)
        LOG_BUFFER.clear()

    if not items:
        return

    db_path = get_current_db_path()
    try:
        conn = sqlite3.connect(db_path, timeout=10)
        cursor = conn.cursor()
        cursor.executemany(
            'INSERT INTO logs (timestamp, station_name, level, message, filename, filesize_kb) VALUES (?, ?, ?, ?, ?, ?)',
            items
        )
        conn.commit()
        conn.close()
    except Exception as e:
        # se non riesco a scrivere, re-bufferizzo (con lock) e scrivo su worker_error.log
        with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
            log_f.write(f"{datetime.now()}: ERRORE FLUSH LOG BUFFER: {e}\n")
        with LOG_BUFFER_LOCK:
            # reinserisco gli items in testa (fading)
            for it in items:
                if len(LOG_BUFFER) < LOG_BUFFER_MAX:
                    LOG_BUFFER.appendleft(it)

def log_event(station_name, level, message, filename=None, filesize_kb=None):
    """
    Log sicuro: se il DB non è pronto i messaggi vengono bufferizzati e scritti su worker_error.log.
    Quando il DB è pronto, i messaggi buffered vengono flushati.
    """
    timestamp = datetime.now()
    entry = (timestamp, station_name, level, message, filename, filesize_kb)

    with DB_READY_LOCK:
        ready = DB_READY

    if not ready:
        # bufferizza il log e scrive su worker_error.log per persistente visibilità
        with LOG_BUFFER_LOCK:
            if len(LOG_BUFFER) < LOG_BUFFER_MAX:
                LOG_BUFFER.append(entry)
            else:
                # se il buffer è pieno, scarta il più vecchio e aggiungi
                LOG_BUFFER.popleft()
                LOG_BUFFER.append(entry)
        try:
            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                log_f.write(f"{timestamp}: [BUFFERED {level}] {station_name}: {message}\n")
        except Exception:
            pass
        return

    # DB pronto -> scrive direttamente su DB; se fallisce, scrive su worker_error.log
    db_path = get_current_db_path()
    try:
        conn = sqlite3.connect(db_path, timeout=10)
        cursor = conn.cursor()
        cursor.execute(
            'INSERT INTO logs (timestamp, station_name, level, message, filename, filesize_kb) VALUES (?, ?, ?, ?, ?, ?)',
            (timestamp, station_name, level, message, filename, filesize_kb)
        )
        conn.commit()
        conn.close()
    except Exception as e:
        try:
            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                log_f.write(f"{datetime.now()}: ERRORE DB (log_event): {e}\n")
        except Exception:
            pass
        # se non riesco a scrivere su DB, re-bufferizzo il messaggio per tentativo posteriore
        with LOG_BUFFER_LOCK:
            if len(LOG_BUFFER) < LOG_BUFFER_MAX:
                LOG_BUFFER.append(entry)

def update_station_status(station_name, status, error_increment=0):
    """
    Se DB non pronto, scriviamo sul file di errore e ritorniamo.
    (Non bufferizziamo gli aggiornamenti di station_status per semplicità).
    """
    with DB_READY_LOCK:
        ready = DB_READY
    if not ready:
        try:
            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                log_f.write(f"{datetime.now()}: SKIP update_station_status (DB non pronto) {station_name} -> {status}\n")
        except Exception:
            pass
        return

    db_path = get_current_db_path()
    try:
        conn = sqlite3.connect(db_path, timeout=10)
        cursor = conn.cursor()
        cursor.execute("INSERT OR IGNORE INTO station_status (station_name) VALUES (?)", (station_name,))
        if status == "Online":
            cursor.execute("UPDATE station_status SET current_status = 'Online', last_contact = ?, consecutive_errors = 0 WHERE station_name = ?", (datetime.now(), station_name))
        elif status == "Errore":
            cursor.execute("UPDATE station_status SET current_status = 'Errore', last_contact = ?, consecutive_errors = consecutive_errors + ? WHERE station_name = ?", (datetime.now(), error_increment, station_name))
        conn.commit()
        conn.close()
    except Exception as e:
        with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
            log_f.write(f"{datetime.now()}: ERRORE DB (update_station_status): {e}\n")

def increment_station_file_count(station_name):
    with DB_READY_LOCK:
        ready = DB_READY
    if not ready:
        try:
            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                log_f.write(f"{datetime.now()}: SKIP increment_station_file_count (DB non pronto) {station_name}\n")
        except Exception:
            pass
        return

    db_path = get_current_db_path()
    try:
        conn = sqlite3.connect(db_path, timeout=10)
        cursor = conn.cursor()
        cursor.execute("UPDATE station_status SET files_today = files_today + 1 WHERE station_name = ?", (station_name,))
        conn.commit()
        conn.close()
    except Exception as e:
         with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
            log_f.write(f"{datetime.now()}: ERRORE DB (increment_station_file_count): {e}\n")

def schedule_folder_for_deletion(station_name, folder_path):
    with DB_READY_LOCK:
        ready = DB_READY
    if not ready:
        try:
            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                log_f.write(f"{datetime.now()}: SKIP schedule_folder_for_deletion (DB non pronto) {station_name} {folder_path}\n")
        except Exception:
            pass
        return

    db_path = get_current_db_path()
    try:
        conn = sqlite3.connect(db_path, timeout=10)
        cursor = conn.cursor()
        cursor.execute("INSERT OR IGNORE INTO folders_to_delete (folder_path, station_name, added_timestamp) VALUES (?, ?, ?)",
                       (folder_path, station_name, datetime.now()))
        conn.commit()
        conn.close()
    except Exception as e:
        with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
            log_f.write(f"{datetime.now()}: ERRORE DB (schedule_folder): {e}\n")

def run_daily_tasks(session):
    global DB_READY
    today_str = str(date.today())
    last_run_str = ""
    if os.path.exists(LAST_RESET_FILE):
        with open(LAST_RESET_FILE, 'r') as f:
            last_run_str = f.read().strip()

    if today_str != last_run_str:
        # Disabilito temporaneamente l'accesso al DB (tutte le funzioni che dipendono da DB leggeranno DB_READY)
        with DB_READY_LOCK:
            DB_READY = False

        # log su file perché DB non pronto
        try:
            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                log_f.write(f"{datetime.now()}: Eseguo compiti giornalieri: disabilitato DB_READY\n")
        except Exception:
            pass

        # --- Cancella il DB del giorno precedente (migliorato) ---
        try:
            yesterday = date.today() - timedelta(days=1)
            expected_name = yesterday.strftime('history_%Y_%m_%d')
            deleted_any = False

            if not os.path.isdir(DB_FOLDER):
                with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                    log_f.write(f"{datetime.now()}: DB_FOLDER non esiste: {DB_FOLDER}\n")
            else:
                for fname in os.listdir(DB_FOLDER):
                    if expected_name in fname:
                        old_db_path = os.path.join(DB_FOLDER, fname)
                        try:
                            # prova ad aprire e chiudere per rilasciare eventuali handle
                            try:
                                tmp_conn = sqlite3.connect(old_db_path, timeout=1)
                                tmp_conn.close()
                            except Exception:
                                pass

                            os.remove(old_db_path)
                            deleted_any = True
                            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                                log_f.write(f"{datetime.now()}: Database del giorno precedente ({fname}) cancellato.\n")
                        except Exception as e:
                            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                                log_f.write(f"{datetime.now()}: Impossibile cancellare {fname}: {e}\n")
            if not deleted_any:
                with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                    log_f.write(f"{datetime.now()}: Nessun database del giorno precedente trovato con pattern '{expected_name}' in {DB_FOLDER}.\n")
        except Exception as e:
            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                log_f.write(f"{datetime.now()}: Errore durante cancellazione db vecchio: {e}\n")
        # --- Fine cancellazione ---

        # --- Inizializza il DB di oggi (crea tabelle) ---
        try:
            setup_database()
        except Exception as e:
            # se setup fallisce, teniamo DB_READY False e scriviamo l'errore
            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                log_f.write(f"{datetime.now()}: setup_database() fallito: {e}\n")
            # non proseguiamo con reset/pulizia: riabilitare o lasciare DB non pronto per retry successivo
            return

        # DB pronto -> abilitiamo l'uso del DB e flushiamo i log buffered
        with DB_READY_LOCK:
            DB_READY = True

        # flush buffer dei log
        try:
            _flush_log_buffer()
        except Exception as e:
            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                log_f.write(f"{datetime.now()}: Errore flush_log_buffer: {e}\n")

        db_path = get_current_db_path()  # DB di oggi

        try:
            # --- Reset contatori files_today ---
            try:
                conn = sqlite3.connect(db_path, timeout=10)
                cursor = conn.cursor()
                cursor.execute("UPDATE station_status SET files_today = 0")
                conn.commit()
                conn.close()
                log_event(None, "INFO", "Reset contatori 'files_today' eseguito con successo.")
            except Exception as e:
                log_event(None, "ERROR", f"Errore durante reset files_today: {e}")
            # --- Fine reset contatori ---

            # --- Pulizia cartelle vecchie ---
            try:
                conn_read = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=10)
                cursor_read = conn_read.cursor()
                cursor_read.execute("SELECT folder_path, station_name FROM folders_to_delete WHERE DATE(added_timestamp) < DATE('now', 'localtime')")
                folders_to_process = cursor_read.fetchall()
                conn_read.close()
            except Exception as e:
                log_event(None, "ERROR", f"Errore lettura folders_to_delete: {e}")
                folders_to_process = []

            if folders_to_process:
                folders_by_station = defaultdict(list)
                for path, name in folders_to_process:
                    folders_by_station[name].append(path)

                stations_map = {s['name']: s['url'] for s in load_stations()}

                for station_name, folders in folders_by_station.items():
                    if station_name in stations_map:
                        station_url = stations_map[station_name]
                        headers = {"X-API-Key": API_KEY}
                        try:
                            log_event(station_name, "INFO", f"Invio richiesta di cancellazione per {len(folders)} cartelle vecchie...")
                            response = session.post(f"{station_url}/bulk-delete-folders", json={"folders": folders}, timeout=60, headers=headers)
                            if response.status_code == 200:
                                deleted_folders = response.json().get("deleted", [])
                                if deleted_folders:
                                    conn_write = sqlite3.connect(db_path, timeout=10)
                                    cursor_write = conn_write.cursor()
                                    cursor_write.executemany("DELETE FROM folders_to_delete WHERE folder_path = ?", [(f,) for f in deleted_folders])
                                    conn_write.commit()
                                    conn_write.close()
                                    log_event(station_name, "SUCCESS", f"Cancellate {len(deleted_folders)} cartelle sorgente vecchie.")
                            else:
                                log_event(station_name, "WARNING", f"Il server ha risposto con errore durante la cancellazione massiva: {response.text}")
                        except Exception as e:
                            log_event(station_name, "ERROR", f"Errore durante la richiesta di cancellazione massiva: {e}")

            # Aggiorna file LAST_RESET_FILE
            with open(LAST_RESET_FILE, 'w') as f:
                f.write(today_str)
        except Exception as e:
            with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                log_f.write(f"{datetime.now()}: ERRORE FATALE worker (run_daily_tasks): {e}\n")

def create_retry_session():
    session = requests.Session()
    retry_strategy = Retry(total=3, backoff_factor=1, status_forcelist=[500, 502, 503, 504], allowed_methods=["HEAD", "GET", "POST", "DELETE"])
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session

def update_status(status, message=""):
    try:
        with open(STATUS_FILE, 'w') as f:
            json.dump({'status': status, 'timestamp': datetime.now().isoformat(), 'message': message}, f)
    except Exception as e:
        log_event(None, "ERROR", f"Impossibile aggiornare il file di stato: {e}")

def load_stations():
    try:
        with open(STATIONS_FILE, 'r') as f:
            return json.load(f)
    except:
        return []

def calculate_local_sha256(file_path):
    sha256_hash = hashlib.sha256()
    try:
        with open(file_path, "rb") as f:
            for byte_block in iter(lambda: f.read(4096), b""):
                sha256_hash.update(byte_block)
        return sha256_hash.hexdigest()
    except:
        return None

def process_station(station, session):
    station_name = station.get("name", "N/D")
    station_url = station.get("url", "")
    location = station.get("location", "Sconosciuta")
    delete_enabled = station.get("delete_enabled", False)

    if not station_url:
        log_event(station_name, "ERROR", "Configurazione stazione incompleta.")
        return

    headers = {"X-API-Key": API_KEY}
    log_event(station_name, "INFO", f"--- Inizio controllo (Località: {location}, Cancellazione: {delete_enabled}) ---")

    try:
        response = session.get(f"{station_url}/files", timeout=20, headers=headers)
        response.raise_for_status()
        files_to_download = response.json().get("files", [])

        update_station_status(station_name, "Online")

        if not files_to_download:
            log_event(station_name, "INFO", "Nessun file nuovo.")
            return

        processed_source_folders = set()
        for relative_filepath in files_to_download:
            if not relative_filepath or not isinstance(relative_filepath, str):
                continue
            filename = os.path.basename(relative_filepath)
            if not filename or filename == '.':
                continue

            try:
                source_folder_full = os.path.dirname(relative_filepath).replace('\\', '/').split('/')[0]
                if source_folder_full:
                    processed_source_folders.add(source_folder_full)

                original_date = datetime.strptime(source_folder_full[:6], '%y%m%d')
                year, month, day_folder = original_date.strftime('%Y'), original_date.strftime('%m'), source_folder_full[:6]
            except (ValueError, IndexError):
                now = datetime.now()
                year, month, day_folder = now.strftime('%Y'), now.strftime('%m'), now.strftime('%y%m%d')

            destination_path = os.path.join(BASE_DESTINATION_PATH, location, station_name, year, month, day_folder)
            os.makedirs(destination_path, exist_ok=True)
            final_dest_path = os.path.join(destination_path, filename)

            if os.path.exists(final_dest_path):
                log_event(station_name, "INFO", "File già presente a destinazione, salto.", filename)
                continue

            tmp_dest_path = final_dest_path + ".tmp"

            try:
                response_hash = session.get(f"{station_url}/file-hash/{relative_filepath}", timeout=30, headers=headers)
                response_hash.raise_for_status()
                original_hash = response_hash.json()["sha256"]
                with session.get(f"{station_url}/download/{relative_filepath}", stream=True, timeout=120, headers=headers) as r:
                    r.raise_for_status()
                    with open(tmp_dest_path, 'wb') as f:
                        shutil.copyfileobj(r.raw, f)

                filesize_kb = round(os.path.getsize(tmp_dest_path) / 1024, 2)
                local_hash = calculate_local_sha256(tmp_dest_path)

                if original_hash and original_hash == local_hash:
                    shutil.move(tmp_dest_path, final_dest_path)

                    if delete_enabled:
                        response_delete = session.delete(f"{station_url}/delete/{relative_filepath}", timeout=30, headers=headers)
                        response_delete.raise_for_status()
                        log_event(station_name, "SUCCESS", f"File SPOSTATO in '{destination_path}'.", filename, filesize_kb)
                    else:
                        log_event(station_name, "SUCCESS", f"File COPIATO in '{destination_path}'. (Cancellazione disabilitata)", filename, filesize_kb)

                    increment_station_file_count(station_name)
                else:
                    log_event(station_name, "ERROR", "ERRORE INTEGRITÀ.", filename)
                    os.remove(tmp_dest_path)
            except Exception as e:
                log_event(station_name, "ERROR", f"Errore processo file: {e}", filename)
                if os.path.exists(tmp_dest_path):
                    os.remove(tmp_dest_path)

        if delete_enabled:
            for folder in processed_source_folders:
                schedule_folder_for_deletion(station_name, folder)

    except Exception as e:
        log_event(station_name, "CRITICAL", f"Errore critico stazione: {e}")
        update_station_status(station_name, "Errore", error_increment=1)

if __name__ == "__main__":
    create_pid_file()

    # All'avvio, DB_READY = False; creiamo DB e poi abilitiamo DB
    with DB_READY_LOCK:
        DB_READY = False

    try:
        setup_database()  # Crea il DB del giorno se non esiste
    except Exception as e:
        with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
            log_f.write(f"{datetime.now()}: setup_database() fallito all'avvio: {e}\n")
        # esci: non ha senso continuare se il DB non può essere creato
        sys.exit(1)

    # abilita DB e flush buffer (probabilmente vuoto in avvio)
    with DB_READY_LOCK:
        DB_READY = True
    _flush_log_buffer()

    log_event(None, "INFO", "Servizio avviato in modalità parallela.")
    update_status("running", "Servizio avviato.")
    session = create_retry_session()

    try:
        while True:
            # assicurati che il DB del giorno esista - disabilitiamo temporaneamente DB_READY
            with DB_READY_LOCK:
                DB_READY = False
            try:
                setup_database()
            except Exception as e:
                with open(os.path.join(PROJECT_PATH, 'worker_error.log'), 'a') as log_f:
                    log_f.write(f"{datetime.now()}: setup_database() fallito nel ciclo: {e}\n")
                # riproviamo al prossimo ciclo
            finally:
                with DB_READY_LOCK:
                    DB_READY = True
                _flush_log_buffer()

            run_daily_tasks(session)

            stations = load_stations()
            if stations:
                log_event(None, "INFO", f"====== Inizio ciclo per {len(stations)} stazioni ======")
                with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
                    futures = {executor.submit(process_station, s, session) for s in stations}
                    while futures:
                        done, futures = wait(futures, timeout=30)
                        update_status("running", f"In elaborazione... {len(futures)} stazioni rimanenti.")
                log_event(None, "INFO", "====== Ciclo parallelo completato. ======")
            else:
                log_event(None, "INFO", "Nessuna stazione configurata.")

            update_status("idle", "In attesa del prossimo ciclo.")
            for _ in range(60):
                time.sleep(1)
                update_status("idle", "In attesa del prossimo ciclo.")

    finally:
        log_event(None, "INFO", "Servizio fermato.")
        update_status("stopped", "Fermato.")
        if os.path.exists(PID_FILE):
            os.remove(PID_FILE)
