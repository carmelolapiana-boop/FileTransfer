# C:\FileTransfer\python\app.py
import os, sys, json, time, subprocess, sqlite3, configparser
from flask import Flask, render_template, request, jsonify
from datetime import datetime, timedelta, date

# --- LETTURA DELLA CONFIGURAZIONE ---
config = configparser.ConfigParser()
config_path = os.path.join(os.path.dirname(__file__), '..', 'config', 'config.ini')
config.read(config_path)

PROJECT_PATH = config.get('General', 'PROJECT_PATH')
WEBAPP_PORT = config.getint('WebApp', 'PORT')

DB_FOLDER = os.path.join(PROJECT_PATH, 'data', 'db')
STATIONS_FILE = os.path.join(PROJECT_PATH, 'config', 'stations.json')
STATUS_FILE = os.path.join(PROJECT_PATH, 'status.json')
PID_FILE = os.path.join(PROJECT_PATH, 'webapp.pid')
WORKER_PID_FILE = os.path.join(PROJECT_PATH, 'worker.pid')
# ------------------------------------

def create_pid_file():
    """Crea il file PID della webapp"""
    try:
        with open(PID_FILE, 'w', encoding='ascii') as f:
            f.write(str(os.getpid()))
    except Exception as e:
        print(f"ERRORE: Impossibile creare il file PID: {e}")

app = Flask(__name__)
app.template_folder = os.path.join(os.path.dirname(__file__), 'templates')

# --- FUNZIONI DATABASE ---
def get_current_db_path():
    """Restituisce il percorso del database giornaliero (es. history_2025_11_12.db)."""
    return os.path.join(DB_FOLDER, datetime.now().strftime('history_%Y_%m_%d.db'))

def db_query(db_path, query, params=()):
    """Esegue query in sola lettura sul database, restituendo i risultati o [] se errore."""
    try:
        if not os.path.exists(db_path):
            return []
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=10)
        cursor = conn.cursor()
        cursor.execute(query, params)
        rows = cursor.fetchall()
        conn.close()
        return rows
    except Exception as e:
        print(f"Errore DB in lettura: {e}")
        return []

# --- ROUTE PRINCIPALE ---
@app.route('/')
def index():
    return render_template('index.html')

# --- DASHBOARD DATA ---
@app.route('/dashboard-data')
def dashboard_data():
    """Restituisce tutti i dati della dashboard (solo dal DB giornaliero)."""
    try:
        db_path = get_current_db_path()

        # Stato del worker
        worker_status = {'status': 'stopped', 'message': 'Servizio non avviato.'}
        if os.path.exists(WORKER_PID_FILE):
            try:
                with open(STATUS_FILE, 'r') as f:
                    status_data = json.load(f)
                    last_heartbeat = datetime.fromisoformat(status_data['timestamp'])
                    if datetime.now() - last_heartbeat < timedelta(minutes=3):
                        worker_status = status_data
                    else:
                        worker_status.update({'message': 'Nessun battito recente. Bloccato?', 'status': 'stopped'})
            except:
                worker_status['message'] = 'In avvio...'

        # Statistiche giornaliere
        today_stats_q = db_query(
            db_path,
            "SELECT COUNT(filename), SUM(filesize_kb) "
            "FROM logs WHERE level='SUCCESS' AND filename IS NOT NULL "
            "AND DATE(timestamp)=DATE('now','localtime')"
        )
        files_today = (today_stats_q[0][0] if today_stats_q and today_stats_q[0] else 0) or 0
        size_today_kb = (today_stats_q[0][1] if today_stats_q and today_stats_q[0] else 0) or 0

        errors_today_q = db_query(
            db_path,
            "SELECT COUNT(*) FROM logs WHERE level IN ('ERROR','CRITICAL') "
            "AND DATE(timestamp)=DATE('now','localtime')"
        )
        errors_today = (errors_today_q[0][0] if errors_today_q and errors_today_q[0] else 0) or 0

        # Stato delle stazioni
        station_status_q = db_query(
            db_path,
            "SELECT station_name, current_status, last_contact, files_today, consecutive_errors "
            "FROM station_status"
        )
        status_map = {
            name: {'status': status, 'last_contact': ts, 'files_today': count, 'errors': err_count}
            for name, status, ts, count, err_count in station_status_q
        }

        configured_stations_list = []
        try:
            with open(STATIONS_FILE, 'r') as f:
                configured_stations_list = json.load(f)
        except:
            pass

        station_statuses = []
        for station in configured_stations_list:
            name = station['name']
            location = station.get('location', 'Sconosciuta')
            if name in status_map:
                info = status_map[name]
                final_status = info['status']
                if info['errors'] >= 5:
                    final_status = 'Offline'
                station_statuses.append({
                    "name": name,
                    "location": location,
                    "last_contact": info['last_contact'].split('.')[0] if info['last_contact'] else 'N/A',
                    "status": final_status,
                    "files_today": info['files_today']
                })
            else:
                station_statuses.append({
                    "name": name,
                    "location": location,
                    "last_contact": "Mai",
                    "status": "Sconosciuto",
                    "files_today": 0
                })

        # Ultimi log
        last_transfers_raw = db_query(
            db_path,
            "SELECT timestamp, station_name, filename, filesize_kb "
            "FROM logs WHERE level='SUCCESS' AND filename IS NOT NULL "
            "ORDER BY id DESC LIMIT 5"
        )
        last_transfers = [(r[0].split('.')[0], r[1], r[2], r[3]) for r in last_transfers_raw]

        last_errors_raw = db_query(
            db_path,
            "SELECT timestamp, station_name, level, message, filename "
            "FROM logs WHERE level IN ('ERROR','CRITICAL') "
            "ORDER BY id DESC LIMIT 5"
        )
        last_errors = [(r[0].split('.')[0], r[1], r[2], r[3], r[4]) for r in last_errors_raw]

        full_log_rows_raw = db_query(
            db_path,
            "SELECT timestamp, station_name, level, message, filename "
            "FROM logs ORDER BY id DESC LIMIT 50"
        )
        full_log_rows = [(r[0].split('.')[0], r[1], r[2], r[3], r[4]) for r in full_log_rows_raw]

        return jsonify({
            'worker_status': worker_status,
            'stats': {
                'files_today': files_today,
                'size_today_mb': round(size_today_kb / 1024, 2),
                'errors_today': errors_today
            },
            'station_statuses': station_statuses,
            'last_transfers': last_transfers,
            'last_errors': last_errors,
            'full_log': full_log_rows
        })

    except Exception as e:
        print(f"ERRORE GRAVE in /dashboard-data: {e}")
        return jsonify({'error': f"Errore interno del server: {e}"}), 500

# --- CONFIGURAZIONE STAZIONI ---
def read_stations():
    try:
        with open(STATIONS_FILE, 'r') as f:
            return json.load(f)
    except:
        return []

def write_stations(stations_data):
    with open(STATIONS_FILE, 'w') as f:
        json.dump(stations_data, f, indent=4)

@app.route('/config')
def config_route():
    return jsonify(read_stations())

@app.route('/save', methods=['POST'])
def save():
    try:
        write_stations(request.get_json())
        return jsonify({'status': 'success', 'message': 'Configurazione salvata!'})
    except Exception as e:
        return jsonify({'status': 'error', 'message': f'Errore salvataggio: {e}'}), 500

# --- CONTROLLO WORKER ---
@app.route('/control/<action>')
def control(action):
    scripts_path = os.path.join(PROJECT_PATH, 'scripts')
    actions = {
        'stop': 'stop_worker.bat',
        'start': 'start_worker.bat',
        'restart': 'restart_worker.bat'
    }
    script = actions.get(action)
    if not script:
        return jsonify({"status": "error", "message": "Azione non valida"})

    script_path = os.path.join(scripts_path, script)
    if os.path.exists(script_path):
        subprocess.Popen(script_path, shell=True, creationflags=subprocess.CREATE_NO_WINDOW)
        if action != "stop":
            status = {"status": "running", "message": "In avvio...", "timestamp": datetime.now().isoformat()}
            with open(STATUS_FILE, 'w') as f:
                json.dump(status, f)
        return jsonify({"status": "success", "message": f"Comando di {action} inviato."})
    return jsonify({"status": "error", "message": "Script non trovato"})

# --- AVVIO SERVER ---
if __name__ == '__main__':
    create_pid_file()
    from waitress import serve
    serve(app, host='0.0.0.0', port=WEBAPP_PORT)
