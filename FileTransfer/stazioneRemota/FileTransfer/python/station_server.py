# C:\FileTransfer\python\station_server.py
import os, hashlib, logging, configparser, sys
from fastapi import FastAPI, HTTPException, Security
from fastapi.security import APIKeyHeader
from fastapi.responses import FileResponse, JSONResponse
from pathlib import Path
from pydantic import BaseModel
from typing import List

# --- LETTURA DELLA CONFIGURAZIONE ---
config = configparser.ConfigParser()
config_path = os.path.join(os.path.dirname(__file__), '..', 'config', 'config.ini')
if not os.path.exists(config_path):
    print(f"ERRORE: File di configurazione non trovato in '{config_path}'")
    sys.exit(1)

config.read(config_path)
BASE_DATA_PATH = config.get('StationServer', 'SOURCE_DATA_PATH')
API_KEY = config.get('General', 'API_KEY')
STATION_SERVER_PORT = config.getint('StationServer', 'PORT')
# ------------------------------------

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
app = FastAPI()
os.makedirs(BASE_DATA_PATH, exist_ok=True)

api_key_header = APIKeyHeader(name="X-API-Key")

async def api_key_security(x_api_key: str = Security(api_key_header)):
    if x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Chiave API non valida o mancante")

def calculate_sha256(file_path):
    sha256_hash = hashlib.sha256()
    try:
        with open(file_path, "rb") as f:
            for byte_block in iter(lambda: f.read(4096), b""):
                sha256_hash.update(byte_block)
        return sha256_hash.hexdigest()
    except PermissionError as e:
        logging.warning(f"Permesso negato durante il calcolo hash per {file_path}. Il file è bloccato: {e}")
        raise HTTPException(status_code=423, detail=f"File bloccato: {e}") # 423 Locked
    except Exception as e:
        logging.error(f"Errore imprevisto durante il calcolo hash per {file_path}: {e}")
        raise HTTPException(status_code=500, detail=f"Errore interno: {e}")

def get_safe_path(base_path, relative_path):
    if not relative_path:
        raise HTTPException(status_code=400, detail="Percorso non valido.")
    full_path = Path(os.path.join(base_path, relative_path)).resolve()
    base_path = Path(base_path).resolve()
    if base_path not in full_path.parents and str(full_path) != str(base_path):
        raise HTTPException(status_code=400, detail="Accesso non consentito.")
    return str(full_path)

@app.get("/files", dependencies=[Security(api_key_security)])
def list_files():
    all_files = []
    ignore_files = ['Thumbs.db', '.DS_Store']
    # --- MODIFICA CHIAVE QUI: Aggiunto '.log' alla lista ---
    ignore_extensions = ['.tmp', '.temp', '.bak', '.~', '.log']
    # --- FINE MODIFICA ---
    
    if not os.path.isdir(BASE_DATA_PATH): return {"files": []}
    
    for root, dirs, files in os.walk(BASE_DATA_PATH):
        for name in files:
            if not name or name in ignore_files or any(name.lower().endswith(ext) for ext in ignore_extensions):
                logging.info(f"File ignorato perché nella lista di esclusione: {name}")
                continue
            
            full_path = os.path.join(root, name)
            relative_path = os.path.relpath(full_path, BASE_DATA_PATH)
            if relative_path and relative_path != '.':
                all_files.append(relative_path.replace('\\', '/'))
    return {"files": all_files}

class FolderList(BaseModel):
    folders: List[str]

@app.post("/bulk-delete-folders", dependencies=[Security(api_key_security)])
def bulk_delete_folders(payload: FolderList):
    deleted, failed = [], {}
    for folder_name in payload.folders:
        try:
            folder_path = get_safe_path(BASE_DATA_PATH, folder_name)
            if os.path.isdir(folder_path):
                if not os.listdir(folder_path):
                    os.rmdir(folder_path); deleted.append(folder_name)
                else:
                    failed[folder_name] = "La cartella non è vuota."
            else:
                failed[folder_name] = "Non è una cartella."
        except Exception as e:
            failed[folder_name] = str(e)
    logging.info(f"Cancellazione massiva: {len(deleted)} OK, {len(failed)} fallite.")
    if failed: logging.warning(f"Dettagli fallimenti: {failed}")
    return {"status": "completed", "deleted": deleted, "failed": failed}

@app.get("/download/{filepath:path}", dependencies=[Security(api_key_security)])
def download_file(filepath: str):
    safe_full_path = get_safe_path(BASE_DATA_PATH, filepath)
    if os.path.exists(safe_full_path):
        try:
            return FileResponse(path=safe_full_path, media_type='application/octet-stream', filename=os.path.basename(filepath))
        except Exception as e:
            logging.error(f"Errore durante il download di {safe_full_path}: {e}")
            raise HTTPException(status_code=423, detail=f"File bloccato: {e}")
    raise HTTPException(status_code=404, detail="File not found")

@app.get("/file-hash/{filepath:path}", dependencies=[Security(api_key_security)])
def get_file_hash(filepath: str):
    safe_full_path = get_safe_path(BASE_DATA_PATH, filepath)
    if os.path.exists(safe_full_path):
        return {"filename": filepath, "sha256": calculate_sha256(safe_full_path)}
    raise HTTPException(status_code=404, detail="File not found")

@app.delete("/delete/{filepath:path}", dependencies=[Security(api_key_security)])
def delete_file(filepath: str):
    safe_full_path = get_safe_path(BASE_DATA_PATH, filepath)
    if not os.path.exists(safe_full_path):
        raise HTTPException(status_code=404, detail="File not found")
    try:
        os.remove(safe_full_path)
        logging.info(f"File '{safe_full_path}' cancellato con successo.")
        return {"status": "success", "filename": filepath}
    except OSError as e:
        logging.error(f"Errore OS durante la cancellazione di '{safe_full_path}': {e}")
        raise HTTPException(status_code=403, detail=f"Impossibile cancellare il file. Potrebbe essere bloccato o mancano i permessi. Dettagli: {e}")
    except Exception as e:
        logging.error(f"Errore imprevisto durante la cancellazione di '{safe_full_path}': {e}")
        raise HTTPException(status_code=500, detail=f"Errore del server: {e}")

if __name__ == '__main__':
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=STATION_SERVER_PORT)