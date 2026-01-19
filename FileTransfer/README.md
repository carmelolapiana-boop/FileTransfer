Sistema Centralizzato di Trasferimento File e Monitoraggio (FLAME Network)

Questo repository contiene il codice sorgente per il sistema di trasferimento dati e monitoraggio sviluppato per la rete di stazioni FLAME dell'INGV (Osservatorio Etneo).

Il sistema è composto da un'architettura client-server per garantire l'integrità dei dati e il monitoraggio in tempo reale delle stazioni remote.

Struttura del Progetto

app.py: Web Dashboard (Flask) per il monitoraggio visivo.

worker.py: Servizio in background che gestisce il download e la verifica hash dei file.

station_server.py: Script leggero (FastAPI) da installare sulle stazioni remote.

config/: Contiene i file di configurazione (config.ini, stations.json).

templates/ & static/: File HTML/CSS per l'interfaccia web.

Requisiti

Python 3.9+

Windows 10/11 o Windows Server

Installazione

Clonare il repository:

git clone [https://github.com/carmelolapiana-boop/FileTransfer.git](https://github.com/carmelolapiana-boop/FileTransfer.git)
cd FileTransfer


Creare un virtual environment:

python -m venv venv
.\venv\Scripts\activate


Installare le dipendenze:

pip install -r requirements.txt


Configurazione:

Rinominare o modificare config/config.ini inserendo le proprie API KEY e percorsi.

Aggiornare config/stations.json con la lista delle stazioni reali.

Esecuzione

Per avviare il sistema completo (Worker + Dashboard):

python scripts/start_all.bat


Autori

Carmelo La Piana (INGV)

Gaetano Mazzaglia

Paolo Principato

Rapporto Tecnico INGV - Gennaio 2026