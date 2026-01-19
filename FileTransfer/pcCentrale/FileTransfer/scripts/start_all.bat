@echo off
ECHO.
ECHO Pulizia e avvio dei servizi...
REM Imposta la cartella di lavoro sulla posizione di questo script
cd /D "%~dp0.."

REM Cancella i file di stato/comando per un avvio pulito
IF EXIST config\stations.json (ECHO Trovato file stazioni.) ELSE (ECHO. > config\stations.json)
IF EXIST command_stop.txt (DEL command_stop.txt)
IF EXIST webapp.pid (DEL webapp.pid)
IF EXIST worker.pid (DEL worker.pid)

ECHO Avvio processi in background...
start "WebApp" /B py python\app.py
timeout /t 2 > nul
start "Worker" /B py python\worker.py