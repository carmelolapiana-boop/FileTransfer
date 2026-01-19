@echo off
CD /D C:\ProgettoCopiaFile

ECHO.
ECHO Avvio dei servizi...

REM Avvia l'interfaccia web se non è già in esecuzione
tasklist /FI "IMAGENAME eq python.exe" /FI "WINDOWTITLE eq WebApp" | find /I "python.exe" > nul
IF ERRORLEVEL 1 (
    ECHO Avvio WebApp...
    start "WebApp" /min py app.py
) ELSE (
    ECHO WebApp gia' in esecuzione.
)

REM Avvia il worker se non è già in esecuzione
tasklist /FI "IMAGENAME eq python.exe" /FI "WINDOWTITLE eq Worker" | find /I "python.exe" > nul
IF ERRORLEVEL 1 (
    ECHO Avvio Worker...
    start "Worker" /min py worker.py
) ELSE (
    ECHO Worker gia' in esecuzione.
)