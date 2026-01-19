@echo off
ECHO.
ECHO Arresto dei servizi tramite PID...
cd /D "%~dp0.."

IF EXIST worker.pid (
    for /f %%p in (worker.pid) do (
        ECHO Trovato Worker con PID: %%p. Arresto in corso...
        taskkill /PID %%p /F /T
    )
    DEL worker.pid
) ELSE (ECHO Worker non in esecuzione.)

IF EXIST webapp.pid (
    for /f %%p in (webapp.pid) do (
        ECHO Trovata WebApp con PID: %%p. Arresto in corso...
        taskkill /PID %%p /F /T
    )
    DEL webapp.pid
) ELSE (ECHO WebApp non in esecuzione.)

ECHO.
ECHO Processi terminati.
pause