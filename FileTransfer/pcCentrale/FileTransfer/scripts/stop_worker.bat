@echo off
cd /D "%~dp0.."
IF NOT EXIST worker.pid (
    ECHO Worker non in esecuzione.
    exit /b
)
for /f %%p in (worker.pid) do (
    ECHO Arresto del Worker con PID: %%p...
    taskkill /PID %%p /F /T > nul
)
timeout /t 2 > nul
IF EXIST worker.pid (DEL worker.pid)
ECHO Worker arrestato.