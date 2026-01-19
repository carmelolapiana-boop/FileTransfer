@echo off
ECHO Riavvio del Worker in corso...
REM Ora chiama gli altri script specificando la loro posizione
call "%~dp0stop_worker.bat"
timeout /t 3 > nul
call "%~dp0start_worker.bat"