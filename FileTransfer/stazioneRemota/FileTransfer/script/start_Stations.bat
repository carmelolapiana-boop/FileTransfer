@echo off
start "Stazione A" /B cmd /c call "%~dp0start_station_server_A.bat"
start "Stazione B" /B cmd /c call "%~dp0start_station_server_B.bat"