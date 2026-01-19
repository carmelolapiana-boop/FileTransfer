@echo off
cd /D "%~dp0.."
IF NOT EXIST worker.pid (
    start "Worker" /B py python\worker.py
)