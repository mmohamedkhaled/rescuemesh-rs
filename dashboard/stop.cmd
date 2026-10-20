@echo off
cd /d "%~dp0.."
python dashboard\launcher.py --stop
if errorlevel 1 pause
