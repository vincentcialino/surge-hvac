@echo off
rem Run by Windows Task Scheduler. Appends results to backups\backup-log.txt
cd /d "%~dp0.."
if not exist backups mkdir backups
"C:\Program Files\nodejs\node.exe" scripts\backup-db.mjs >> backups\backup-log.txt 2>&1
