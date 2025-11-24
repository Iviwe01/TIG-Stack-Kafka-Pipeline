@echo off
cd /d "%~dp0"
:loop
python generate_transactions.py
timeout /t 2 /nobreak
goto loop
