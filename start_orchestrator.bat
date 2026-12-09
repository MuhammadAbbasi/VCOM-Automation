@echo off
title SCADA VCOM Server Control

:: Set Working Directory
cd /d "c:\Users\opnc\Desktop\SCADA VCOM Automation\VCOM Automation"

:: Create logs directory if missing
if not exist "logs" mkdir "logs"

:START_SERVER
cls
echo =======================================================================
echo              MAZARA SCADA VCOM AUTOMATION SERVER LAUNCHER              
echo =======================================================================
echo  Project Path : %CD%
echo  Python Path  : C:\Python314\python.exe
echo  Started At   : %DATE% %TIME%
echo =======================================================================
echo  Services Included:
echo    1. Dashboard UI     (http://127.0.0.1:8080)
echo    2. Watchdog System  (processor_watchdog_final.py)
echo    3. Extraction Engine(vcom_monitor.py)
echo    4. Telegram Bot     (telegram_bot.py)
echo    5. Ticket Engine    (odoo_ticket_engine.py)
echo =======================================================================
echo  [IMPORTANT] Keep this console window open while the server is running.
echo  [IMPORTANT] To stop the server cleanly, press Ctrl+C or close window.
echo =======================================================================
echo.

:: Launch Python Orchestrator
C:\Python314\python.exe -u run_monitor.py

set EXIT_CODE=%ERRORLEVEL%
echo.
echo =======================================================================
echo  [ORCHESTRATOR STOPPED] Exit Code: %EXIT_CODE% at %TIME%
echo =======================================================================

:: Log stop event
echo [%DATE% %TIME%] Orchestrator stopped with exit code %EXIT_CODE% >> logs\auto_restart.log

echo  The SCADA server has stopped.
echo  Auto-restarting in 5 seconds... Press Ctrl+C to cancel auto-restart.
echo =======================================================================
timeout /t 5

echo.
echo Restarting SCADA VCOM Server...
goto START_SERVER

