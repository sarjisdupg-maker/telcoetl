@echo off
setlocal enabledelayedexpansion
title ETL Pipeline Interactive Starter

:MENU
cls
echo ======================================================
echo           ETL PIPELINE INTERACTIVE STARTER
echo ======================================================
echo.
echo 1. Process Single CSV File
echo 2. Batch Process Directory
echo 3. Exit
echo.
set /p CHOICE="Select an option (1-3): "

if "%CHOICE%"=="1" goto SINGLE
if "%CHOICE%"=="2" goto BATCH
if "%CHOICE%"=="3" exit
goto MENU

:SINGLE
echo.
echo --- Single File Mode ---
set /p CSV_FILE="Enter path to CSV file: "
set /p TABLE_NAME="Enter target table name: "
echo.
echo Select strategy:
echo 1. MODERN (Row-by-row, safer)
echo 2. LEGACY (Bulk, faster)
set /p STRAT_CHOICE="Selection (1-2, default 1): "
set STRATEGY=MODERN
if "%STRAT_CHOICE%"=="2" set STRATEGY=LEGACY

echo.
echo Running: python cli.py single --file "%CSV_FILE%" --table %TABLE_NAME% --strategy %STRATEGY%
python cli.py single --file "%CSV_FILE%" --table "%TABLE_NAME%" --strategy %STRATEGY%
echo.
echo Process finished.
pause
goto MENU

:BATCH
echo.
echo --- Batch Processing Mode ---
set /p CSV_DIR="Enter path to CSV directory (default 'csv'): "
if "!CSV_DIR!"=="" set CSV_DIR=csv

echo.
echo Select strategy override (optional):
echo 1. MODERN
echo 2. LEGACY
echo 3. Use default
set /p BATCH_STRAT="Selection (1-3, default 3): "

set STRAT_CMD=
if "%BATCH_STRAT%"=="1" set STRAT_CMD=--strategy MODERN
if "%BATCH_STRAT%"=="2" set STRAT_CMD=--strategy LEGACY

echo.
echo Running: python cli.py batch --dir "!CSV_DIR!" %STRAT_CMD%
python cli.py batch --dir "!CSV_DIR!" %STRAT_CMD%
echo.
echo Batch process finished.
pause
goto MENU
