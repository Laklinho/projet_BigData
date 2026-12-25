@echo off
setlocal
title Trafic Casablanca v2 - launch
cd /d "%~dp0"
set "LOG=%~dp0launch.log"
echo Launch started %DATE% %TIME% > "%LOG%"

echo [1/5] Checking Docker...
where docker >nul 2>&1
if errorlevel 1 goto nodocker
docker info >nul 2>&1
if not errorlevel 1 goto dockerok
echo       Starting Docker Desktop, please wait...
start "" "%ProgramFiles%\Docker\Docker\Docker Desktop.exe"
set /a N=0
:waitdocker
ping -n 6 127.0.0.1 >nul
docker info >nul 2>&1
if not errorlevel 1 goto dockerok
set /a N+=1
if %N% LSS 60 goto waitdocker
echo DOCKER DID NOT START >> "%LOG%"
echo ERROR: Docker did not start. Open Docker Desktop, then run this file again.
goto end

:dockerok
echo DOCKER READY >> "%LOG%"
rem Stops (never deletes) the older version, which uses the same ports.
docker compose -p trafic-casablanca stop >> "%LOG%" 2>&1

echo [2/5] Building images. The first time is long: several GB to download.
docker compose build
if errorlevel 1 goto buildfail
echo BUILD OK %TIME% >> "%LOG%"

echo [3/5] Starting services and generating 14 days of data...
docker compose up -d
if errorlevel 1 goto upfail
echo SERVICES STARTED %TIME% >> "%LOG%"

echo [4/5] Waiting for the first pipeline run, about 10 to 15 minutes...
echo       Progress: http://localhost:8080
set /a N=0
:waitdash
docker compose ps -a --status exited --services 2>nul | findstr /b "tableau-superset" >nul
if not errorlevel 1 goto ready
ping -n 21 127.0.0.1 >nul
set /a N+=1
if %N% LSS 120 goto waitdash
echo NOT READY AFTER 40 MINUTES >> "%LOG%"
call :diag
echo The dashboard is not ready after 40 minutes. Details are in launch.log
goto end

:ready
echo READY %TIME% >> "%LOG%"
call :diag
echo [5/5] Ready. Opening the dashboards. User name: admin
echo       Passwords (also in the .env file):
findstr /b "SUPERSET_ADMIN_PASSWORD GRAFANA_ADMIN_PASSWORD AIRFLOW_ADMIN_PASSWORD" .env
start "" "http://localhost:8088/superset/dashboard/trafic/"
start "" "http://localhost:3000"
goto end

:nodocker
echo DOCKER NOT FOUND >> "%LOG%"
echo ERROR: Docker Desktop is not installed.
goto end

:buildfail
echo BUILD FAILED >> "%LOG%"
docker compose --progress plain build >> "%LOG%" 2>&1
echo ERROR: build failed. Details are in launch.log
goto end

:upfail
echo START FAILED >> "%LOG%"
docker compose up -d >> "%LOG%" 2>&1
call :diag
echo ERROR: some services did not start. Details are in launch.log
goto end

:diag
docker compose ps -a >> "%LOG%" 2>&1
docker compose logs --no-color --tail 60 >> "%LOG%" 2>&1
exit /b 0

:end
echo.
pause
