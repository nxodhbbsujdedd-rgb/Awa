@echo off
setlocal
title ShashaLink - Instant Public Link Launcher

echo ==================================================
echo   ShashaLink - Phone Screen Mirroring Launcher
echo ==================================================
echo.

where node >nul 2>nul
if errorlevel 1 (
  echo [ERROR] Node.js is not installed on this computer.
  echo Please install Node.js LTS from: https://nodejs.org
  echo Then double-click this file again.
  echo.
  pause
  exit /b 1
)

if not exist "node_modules" (
  echo [1/3] Installing packages for the first time...
  call npm install
  if errorlevel 1 (
    echo [ERROR] Package installation failed.
    pause
    exit /b 1
  )
)

if not exist "dist\index.html" (
  echo [2/3] Building app...
  call npm run build
  if errorlevel 1 (
    echo [ERROR] Build failed.
    pause
    exit /b 1
  )
)

echo [3/3] Starting ShashaLink server on port 3000...
start "ShashaLink Server" /min cmd /c "set NODE_ENV=production&& set PORT=3000&& npx tsx server.ts"

timeout /t 2 /nobreak >nul

echo.
echo ==================================================
echo   Opening public HTTPS link (no login / no 403)...
echo   Copy the https://xxxx.trycloudflare.com link
echo   shown below and open it in your PC browser!
echo ==================================================
echo.

where cloudflared >nul 2>nul
if %errorlevel%==0 (
  cloudflared tunnel --url http://127.0.0.1:3000
) else (
  npx --yes cloudflared tunnel --url http://127.0.0.1:3000
)

pause
