@echo off
rem Nara Motion: launcher Windows. Pemakaian: naramotion start ^| stop ^| status ^| help
setlocal
set "ROOT=%~dp0"
set "NODE=node"
if exist "%ROOT%runtime\node\node.exe" set "NODE=%ROOT%runtime\node\node.exe"
"%NODE%" --version >nul 2>nul
if errorlevel 1 (
  echo Node.js belum terpasang. Butuh Node.js 20 atau lebih baru ^(lihat README.md bagian Persiapan^).
  exit /b 1
)
set "NM_ROOT=%ROOT:~0,-1%"
"%NODE%" "%ROOT%app\launcher.mjs" %*
