@echo off
setlocal enabledelayedexpansion

REM Playmore EventBus Navigation plugin: build zip and install into IDEA 2026.1

if defined JAVA_HOME (
    echo [0/3] JAVA_HOME: %JAVA_HOME%
    goto :java_found
)

for %%i in (java.exe) do (
    set "JAVA_EXE_PATH=%%~$PATH:i"
)
if defined JAVA_EXE_PATH (
    for %%F in ("!JAVA_EXE_PATH!") do set "BIN_DIR=%%~dpF"
    for %%F in ("!BIN_DIR!.") do set "JAVA_HOME=%%~dpF"
    if "!JAVA_HOME:~-1!"=="\" set "JAVA_HOME=!JAVA_HOME:~0,-1!"
    echo [0/3] JAVA_HOME from PATH: !JAVA_HOME!
    goto :java_found
)

echo [error] JAVA_HOME is not set and java.exe is not on PATH
exit /b 1

:java_found
set "PATH=%JAVA_HOME%\bin;%PATH%"

echo [1/3] JAVA_HOME: %JAVA_HOME%
java -version

echo [2/3] buildPlugin...
call gradlew.bat buildPlugin --no-daemon
if %ERRORLEVEL% NEQ 0 (
    echo build failed
    exit /b 1
)

echo [3/3] install into IntelliJ IDEA 2026.1
set PLUGIN_DIR=%APPDATA%\JetBrains\IntelliJIdea2026.1\plugins
if not exist "%PLUGIN_DIR%" (
    echo IDEA 2026.1 plugin directory not found: %PLUGIN_DIR%
    echo Install from disk: build\distributions\playmore-eventbus-nav-1.0.0.zip
    exit /b 0
)

if exist "%PLUGIN_DIR%\playmore-eventbus-nav" (
    rmdir /s /q "%PLUGIN_DIR%\playmore-eventbus-nav" 2>nul
    if exist "%PLUGIN_DIR%\playmore-eventbus-nav" (
        echo close IntelliJ IDEA and retry, the old plugin directory is locked
        exit /b 1
    )
)

powershell -Command "Expand-Archive -Path 'build\distributions\playmore-eventbus-nav-1.0.0.zip' -DestinationPath '%PLUGIN_DIR%' -Force"
echo installed. restart IDEA.
endlocal
