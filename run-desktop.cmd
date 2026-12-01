@echo off
setlocal
if exist "%USERPROFILE%\Tools\apache-maven-3.10.1\bin\mvn.cmd" set "PATH=%USERPROFILE%\Tools\apache-maven-3.10.1\bin;%PATH%"
pushd "%~dp0"
call mvn.cmd -ntp compile javafx:run %*
set "launchResult=%ERRORLEVEL%"
popd
exit /b %launchResult%
