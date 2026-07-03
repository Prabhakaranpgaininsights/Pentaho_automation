' Dim WshShell, oExec
' Set WshShell = CreateObject("WScript.Shell")

' Dim pythonPath
' Dim managePath
' pythonPath = "C:\Users\prabhakaranp\Documents\prabhakaran\venv\Scripts\python.exe"
' managePath = "C:\Users\prabhakaranp\Documents\prabhakaran\ktr_generator\manage.py"

' Dim cmd
' cmd = """" & pythonPath & """ """ & managePath & """ runserver 0.0.0.0:8000"

' ' Log the command being run
' Dim logFile
' logFile = "C:\Users\prabhakaranp\Documents\prabhakaran\ktr_generator\django_log.txt"

' Dim fso, f
' Set fso = CreateObject("Scripting.FileSystemObject")
' Set f = fso.OpenTextFile(logFile, 2, True)
' f.WriteLine "Command: " & cmd
' f.WriteLine "Time: " & Now()
' f.Close

' ' Run hidden (0 = hidden window)
' WshShell.Run cmd, 0, False

' Set WshShell = Nothing

Set WshShell = CreateObject("WScript.Shell")

' Set working directory
WshShell.CurrentDirectory = "C:\Users\prabhakaranp\Documents\prabhakaran\ktr_generator"

' Set environment variable
WshShell.Environment("Process")("DJANGO_SETTINGS_MODULE") = "ktr_generator.settings"

Dim cmd
cmd = """C:\Users\prabhakaranp\Documents\prabhakaran\venv\Scripts\python.exe"" ""C:\Users\prabhakaranp\Documents\prabhakaran\ktr_generator\manage.py"" runserver 0.0.0.0:8000"

' Log
Dim fso, f
Set fso = CreateObject("Scripting.FileSystemObject")
Set f = fso.OpenTextFile("C:\Users\prabhakaranp\Documents\prabhakaran\ktr_generator\django_log.txt", 2, True)
f.WriteLine "Command: " & cmd
f.WriteLine "Time: " & Now()
f.Close

WshShell.Run cmd, 0, False
Set WshShell = Nothing

' run command
' wscript.exe "C:\Users\prabhakaranp\Documents\prabhakaran\ktr_generator\run_django.vbs"

' type "C:\Users\prabhakaranp\Documents\prabhakaran\ktr_generator\django_log.txt"

' netstat -ano | findstr :8000

' http://localhost:8000/

' stop program
' taskkill /F /IM python.exe