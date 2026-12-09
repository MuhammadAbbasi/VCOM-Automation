# Script to create Desktop launchers for SCADA VCOM Server

$desktopPath = [System.Environment]::GetFolderPath('Desktop')
$targetBat = "c:\Users\opnc\Desktop\SCADA VCOM Automation\VCOM Automation\start_orchestrator.bat"
$workDir = "c:\Users\opnc\Desktop\SCADA VCOM Automation\VCOM Automation"

# 1. Create Avvio SCADA Server.bat on Desktop
$batFileOnDesktop = Join-Path $desktopPath "Avvio SCADA Server.bat"
$batContent = @"
@echo off
title Avvio SCADA VCOM Server
cd /d "$workDir"
call "$targetBat"
"@
Set-Content -Path $batFileOnDesktop -Value $batContent -Encoding ASCII
Write-Host "Created Desktop Batch File: $batFileOnDesktop"

# 2. Create Avvio SCADA Server.lnk shortcut on Desktop
$shortcutPath = Join-Path $desktopPath "Avvio SCADA Server.lnk"
$wshShell = New-Object -ComObject WScript.Shell
$shortcut = $wshShell.CreateShortcut($shortcutPath)
$shortcut.TargetPath = $targetBat
$shortcut.WorkingDirectory = $workDir
$shortcut.Description = "Avvia Server SCADA VCOM Automation (Auto-restart integrato)"
$shortcut.IconLocation = "C:\Windows\System32\shell32.dll,14"
$shortcut.Save()
Write-Host "Created Desktop Shortcut (.lnk): $shortcutPath"
