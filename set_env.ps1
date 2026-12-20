# Dat JAVA_HOME = JDK 17 chi trong phien PowerShell hien tai (khong doi bien he thong).
# Dung: . .\set_env.ps1
$jdk = Get-ChildItem "C:\Program Files\Eclipse Adoptium" -Directory -Filter "jdk-17*" | Select-Object -First 1
if (-not $jdk) { throw "Khong tim thay JDK 17 trong C:\Program Files\Eclipse Adoptium" }
$env:JAVA_HOME = $jdk.FullName
$env:Path = "$($jdk.FullName)\bin;" + $env:Path
Write-Host "JAVA_HOME = $env:JAVA_HOME"
