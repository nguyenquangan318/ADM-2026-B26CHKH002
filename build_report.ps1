# Xuat bao cao Lab 1 tu HTML sang PDF bang Microsoft Edge headless.
# Dung: .\build_report.ps1 -MaHV <MaHV>
param([string]$MaHV = "MaHV")
$edge = Get-ChildItem "C:\Program Files*\Microsoft\Edge\Application\msedge.exe" | Select-Object -First 1 -ExpandProperty FullName
$html = (Resolve-Path "reports\lab1\report_lab01.html").Path
$pdf = Join-Path (Resolve-Path "reports\lab1").Path "ADM_${MaHV}_Lab01.pdf"
& $edge --headless=new --disable-gpu --no-pdf-header-footer --print-to-pdf="$pdf" ("file:///" + ($html -replace '\\', '/')) | Out-Null
Start-Sleep -Seconds 2
Get-Item $pdf | Select-Object Name, Length
