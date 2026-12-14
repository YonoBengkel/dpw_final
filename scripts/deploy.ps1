<#
Deploy berbasis Git ke mesin lokal: checkout ref, bangun ulang image, jalankan stack Airflow.

Contoh:
  .\scripts\deploy.ps1                 # deploy commit terbaru di main
  .\scripts\deploy.ps1 -Ref v1.0.0     # deploy tag tertentu (juga dipakai untuk rollback)

Image diberi tag SHA commit (pipeline-harga-pangan:<sha>), jadi versi yang berjalan bisa
dicek dengan `docker compose images`.
#>
param([string]$Ref = "main")

function Invoke-Step([string]$Label, [scriptblock]$Command) {
    Write-Host "==> $Label"
    & $Command
    if ($LASTEXITCODE -ne 0) { throw "Langkah gagal: $Label (exit $LASTEXITCODE)" }
}

# Checkout mengganti isi berkas yang dilacak Git; tolak bila ada yang berubah dan belum di-commit.
# Berkas baru yang belum dilacak tidak disentuh checkout, jadi tidak ikut diperiksa.
$dirty = git status --porcelain --untracked-files=no
if ($dirty) {
    $dirty | ForEach-Object { Write-Host "  $_" }
    throw ("Ada perubahan yang belum di-commit (daftar di atas). Commit atau stash dulu. " +
        "Hasil run pipeline di reports/ bisa dikembalikan dengan: git restore reports")
}
Invoke-Step "Ambil perubahan dari origin" { git fetch --tags origin }
Invoke-Step "Checkout $Ref" { git checkout $Ref }
if ($Ref -eq "main") {
    Invoke-Step "Sinkronkan main" { git pull --ff-only origin main }
}
$sha = (git rev-parse --short HEAD).Trim()
$env:GIT_SHA = $sha
Invoke-Step "Bangun image dan jalankan stack (GIT_SHA=$sha)" { docker compose up -d --build }
Invoke-Step "Status layanan" { docker compose ps }
$port = ((docker compose port airflow-apiserver 8080) -split ":")[-1]
Write-Host "Terdeploy: $Ref ($sha). UI Airflow: http://localhost:$port"
