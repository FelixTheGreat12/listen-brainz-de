# Carga .env y ejecuta dbt (v1) sobre este proyecto.
# Uso:  .\dbt\run.ps1 debug
#       .\dbt\run.ps1 build
#       .\dbt\run.ps1 run -s stg_listens
param(
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]] $DbtArgs
)

$ErrorActionPreference = "Stop"

$here = $PSScriptRoot
$root = Split-Path -Parent $here

$envFile = Join-Path $root ".env"
if (Test-Path $envFile) {
    foreach ($raw in Get-Content $envFile) {
        $line = $raw.Trim()
        if (-not $line -or $line.StartsWith("#") -or -not $line.Contains("=")) { continue }
        $parts = $line.Split("=", 2)
        [Environment]::SetEnvironmentVariable($parts[0].Trim(), $parts[1].Trim().Trim('"').Trim("'"), "Process")
    }
}

# dbt 1.12 activa "dbt State" (cache en dbt Cloud) y exige login SSO.
# Este proyecto no lo usa: se desactiva, no requiere cuenta.
$env:DBT_RUN_CACHE_DISABLED = "true"

# dbt arrancara con cwd en dbt\, asi que resolvemos la clave a absoluta.
$cred = $env:GOOGLE_APPLICATION_CREDENTIALS
if ($cred -and -not [System.IO.Path]::IsPathRooted($cred)) {
    $env:GOOGLE_APPLICATION_CREDENTIALS = [System.IO.Path]::GetFullPath((Join-Path $root $cred))
}

$env:DBT_PROFILES_DIR = $here

$dbt = Join-Path $root ".venv\Scripts\dbt.exe"
if (-not (Test-Path $dbt)) { throw "No existe $dbt. Activa el venv o revisa la ruta." }

Push-Location $here
try {
    & $dbt @DbtArgs
    $code = $LASTEXITCODE
}
finally {
    Pop-Location
}

exit $code