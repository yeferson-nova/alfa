param([string]$Base = "C:\Users\ynova\Git\ReposAws")

$ErrorActionPreference = "Continue"
$Salida = Join-Path $PSScriptRoot ("validar-ramas-paso-prd-" + (Get-Date -Format "yyyyMMdd-HHmmss") + ".txt")
$Ramas = @("develop", "quality", "main")
$Repos = @(
    "glue\data-datalake-niif-pcr-emisiones-glue-job",
    "glue\data-datalake-emisiones-vida-glue-job",
    "glue\data-datalake-niif-rmd-ext-estandar-glue-job",
    "glue\data-datalake-niif-pcr-cedidas-glue-job",
    "glue\data-datalake-niif-cedidas-glue-job",
    "lambdas\sc-datalake-niif-configuration-general",
    "s3\cfg-datalake-niif-config-s3",
    "iac\iac-analytics-datalake-niif-operations-manager",
    "iac\iac-analytics-datalake-niif"
)

function Write-Linea([string]$Texto) { $Texto | Tee-Object -FilePath $Salida -Append }
function Invoke-Git([string]$Repo, [string[]]$Argumentos) { & git -C $Repo @Argumentos 2>&1 | ForEach-Object { "    $_" } | Tee-Object -FilePath $Salida -Append }

Write-Linea "Validacion de ramas para el paso a PRD de Emisiones y Cedidas. Hora local: $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')"

Write-Linea "`n######## 1. Ultimo commit por rama y diferencias entre ramas"
foreach ($r in $Repos) {
    $ruta = Join-Path $Base $r
    Write-Linea "`n== $r"
    if (-not (Test-Path $ruta)) { Write-Linea "    NO EXISTE $ruta"; continue }
    & git -C $ruta fetch --all --prune --quiet 2>&1 | Out-Null
    foreach ($b in $Ramas) { Invoke-Git $ruta @("log", "-1", "--format=$b | %h | %ad | %an | %s", "--date=iso", "origin/$b") }
    Write-Linea "  archivos distintos quality contra main:"
    Invoke-Git $ruta @("diff", "--stat=200", "origin/quality", "origin/main")
    Write-Linea "  archivos distintos develop contra quality:"
    Invoke-Git $ruta @("diff", "--stat=200", "origin/develop", "origin/quality")
}

$cfg = Join-Path $Base "s3\cfg-datalake-niif-config-s3"
Write-Linea "`n######## 2. cfg-datalake-niif-config-s3: archivos parametros_extraccion por rama"
foreach ($b in $Ramas) {
    Write-Linea "  -- $b"
    & git -C $cfg ls-tree -r --name-only "origin/$b" -- src/pcr-vida src/generales src/satelites src/primas-cedidas 2>&1 | Where-Object { $_ -match "parametros_extraccion" } | ForEach-Object { Write-Linea "    $_" }
}
Write-Linea "  historia en main de los parametros_extraccion de generales y satelites:"
Invoke-Git $cfg @("log", "--format=%h | %ad | %an | %s", "--date=iso", "origin/main", "--", "src/generales/parametros_extraccion.json", "src/generales/parametros_extraccion_generales.json", "src/satelites/parametros_extraccion.json", "src/satelites/parametros_extraccion_satelites.json", "src/pcr-vida/parametros_extraccion.json")

Write-Linea "`n######## 3. cfg-datalake-niif-config-s3: conexion y Bronce de Cedidas por rama"
foreach ($b in $Ramas) {
    Write-Linea "  -- $b"
    Invoke-Git $cfg @("grep", "-n", "-E", "connection_name|acsele_alfa|ruta_base", "origin/$b", "--", "src/primas-cedidas/config_extraccion_primas_cedidas.json", "src/primas-cedidas/config_silver_primas_cedidas.json", "src/pcr-vida/config_extraccion_pcr_vida.json", "src/generales/config_extraccion_generales.json", "src/satelites/config_extraccion_satelites.json")
}

$iac = Join-Path $Base "iac\iac-analytics-datalake-niif-operations-manager"
Write-Linea "`n######## 4. IaC operations-manager: permiso del Bronce de Cedidas y conexion por rama"
foreach ($b in $Ramas) {
    Write-Linea "  -- $b"
    Write-Linea "  permiso sobre niif/primas_cedidas/acsele_alfa en glue_jobs (vacio = no existe):"
    Invoke-Git $iac @("grep", "-n", "primas_cedidas/acsele_alfa", "origin/$b", "--", "stacks/analytics/glue_jobs")
    Write-Linea "  conexiones acsele que nombra la IaC:"
    Invoke-Git $iac @("grep", "-n", "-E", "acsele-.*connection", "origin/$b", "--", "stacks")
}

$iacBase = Join-Path $Base "iac\iac-analytics-datalake-niif"
Write-Linea "`n######## 5. IaC base: conexiones que crea el stack glue_connections por rama"
foreach ($b in $Ramas) {
    Write-Linea "  -- $b"
    Invoke-Git $iacBase @("grep", "-n", "connection_name", "origin/$b", "--", "stacks/analytics/glue_connections")
    Invoke-Git $iacBase @("grep", "-n", "-E", "acsele-.*connection", "origin/$b", "--", "stacks")
}

Write-Linea "`nSalida guardada en $Salida"
