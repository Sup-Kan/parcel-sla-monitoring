function Resolve-ShortPath([string]$Path) {
  $Result = & $env:ComSpec /d /c ('for %I in ("{0}") do @echo %~sI' -f $Path)
  $Candidate = ($Result | Select-Object -Last 1).Trim()
  if ($Candidate -and (Test-Path -LiteralPath $Candidate)) { return $Candidate }
  return $Path
}
