[CmdletBinding()]
param(
    [string] $Revision = 'e08319a7eb1491e6f15bfbe826fa7632721bc5ee',
    [string] $KilnRepo
)

$ErrorActionPreference = 'Stop'
if ([string]::IsNullOrEmpty($KilnRepo)) {
    $KilnRepo = Join-Path $PSScriptRoot '../../../kiln'
}
if ([string]::IsNullOrWhiteSpace($env:KILNFIX_TEST_MYSQL_DSN)) {
    throw 'Set KILNFIX_TEST_MYSQL_DSN to a MySQL test server whose user can create and drop a test database.'
}

$tempRoot = (Get-Item -LiteralPath ([IO.Path]::GetTempPath())).FullName.TrimEnd('\')
$snapshot = New-Item -ItemType Directory -Path (Join-Path $tempRoot ('kiln-retry-timezone-' + [guid]::NewGuid().ToString('N')))
$archive = Join-Path $snapshot.FullName 'kiln.tar'

try {
    & git -C $KilnRepo archive --format=tar --output=$archive $Revision -- go.mod go.sum internal/base/base.go internal/mysql/store.go migrations/001_create_tasks.sql
    if ($LASTEXITCODE -ne 0) { throw "Could not export Kiln revision $Revision." }
    & tar -xf $archive -C $snapshot.FullName
    if ($LASTEXITCODE -ne 0) { throw 'Could not extract the Kiln snapshot.' }
    Copy-Item -LiteralPath (Join-Path $PSScriptRoot 'retry_timezone_test.go') -Destination (Join-Path $snapshot.FullName 'internal/mysql/')

    Push-Location -LiteralPath $snapshot.FullName
    try {
        Write-Output "Kiln revision: $Revision"
        & go test -v -run '^TestRetryUsesUTC$' -count=1 -timeout=20s ./internal/mysql
        $testExitCode = $LASTEXITCODE
    } finally {
        Pop-Location
    }
} finally {
    $resolved = Get-Item -LiteralPath $snapshot.FullName
    if ($resolved.Parent.FullName -eq $tempRoot -and $resolved.Name -match '^kiln-retry-timezone-[0-9a-f]{32}$') {
        Remove-Item -LiteralPath $resolved.FullName -Recurse
    }
}

exit $testExitCode
