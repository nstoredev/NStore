# Run with pwsh -NoProfile -File scripts/test-nuget-packaging.ps1.
# Use an isolated copy because newbuild.ps1 cleans its artifact directory.
$ErrorActionPreference = 'Stop'
$root = Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid().ToString())
$expected = 'NStore.Core', 'NStore.Domain', 'NStore.Tpl', 'NStore.BaseSqlPersistence',
            'NStore.Persistence.Mongo', 'NStore.Persistence.MsSql', 'NStore.Persistence.Sqlite'

function Test-Packaging($scenario, $publish, $expectedPacks, $expectedPushes) {
    $calls = [Collections.Generic.List[string]]::new()
    $pushes = [Collections.Generic.List[string]]::new()
    $versions = [Collections.Generic.List[string]]::new()

    # Intercept the external commands. No module, feed, or credential is needed.
    function Import-Module {}
    function Assert-LastExecution { if ($LASTEXITCODE -ne 0) { throw 'Command failed' } }
    function dotnet {
        $global:LASTEXITCODE = 0
        switch ($args[0]) {
            'tool' {
                if ($args[1] -eq 'run') {
                    '{"NuGetVersionV2":"1.2.3-rc.1","AssemblySemVer":"1.2.0.0","AssemblySemFileVer":"1.2.3.4","FullBuildMetaData":"local"}'
                }
            }
            'pack' {
                $id = [IO.Path]::GetFileNameWithoutExtension($args[1])
                $calls.Add($id)
                $versions.Add(($args -like '/p:FileVersion=*') -join '')
                if ($scenario -eq 'failure' -and $id -eq 'NStore.Domain') {
                    $global:LASTEXITCODE = 1
                    return
                }
                $dir = $args[$args.IndexOf('-o') + 1]
                [IO.Directory]::CreateDirectory($dir) | Out-Null
                foreach ($ext in 'nupkg', 'snupkg') {
                    if ($scenario -eq "missing-$ext" -and $id -eq 'NStore.Domain') { continue }
                    [IO.File]::WriteAllText("$dir/$id.1.2.3-rc.1.$ext", 'test')
                }
                if ($scenario -eq 'extra') { [IO.File]::WriteAllText("$dir/stray.nupkg", 'test') }
            }
            'nuget' {
                $pushes.Add($args[1])
                if ($args[2] -ne "$root/artifacts/NuGet/*" -or '--skip-duplicate' -notin $args) {
                    throw 'Unexpected publication arguments'
                }
            }
        }
    }

    $failure = $null
    try {
        & "$root/newbuild.ps1" -skipInstallBuildUtils -skiptest -nugetPublish $publish 6>$null
    } catch { $failure = $_ }
    $shouldFail = $scenario -ne 'complete'
    if (($null -ne $failure) -ne $shouldFail -or $calls.Count -ne $expectedPacks -or
        $pushes.Count -ne $expectedPushes -or ($expectedPushes -and $pushes[0] -ne 'push')) {
        throw "$scenario failed. Packs $calls, pushes $pushes, error $failure"
    }
    if ($calls.Count -eq 7 -and (Compare-Object $expected $calls)) { throw "Unexpected projects $calls" }
    if ($versions -ne '/p:FileVersion=1.2.3.4') { throw "Incorrect file version $versions" }
    Write-Output "PASS $scenario publish=$publish"
}

New-Item $root -ItemType Directory | Out-Null
try {
    Copy-Item "$PSScriptRoot/../newbuild.ps1" $root
    Test-Packaging failure $true 2 0
    Test-Packaging missing-nupkg $true 7 0
    Test-Packaging missing-snupkg $true 7 0
    Test-Packaging extra $true 7 0
    Test-Packaging complete $false 7 0
    Test-Packaging complete $true 7 1
} finally {
    Remove-Item -LiteralPath $root -Recurse -Force
}
