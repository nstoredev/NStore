param(
    [string] $nugetApiKey = "",
    [bool]   $nugetPublish = $false,
    [switch] $skipInstallBuildUtils, # use -skipInstallBuildUtils as a flag (no argument needed)
    [switch] $skiptest
)

if (-not $skipInstallBuildUtils) {
    Write-Host "Ensuring BuildUtils module is installed"
    Install-package BuildUtils -Confirm:$false -Scope CurrentUser -Force
}
Import-Module BuildUtils

$runningDirectory = Split-Path -Parent -Path $MyInvocation.MyCommand.Definition

$nugetTempDir = "$runningDirectory/artifacts/NuGet"

if (Test-Path -LiteralPath $nugetTempDir -ErrorAction Stop) {
    Write-host "Cleaning temporary nuget path $nugetTempDir"
    Remove-Item -LiteralPath $nugetTempDir -Recurse -Force -ErrorAction Stop
}

dotnet tool restore
Assert-LastExecution -message "Unable to restore tooling." -haltExecution $true

$versionString = dotnet tool run dotnet-gitversion /config .config/gitversion.yml | Out-String
Write-Host "GitVersion raw output: $versionString"

$version = $versionString | ConvertFrom-Json
Write-host "GitVersion output: $version"

Write-Verbose "Parsed value to be returned"
$assemblyVer = $version.AssemblySemVer 
$assemblyFileVersion = $version.AssemblySemFileVer
$nugetPackageVersion = $version.NuGetVersionV2
$assemblyInformationalVersion = $version.FullBuildMetaData

Write-host "assemblyInformationalVersion   = $assemblyInformationalVersion"
Write-host "assemblyVer                    = $assemblyVer"
Write-host "assemblyFileVersion            = $assemblyFileVersion"
Write-host "nugetPackageVersion            = $nugetPackageVersion"

# Now restore packages and build everything.
Write-Host "\n\n*******************RESTORING PACKAGES*******************"
dotnet restore "$runningDirectory/src/NStore.sln"
Assert-LastExecution -message "Error in restoring packages." -haltExecution $true

Write-Host "`n`n*******************TESTING SOLUTION*******************"

if (-not $skiptest) {
    $frameworkList = @(
        # "net6.0"
        "net10.0"
    )
    foreach ($tfm in $frameworkList) {
        Write-Host "Running tests for framework: $tfm"
        $resultsDir = "$runningDirectory/TestResults/$tfm"
        # Ensure results directory exists (dotnet will create it, but make explicit)
        New-Item -ItemType Directory -Force -Path $resultsDir | Out-Null

        Write-Host "Restoring test projects for framework: $tfm"
        $testProjects = Get-ChildItem -Path "$runningDirectory/src" -Recurse -File -Include '*test*.csproj', '*tests*.csproj' -ErrorAction SilentlyContinue

        if ($testProjects -and $testProjects.Count -gt 0) {
            foreach ($proj in $testProjects) {
                $projName = [System.IO.Path]::GetFileNameWithoutExtension($proj.Name)

                if ($tfm -eq 'net6.0' -and $projName -match 'mongo') {
                    Write-Host "Skipping project: $projName for framework: $tfm (mongo tests are excluded on net6.0)"
                    continue
                }

                Write-Host "Restoring project: $($proj.FullName)"
                dotnet restore "$($proj.FullName)"
                Assert-LastExecution -message "Error restoring project $($proj.FullName) for framework $tfm." -haltExecution $true

                Write-Host "Running tests for project: $projName"
                dotnet test "$($proj.FullName)" `
                    -f $tfm `
                    --collect:"XPlat Code Coverage" `
                    --results-directory $resultsDir `
                    --logger "trx;LogFilePrefix=$projName-$tfm" `
                    -- DataCollectionRunSettings.DataCollectors.DataCollector.Configuration.Format=opencover

                Assert-LastExecution -message "Error in test running for project $projName (framework $tfm)." -haltExecution $true
            }
        }

        Write-Host "Tests completed for framework: $tfm"
    }
}
else {
    Write-Host "Skipping tests due to -skiptest flag"
}

Write-Host "\n\n*******************BUILDING SOLUTION*******************"
dotnet build "$runningDirectory/src/NStore.sln" --configuration release /p:AssemblyVersion=$assemblyVer /p:FileVersion=$assemblyFileVersion /p:InformationalVersion=$assemblyInformationalVersion
Assert-LastExecution -message "Error in building in release configuration" -haltExecution $true

Write-Host "\n\n*******************PUBLISHING SOLUTION*******************"
$projects = @(
    'NStore.Core'
    'NStore.Domain'
    'NStore.Tpl'
    'NStore.BaseSqlPersistence'
    'NStore.Persistence.Mongo'
    'NStore.Persistence.MsSql'
    'NStore.Persistence.Sqlite'
)

foreach ($project in $projects) {
    dotnet pack "$runningDirectory/src/$project/$project.csproj" --configuration release -o "$nugetTempDir" `
        /p:PackageVersion=$nugetPackageVersion /p:AssemblyVersion=$assemblyVer `
        /p:FileVersion=$assemblyFileVersion /p:InformationalVersion=$assemblyInformationalVersion
    if ($LASTEXITCODE -ne 0) {
        throw "dotnet pack failed for $project (exit code $LASTEXITCODE)."
    }
}

$expectedFiles = foreach ($project in $projects) {
    "$project.$nugetPackageVersion.nupkg"
    "$project.$nugetPackageVersion.snupkg"
}
$actualFiles = @(Get-ChildItem -LiteralPath $nugetTempDir -File -Force -ErrorAction Stop | Select-Object -ExpandProperty Name)
$difference = Compare-Object $expectedFiles $actualFiles -CaseSensitive
if ($difference) {
    throw "Missing or unexpected NuGet files: $($difference.InputObject -join ', ')"
}

if ($true -eq $nugetPublish) {
    Write-Host "\n\n*******************PUBLISHING NUGET PACKAGE*******************"
    dotnet nuget push "$nugetTempDir/*" --source https://api.nuget.org/v3/index.json --api-key $nugetApiKey --skip-duplicate
    Assert-LastExecution -message "Error pushing nuget packages to nuget.org." -haltExecution $true
}
