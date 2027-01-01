$ErrorActionPreference = 'Stop'
. "$PSScriptRoot/Select-CiTests.ps1"

function Assert-Selection([string[]] $Paths, [string] $Expected, [string] $Databases) {
    $projects = Get-TestProjects $Paths
    $services = (Get-TestDatabases $projects) -join ' '
    if ($projects -ne $Expected -or $services -ne $Databases) {
        throw "Unexpected selection for [$Paths]: $projects / $services"
    }
}

Assert-Selection @('README.md', 'docs/index.md') none ''
Assert-Selection 'src/NStore.Domain.Tests/A.cs' NStore.Domain.Tests ''
Assert-Selection 'src/NStore.Persistence.Sqlite/A.cs' NStore.Persistence.Sqlite.Tests ''
Assert-Selection 'src/NStore.Persistence.MsSql.Tests/A.cs' NStore.Persistence.MsSql.Tests mssql
Assert-Selection 'src/NStore.BaseSqlPersistence/A.cs' 'NStore.Persistence.MsSql.Tests,NStore.Persistence.Sqlite.Tests' mssql
Assert-Selection @('src/NStore.Persistence.Mongo/A.cs', 'src/NStore.Persistence.Mongo.Tests.Writer/B.cs', 'README.md') 'NStore.Persistence.Mongo.Tests,NStore.Sample.Tests' mongo
Assert-Selection @('src/NStore.Persistence.Mongo.Tests/A.cs', 'src/NStore.Persistence.MsSql/B.cs') 'NStore.Persistence.Mongo.Tests,NStore.Persistence.MsSql.Tests,NStore.Sample.Tests' 'mongo mssql'
Assert-Selection @() all 'mongo mssql'
foreach ($file in @('src/NStore.Core/A.cs', 'src/NStore.Tpl/A.cs', 'src/NStore.Persistence.Tests/A.cs',
                    'src/NStore.Persistence.Mongo/A.csproj', '.github/workflows/ci.yml', 'unknown')) {
    Assert-Selection @('src/NStore.Persistence.Mongo/A.cs', $file) all 'mongo mssql'
}
