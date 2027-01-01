# Only narrow the suite for known, isolated changes. Shared and new paths run everything.
function Get-TestProjects([string[]] $Paths) {
    if (!$Paths) { return 'all' }

    $projects = @()
    foreach ($path in $Paths) {
        switch -CaseSensitive -Regex ($path) {
            '\.(csproj|props|targets|sln|slnx)$' { return 'all' }
            '^(docs/|wiki/|README\.md$|releasenotes\.md$)' { continue }
            '^src/NStore\.Persistence\.Mongo(\.Tests(\.Writer)?)?/' {
                $projects += 'NStore.Persistence.Mongo.Tests'
                $projects += 'NStore.Sample.Tests'
            }
            '^src/NStore\.Persistence\.Sqlite(\.Tests)?/' { $projects += 'NStore.Persistence.Sqlite.Tests' }
            '^src/NStore\.Persistence\.MsSql(\.Tests)?/' { $projects += 'NStore.Persistence.MsSql.Tests' }
            '^src/NStore\.BaseSqlPersistence/' {
                $projects += 'NStore.Persistence.MsSql.Tests'
                $projects += 'NStore.Persistence.Sqlite.Tests'
            }
            '^src/NStore\.Domain\.Tests/' { $projects += 'NStore.Domain.Tests' }
            default { return 'all' }
        }
    }
    if (!$projects) { return 'none' }
    return ($projects | Sort-Object -Unique) -join ','
}

function Get-TestDatabases([string] $Projects) {
    $names = $Projects.Split(',')
    if ($Projects -eq 'all' -or 'NStore.Persistence.Mongo.Tests' -in $names) { 'mongo' }
    if ($Projects -eq 'all' -or 'NStore.Persistence.MsSql.Tests' -in $names) { 'mssql' }
}

if ($MyInvocation.InvocationName -eq '.') { return }

$projects = 'all'
if ($env:GITHUB_EVENT_NAME -eq 'pull_request' -and $env:BASE_SHA -match '^[0-9a-f]{40}$') {
    # GitHub checks out the synthetic merge. Its first parent is the PR base.
    # Include both sides of renames and all commits, even for stacked PRs.
    $paths = git diff --name-only --no-renames $env:BASE_SHA HEAD --
    if ($LASTEXITCODE -eq 0) {
        $projects = Get-TestProjects $paths
    } else {
        Write-Warning 'Cannot compare the PR base. Running all tests.'
        $global:LASTEXITCODE = 0
    }
}
$databases = (Get-TestDatabases $projects) -join ' '
Write-Host "Test projects: $projects. Databases: $databases"
"projects=$projects", "databases=$databases" >> $env:GITHUB_OUTPUT
