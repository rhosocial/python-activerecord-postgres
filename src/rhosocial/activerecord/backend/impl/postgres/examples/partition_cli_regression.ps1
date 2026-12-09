# src/rhosocial/activerecord/backend/impl/postgres/examples/partition_cli_regression.ps1
<#
.SYNOPSIS
    Live CLI regression for PostgreSQL partition maintenance.

.DESCRIPTION
    Walks through the real backend CLI
    (``python -m rhosocial.activerecord.backend.impl.postgres partition ...``)
    against a scratch table, printing every command before its output. It is
    the command-line counterpart of ``partition_maintenance_regression.py`` and
    doubles as a walkthrough of the CLI.

    The default is a dry run: the scratch table is created, the read-only
    commands (status, list, tree, plan) run, and the table is dropped. ``-Apply``
    also runs the DDL-bearing commands (apply, add-default) against that scratch
    table. Every command's exit code is checked against the expected one.

    Connection settings come from the same ``POSTGRES_*`` environment variables
    the CLI reads, so the printed commands never carry credentials.

.EXAMPLE
    $env:POSTGRES_HOST='127.0.0.1'; $env:POSTGRES_PORT='5432'
    $env:POSTGRES_DATABASE='ar_partition_regression'
    $env:POSTGRES_USER='postgres'; $env:POSTGRES_PASSWORD='password'
    ./partition_cli_regression.ps1 -Apply
#>
[CmdletBinding()]
param(
    [switch]$Apply
)

$ErrorActionPreference = 'Stop'

$module = 'rhosocial.activerecord.backend.impl.postgres'
$scratch = 'ar_partition_cli_regression'
$stage = 'ar_partition_cli_regression_stage'
$hash = 'ar_partition_cli_regression_hash'
$child = "${scratch}_p3"
$python = if ($env:PYTHON) { $env:PYTHON } else { 'python' }

$script:passed = 0
$script:skipped = 0
$script:failed = @()

function Write-Command {
    param([string[]]$Arguments)
    Write-Host ''
    Write-Host ('$ python -m {0} {1}' -f $module, ($Arguments -join ' ')) -ForegroundColor Cyan
}

function Invoke-Cli {
    param(
        [string[]]$Arguments,
        [int]$Expect = 0,
        [switch]$ApplyOnly
    )
    if ($ApplyOnly -and -not $Apply) {
        Write-Command -Arguments (@('partition') + $Arguments)
        Write-Host '# skipped (pass -Apply to run it)' -ForegroundColor DarkGray
        $script:skipped++
        return
    }
    $full = @('partition') + $Arguments
    Write-Command -Arguments $full
    & $python -m $module @full
    $code = $LASTEXITCODE
    if ($code -eq $Expect) {
        $script:passed++
    }
    else {
        $script:failed += ('{0} -> {1} (expected {2})' -f ($full -join ' '), $code, $Expect)
        Write-Host ('!! exit {0}, expected {1}' -f $code, $Expect) -ForegroundColor Red
    }
}

function Invoke-Sql {
    param([string]$Sql)
    Write-Host ''
    Write-Host ('$ python -m {0} query {1}' -f $module, $Sql) -ForegroundColor DarkCyan
    & $python -m $module query $Sql
    if ($LASTEXITCODE -ne 0) { throw "setup query failed with exit $LASTEXITCODE" }
}

function Clear-Scratch {
    # One statement covers the parent, its partitions (attached or detached by
    # an earlier run) and the side tables, so cleanup never depends on order.
    & $python -m $module query "DROP TABLE IF EXISTS $scratch, ${scratch}_default, $child, $stage, $hash" | Out-Null
}

Write-Host "CLI regression for $module" -ForegroundColor Green
Write-Host 'connection comes from the POSTGRES_* environment variables'

Clear-Scratch
Invoke-Sql @"
CREATE TABLE $scratch (
  id BIGINT NOT NULL,
  created_at DATE NOT NULL,
  payload VARCHAR(255),
  PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at)
"@
Invoke-Sql "CREATE TABLE ${scratch}_p1 PARTITION OF $scratch FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')"
Invoke-Sql "CREATE TABLE ${scratch}_p2 PARTITION OF $scratch FOR VALUES FROM ('2026-02-01') TO ('2026-03-01')"
Invoke-Sql "CREATE TABLE $stage (id BIGINT NOT NULL, created_at DATE NOT NULL, payload VARCHAR(255))"
Invoke-Sql "CREATE TABLE $hash (id BIGINT NOT NULL, created_at DATE NOT NULL, PRIMARY KEY (id)) PARTITION BY HASH (id)"

try {
    Invoke-Cli @('status')
    Invoke-Cli @('list', '--table', $scratch)
    Invoke-Cli @('tree', '--table', $scratch)
    Invoke-Cli @('tree', '--table', $scratch, '--format', 'json', '--no-stats')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'build', '--key', 'created_at')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'add', '--definition', "$child=RANGE:2026-03-01..2026-04-01")
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'add', '--definition', "$child=RANGE:2026-03-01..2026-04-01", '--yes')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'detach', '--name', $child)
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'detach', '--name', $child, '--yes')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'attach', '--name', $child, '--definition', "$child=RANGE:2026-03-01..2026-04-01")
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'attach', '--name', $child, '--definition', "$child=RANGE:2026-03-01..2026-04-01", '--yes')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'truncate', '--name', $child)
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'truncate', '--name', $child, '--yes')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'drop', '--name', $child)
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'drop', '--name', $child, '--yes')

    # Refusals: PostgreSQL has no direct statement for these, and the
    # suggestion refuses instead of inventing an equivalent chain.
    Invoke-Cli -Expect 1 @('plan', '--table', $scratch, '--op', 'split', '--source', "${scratch}_p2", '--target', "${scratch}_p2a=RANGE:2026-02-01..2026-02-15", '--target', "${scratch}_p2b=RANGE:2026-02-15..2026-03-01")
    Invoke-Cli -Expect 1 @('plan', '--table', $scratch, '--op', 'merge', '--source', "${scratch}_p2", '--target', "${scratch}_pm=RANGE:2026-02-01..2026-03-01")
    Invoke-Cli -Expect 1 @('plan', '--table', $scratch, '--op', 'coalesce', '--count', '1')
    Invoke-Cli -Expect 1 @('plan', '--table', $scratch, '--op', 'exchange', '--name', "${scratch}_p2", '--target', "$stage=RANGE:2026-02-01..2026-03-01")
    Invoke-Cli -Expect 1 @('plan', '--table', $scratch, '--op', 'move', '--name', "${scratch}_p2", '--destination', 'pg_default', '--destination-kind', 'tablespace')
    Invoke-Cli -Expect 1 @('plan', '--table', $scratch, '--op', 'remove_partitioning')
    Invoke-Cli -Expect 1 @('plan', '--table', $scratch, '--op', 'analyze', '--name', "${scratch}_p2")

    # No action: retention has nothing to drop at this cutoff; a missing table
    # and a DEFAULT request on a plain table have nothing to act on.
    Invoke-Cli -Expect 2 @('plan', '--table', $scratch, '--op', 'retention', '--cutoff', '2026-02-15')
    Invoke-Cli -Expect 2 @('list', '--table', "${scratch}_missing")
    Invoke-Cli -Expect 2 @('add-default', '--table', $stage)

    # Structurally absent: the sub-partition protocols have no PostgreSQL
    # implementation at all, so the CLI reports absence (3), not a refusal.
    Invoke-Cli -Expect 3 @('plan', '--table', $scratch, '--op', 'sub_split', '--name', "${scratch}_p1", '--target', 's=RANGE:2026-02-01..2026-02-15')

    # Extension verbs. add-default is a plan by default (usage, 4), creates the
    # DEFAULT child only with --yes, and refuses under a HASH parent.
    Invoke-Cli -Expect 4 @('add-default', '--table', $scratch)
    Invoke-Cli -ApplyOnly @('add-default', '--table', $scratch, '--yes')
    Invoke-Cli @('list', '--table', $scratch)
    Invoke-Cli -Expect 1 @('add-default', '--table', $hash)

    # Table lifecycle. ``build`` is the CREATE-time partition clause and
    # ``table_drop`` is the whole-table DROP; ``status --table`` reports the
    # operation matrix plus the live partitions. Neither build nor table_drop
    # has a direct-statement probe, so the equivalent-support note never
    # applies to them: a refusal prints its alternatives instead.
    Invoke-Cli @('status', '--table', $scratch)
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'build', '--key', 'created_at')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'table_drop')
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'table_drop', '--yes')
}
finally {
    Clear-Scratch
}

Write-Host ''
Write-Host ('summary: passed={0} skipped={1} failed={2}' -f $script:passed, $script:skipped, $script:failed.Count)
foreach ($failure in $script:failed) {
    Write-Host "  failure: $failure" -ForegroundColor Red
}
if ($script:failed.Count -gt 0) { exit 1 }
