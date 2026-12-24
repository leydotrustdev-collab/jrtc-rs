#Requires -Version 7.2
# Offline checks, run from the repository root as in CI.
$ErrorActionPreference = 'Stop'
$metadata = cargo metadata --locked --offline --format-version 1 --all-features
if ($LASTEXITCODE) { throw 'Cargo metadata failed' }
$graph = $metadata | ConvertFrom-Json
$package = $graph.packages[0]
if ($graph.packages.Count -ne 1 -or $package.name -ne 'jrtc-rs' -or
    $package.dependencies.Count -or $package.links -or
    $package.targets.kind -contains 'custom-build' -or $package.publish -isnot [array] -or
    $package.publish.Count -or $package.license -ne 'MIT') {
    throw 'Review required for a change to the dependency, licence or build boundary'
}
$production = Get-ChildItem src -Recurse -File
if ($production | Select-String -Pattern 'janus\.plugin\.|\b(broka|pyo3|python|kafka|redis|extern)\b') {
    throw 'Review production source for a plugin, broker or foreign runtime dependency'
}
'jrtc-rs only, zero dependencies, no build script, no publication, source boundary scan clean'

$rows = Import-Csv -LiteralPath "$PSScriptRoot/operations.csv"
foreach ($row in $rows) {
    $name = $row.operation
    $transport = $row.transport
    if (($row.PSObject.Properties | Where-Object { [string]::IsNullOrWhiteSpace($_.Value) }) -or
        $row.source_commit -cne 'cdde8bdb718af71d86b075f74a3ce2b26f12585b' -or
        $row.janus_version -ne '1.1.2' -or $row.evidence_status -ne 'source + synthetic' -or
        $name -cnotmatch '^[a-z-]+$' -or $row.fixture_path -cne "docs/baseline/fixtures/v1/$name.json") {
        throw "Incomplete or unexpected inventory entry $name $transport"
    }
    $hash = Get-FileHash -LiteralPath $row.fixture_path -Algorithm SHA256
    if ($hash.Hash -ne $row.fixture_sha256) { throw "Digest mismatch for $name" }
    $json = Get-Content -Raw -LiteralPath $row.fixture_path
    if ($json -match '"(apisecret|token|admin_secret|authorization)"\s*:|"(sdp|candidate)"\s*:\s*"(?!\[(omitted|candidate-[AB])\]")') {
        throw "Check fixture redaction for $name"
    }
    $trace = ($json | ConvertFrom-Json -AsHashtable)[$transport]
    if (!$trace.deliveries.Count -or (!$trace.request -and "$name/$transport" -ne 'events/WebSocket')) {
        throw "Missing trace for $name $transport"
    }
    # Check consistency within the synthetic data, without a runtime codec.
    $request = if ($transport -eq 'REST') { $trace.request.body } else { $trace.request }
    if ($name -notin 'events', 'poll' -and "$name/$transport" -ne 'info/REST') {
        if ($request.janus -cne $name.Split('-')[0] -or !$request.transaction) {
            throw "Mislabeled fixture request for $name $transport"
        }
        foreach ($delivery in $trace.deliveries) {
            if ($delivery.payload.transaction -cne $request.transaction) {
                throw "Unmatched fixture reply for $name $transport"
            }
        }
    }
    if ($name -eq 'message') {
        $order = if ($transport -eq 'REST') { 'event,ack' } else { 'ack,event' }
        if (($trace.deliveries.payload.janus -join ',') -ne $order) {
            throw "Lost message ordering case for $transport"
        }
    }
}
"Verified $($rows.Count) inventory entries, fixture digests, JSON, redaction markers, transaction pairs and message order"
