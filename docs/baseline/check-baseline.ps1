#Requires -Version 7.2
# Offline checks, run from the repository root as in CI.
$ErrorActionPreference = 'Stop'
$metadata = cargo metadata --locked --offline --format-version 1 --all-features
if ($LASTEXITCODE) { throw 'Cargo metadata failed' }
$graph = $metadata | ConvertFrom-Json
$package = $graph.packages | Where-Object { $_.id -eq $graph.resolve.root }
$lock = Get-FileHash -LiteralPath Cargo.lock -Algorithm SHA256
if ($lock.Hash -ne '57981B9C1C0D89477EEDC51AE0A1CDCCD25B7AC29B0BBBDD1117BE334B75AE4A' -or
    $graph.workspace_members.Count -ne 1 -or $package.name -ne 'jrtc-rs' -or
    (($package.dependencies.name | Sort-Object) -join ',') -cne 'serde,serde_json' -or
    $package.links -or
    $package.targets.kind -contains 'custom-build' -or $package.publish -isnot [array] -or
    $package.publish.Count -or $package.license -ne 'MIT') {
    throw 'Review required for a change to the dependency, licence or build boundary'
}
$external = @($graph.packages | Where-Object { $_.id -ne $package.id })
if ($external.Count -ne 11) { throw 'Unexpected dependency count' }
foreach ($crate in $external) {
    $licence = switch ($crate.name) {
        'memchr' { 'Unlicense OR MIT' }
        'unicode-ident' { '(MIT OR Apache-2.0) AND Unicode-3.0' }
        'zmij' { 'MIT' }
        default { 'MIT OR Apache-2.0' }
    }
    if ($crate.source -cne 'registry+https://github.com/rust-lang/crates.io-index' -or
        $crate.links -or $crate.license -cne $licence) {
        throw "Unexpected source, native linkage or licence for $($crate.name)"
    }
}
$production = Get-ChildItem src -Recurse -File
if ($production | Select-String -Pattern 'janus\.plugin\.|\b(broka|pyo3|python|kafka|redis|extern)\b') {
    throw 'Review production source for a plugin, broker or foreign runtime dependency'
}
'jrtc-rs, 2 direct dependencies, 11 locked crates, licences checked, no root build script or publication, source boundary scan clean'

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
