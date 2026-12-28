#Requires -Version 7.2
# Offline checks, run from the repository root as in CI.
$ErrorActionPreference = 'Stop'
$metadata = cargo metadata --locked --offline --format-version 1 --all-features
if ($LASTEXITCODE) { throw 'Cargo metadata failed' }
$graph = $metadata | ConvertFrom-Json
$package = $graph.packages | Where-Object { $_.id -eq $graph.resolve.root }
$lock = Get-FileHash -LiteralPath Cargo.lock -Algorithm SHA256
$runtime = 'base64','fastrand','futures-util','http','http-body-util','httparse','hyper','hyper-util','ring','serde','serde_json','tokio','tokio-rustls','tokio-websockets','webpki-roots'
$dev = 'rcgen','tokio','tokio-tungstenite'
$normal = @($package.dependencies | Where-Object { $null -eq $_.kind })
$tests = @($package.dependencies | Where-Object { $_.kind -eq 'dev' })
if ($lock.Hash -ne 'BDC6A370B182E3B789B02CDE10C762810E391074901B23DA2F810B52332FA870' -or
    $graph.workspace_members.Count -ne 1 -or $package.name -ne 'jrtc-rs' -or
    (Compare-Object -CaseSensitive $runtime $normal.name) -or
    (Compare-Object -CaseSensitive $dev $tests.name) -or
    $package.dependencies.Count -ne ($runtime.Count + $dev.Count) -or
    ($package.dependencies | Where-Object { $_.req -notmatch '^=\d+\.\d+\.\d+$' }) -or
    $package.links -or
    $package.targets.kind -contains 'custom-build' -or $package.publish -isnot [array] -or
    $package.publish.Count -or $package.license -ne 'MIT') {
    throw 'Review required for a change to the dependency, licence or build boundary'
}
$external = @($graph.packages | Where-Object { $_.id -ne $package.id })
if ($external.Count -ne 112) { throw 'Unexpected dependency count' }
foreach ($crate in $external) {
    $licence = switch ($crate.name) {
        { $_ -in 'bytes','data-encoding','mio','nom','slab','synstructure','tokio','tokio-macros','tokio-tungstenite','tokio-util','tokio-websockets','zmij' } { 'MIT' }
        { $_ -in 'http-body','http-body-util','hyper','hyper-util','try-lock','want' } { 'MIT' }
        { $_ -in 'atomic-waker','autocfg','bit-vec','const-oid','fastrand','pin-project-lite','zeroize' } { 'Apache-2.0 OR MIT' }
        { $_ -in 'asn1-rs-impl','minimal-lexical','rusticata-macros' } { 'MIT/Apache-2.0' }
        { $_ -in 'rustls-webpki','untrusted' } { 'ISC' }
        'ring' { 'Apache-2.0 AND ISC' }
        'rustls' { 'Apache-2.0 OR ISC OR MIT' }
        'webpki-roots' { 'CDLA-Permissive-2.0' }
        'subtle' { 'BSD-3-Clause' }
        'r-efi' { 'MIT OR Apache-2.0 OR LGPL-2.1-or-later' }
        'wasi' { 'Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT' }
        'memchr' { 'Unlicense OR MIT' }
        'unicode-ident' { '(MIT OR Apache-2.0) AND Unicode-3.0' }
        default { 'MIT OR Apache-2.0' }
    }
    $links = if ($crate.name -ceq 'ring') { 'ring_core_0_17_14_' } else { $null }
    if ($crate.source -cne 'registry+https://github.com/rust-lang/crates.io-index' -or
        $crate.links -cne $links -or $crate.license -cne $licence) {
        throw "Unexpected source, native linkage or licence for $($crate.name)"
    }
}
$tree = cargo tree --locked --offline --workspace --all-features --edges normal --prefix none
if ($LASTEXITCODE -or ($tree -match '^(rcgen|tokio-tungstenite|tungstenite|log|tracing) ')) {
    throw 'Review the runtime graph for test dependencies or payload logging'
}
$production = Get-ChildItem src -Recurse -File
if ($production | Select-String -Pattern 'janus\.plugin\.|\b(broka|pyo3|python|kafka|redis|extern)\b') {
    throw 'Review production source for a plugin, broker or foreign runtime dependency'
}
'jrtc-rs, 15 runtime and 3 dev dependency entries, 112 locked crates, licences and ring linkage checked, no root build script or publication, source boundary scan clean'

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
