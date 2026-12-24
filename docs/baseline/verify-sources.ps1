# Re-read only the pinned public GitHub archives. Do not extract or execute them.
#Requires -Version 7.2
$ErrorActionPreference = 'Stop'
$references = @(
    @('Leydotpy/jrtc', 'cdde8bdb718af71d86b075f74a3ce2b26f12585b', 75),
    @('Leydotpy/jrtc', 'b0998af03c0702302855cc7c52c3dd53ac7a32af', 73),
    @('Leydotpy/jrtc-signalling', '463fb6e168f90da57caa95cf3188e756dba312d2', 5),
    @('meetecho/janus-gateway', 'e8d1395d3de9caa5e244605ec1a7281cd7d3ecf1', 10)
)

$client = [Net.Http.HttpClient]::new()
try {
    foreach ($reference in $references) {
        $repo, $sha, $count = $reference
        $project = $repo.Split('/')[1]
        $file = Join-Path $PSScriptRoot "sources/$project-$sha.sha256"
        $entries = Get-Content -LiteralPath $file
        if ($entries.Count -ne $count) { throw "Incomplete manifest for $sha" }
        $bytes = $client.GetByteArrayAsync("https://codeload.github.com/$repo/zip/$sha").GetAwaiter().GetResult()
        $archive = [IO.Compression.ZipArchive]::new([IO.MemoryStream]::new($bytes))
        try {
            $seen = [Collections.Generic.HashSet[string]]::new()
            foreach ($line in $entries) {
                if ($line -cnotmatch '^([a-f0-9]{64})  (.+)$') { throw "Bad entry in $file" }
                $expected, $path = $Matches[1], $Matches[2]
                if (!$seen.Add($path)) { throw "Duplicate path in $file" }
                $entry = $archive.GetEntry("$project-$sha/$path")
                if (!$entry) { throw "Missing $path at $sha" }
                $stream = $entry.Open()
                try { $actual = [Convert]::ToHexString([Security.Cryptography.SHA256]::HashData($stream)) }
                finally { $stream.Dispose() }
                if ($actual -ne $expected) { throw "Digest mismatch for $path at $sha" }
            }
            if ($project -eq 'jrtc' -and @($archive.Entries | Where-Object Name).Count -ne $count) {
                throw "Unlisted files at $sha"
            }
            "$repo $sha verified $count SHA-256 digests"
        } finally { $archive.Dispose() }
    }
} finally { $client.Dispose() }
