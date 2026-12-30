#Requires -Version 7.2
# Run from the repository root. Measure just the fresh test process, excluding Cargo.
$ErrorActionPreference = 'Stop'
$build = cargo test --locked --test events --no-run --message-format=json
if ($LASTEXITCODE) { throw 'Could not build events integration test' }
$exe = @($build | ForEach-Object { $_ | ConvertFrom-Json } |
    Where-Object { $_.target.name -eq 'events' -and $_.profile.test -and $_.executable } |
    ForEach-Object { $_.executable })
if ($exe.Count -ne 1) { throw 'Expected one events test binary' }
$case = 'storm::stalled_reader_during_diagnostic_storm'
"Binary $([IO.Path]::GetFileName($exe[0])), --exact $case --nocapture --test-threads=1"
"Working set in bytes, sampled every 20 ms. Peak limit 64 MiB, first-to-last quarter median growth limit 16 MiB."
foreach ($trial in 1..3) {
    $info = [Diagnostics.ProcessStartInfo]::new($exe[0])
    $info.UseShellExecute = $false
    $info.CreateNoWindow = $true
    $info.RedirectStandardOutput = $true
    $info.Environment['JRTC_MEASURE_STORM'] = '1'
    foreach ($arg in @('--exact',$case,'--nocapture','--test-threads=1')) {
        $info.ArgumentList.Add($arg)
    }
    $samples = [Collections.Generic.List[long]]::new()
    $peak = 0L
    $cpu = 0
    $process = [Diagnostics.Process]::Start($info)
    try {
        $log = $process.StandardOutput.ReadToEndAsync()
        while (!$process.WaitForExit(20)) {
            $process.Refresh()
            try {
                $resident = $process.WorkingSet64
                if ($resident -gt 0) { $samples.Add($resident) }
                $peak = [Math]::Max($peak, [Math]::Max($resident,$process.PeakWorkingSet64))
                $cpu = $process.TotalProcessorTime.TotalMilliseconds
            } catch {
                if (!$process.HasExited) { throw }
            }
        }
        $result = $log.GetAwaiter().GetResult()
        $result.TrimEnd()
        "trial=$trial exit=$($process.ExitCode)"
        if ($process.ExitCode -ne 0 -or $result -notmatch '1 passed; 0 failed; 0 ignored' -or
            $result -notmatch 'rounds=128 ' -or $samples.Count -lt 8) { throw 'Missing successful storm or insufficient samples' }
        $n = [int][Math]::Floor($samples.Count / 4)
        $i = [int][Math]::Floor($n / 2)
        $first = @($samples | Select-Object -First $n | Sort-Object)[$i]
        $last = @($samples | Select-Object -Last $n | Sort-Object)[$i]
        $growth = $last - $first
        "samples=$($samples.Count) first_quarter_median=$first last_quarter_median=$last growth=$growth peak=$peak cpu_ms_at_last_sample=$cpu"
        if ($peak -gt 64MB -or $growth -gt 16MB) { throw 'Storm process exceeded the regression budget' }
    } finally {
        $process.Dispose()
    }
}
