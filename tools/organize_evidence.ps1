# organize_evidence.ps1 - groups the files in docs\evidence into one folder per test.
#
# Run from any folder:   .\tools\organize_evidence.ps1 (paths come from this script's location)
# (If PowerShell blocks scripts: powershell -ExecutionPolicy Bypass -File .\tools\organize_evidence.ps1)
#
# Files are only moved, never changed or deleted. Anything that matches no
# group stays in docs\evidence and is listed at the end, to place by hand.
# The folder list matches docs\evidence\README.md.

$evidence = Join-Path $PSScriptRoot "..\docs\evidence"      # same folder wherever it is run from

# Folder name -> the file-name patterns that belong in it (first match wins).
$groups = [ordered]@{
    "01_diagnosis"      = @("profile_landing*", "profile_*counts*", "landing_diag*")
    "02_run1"           = @("batch_log_run1*", "ingest_files_run1*", "job_run1*", "check_db_run1*",
                            "profile_run1*", "lateness*", "latency*")
    "03_alert"          = @("alert_demo*", "mailpit*", "freshness_incidents*", "*alert_demo*", "watcher*")
    "04_resilience"     = @("out_of_order*", "partial_file*")
    "05_load_test"      = @("load_test*")
    "06_improvement"    = @("improvement_*")
    "07_incident"       = @("incident_*", "lock_test*")
    "08_drill2"         = @("drill2_*")
    "09_kafka"          = @("kafka_*")
    "10_drill1"         = @("drill1_*")
    "11_new_checkpoint" = @("newckpt_*")
    "12_clean_clone"    = @("clone_*")
}

foreach ($folder in $groups.Keys) {
    $target = Join-Path $evidence $folder
    New-Item -ItemType Directory -Force -Path $target | Out-Null      # no error if it exists
    foreach ($pattern in $groups[$folder]) {
        # only loose files directly in docs\evidence, not ones already sorted
        Get-ChildItem -Path $evidence -File -Filter $pattern |
            Where-Object { $_.Name -ne "README.md" } |
            Move-Item -Destination $target
    }
}

# Whatever is left over needs a decision by hand.
$left = Get-ChildItem -Path $evidence -File | Where-Object { $_.Name -ne "README.md" }
if ($left) { "Not grouped (move by hand):"; $left.Name } else { "All evidence grouped." }
