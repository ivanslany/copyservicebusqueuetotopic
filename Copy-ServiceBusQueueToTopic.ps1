# =============================================================================
# Copy-ServiceBusQueueToTopic.ps1
#
# Účel  : Skopíruje správy zo Service Bus Queue do Topicu pomocou PEEK –
#         pôvodné správy v queue ostanú NEDOTKNUTÉ.
#
# Prereq: PowerShell 7+, NuGet balík Azure.Messaging.ServiceBus
# =============================================================================

[CmdletBinding()]
param (
    [Parameter(Mandatory)]
    [string]$ConnectionString,          # Connection string namespace (Manage rights)

    [Parameter(Mandatory)]
    [string]$SourceQueueName,           # Názov zdrojovej queue

    [Parameter(Mandatory)]
    [string]$TargetTopicName,           # Názov cieľového topicu

    [int]$BatchSize        = 250,       # Počet správ na jedno Peek volanie (max 250)
    [int]$SendBatchMaxSize = 100,       # Počet správ na jeden Send batch
    [switch]$DryRun                     # Iba peek + log, nič sa neposiela
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

# ---------------------------------------------------------------------------
# 1. Závislosť – Azure.Messaging.ServiceBus NuGet
# ---------------------------------------------------------------------------
$nugetDir = "$PSScriptRoot\nuget"

function Ensure-NuGetPackage {
    param([string]$PackageId, [string]$Version)
    $pkgPath = "$nugetDir\$PackageId.$Version\lib\net8.0\$PackageId.dll"
    if (-not (Test-Path $pkgPath)) {
        Write-Host "  Sťahujem NuGet balík $PackageId $Version ..."
        $null = New-Item -ItemType Directory -Force $nugetDir
        $nupkgUrl = "https://www.nuget.org/api/v2/package/$PackageId/$Version"
        $nupkgFile = "$nugetDir\$PackageId.$Version.nupkg"
        Invoke-WebRequest -Uri $nupkgUrl -OutFile $nupkgFile
        Expand-Archive -Path $nupkgFile -DestinationPath "$nugetDir\$PackageId.$Version" -Force
    }
    return $pkgPath
}

try {
    # Skús načítať z GAC / už načítaného assembly
    [void][Azure.Messaging.ServiceBus.ServiceBusClient]
    Write-Host "[OK] Azure.Messaging.ServiceBus assembly je už načítané."
} catch {
    Write-Host "[INFO] Načítavam Azure.Messaging.ServiceBus zo NuGet..."
    $deps = @(
        @{ Id = "Azure.Messaging.ServiceBus"; Version = "7.18.1" },
        @{ Id = "Azure.Core";                 Version = "1.44.1"  },
        @{ Id = "System.Memory";              Version = "4.5.5"   },
        @{ Id = "System.Buffers";             Version = "4.5.1"   }
    )

    foreach ($dep in $deps) {
        $dll = Ensure-NuGetPackage -PackageId $dep.Id -Version $dep.Version
        # Fallback na netstandard2.0 ak net8.0 chýba
        if (-not (Test-Path $dll)) {
            $dll = $dll -replace "net8.0", "netstandard2.0"
        }
        if (Test-Path $dll) {
            try { Add-Type -Path $dll -ErrorAction SilentlyContinue } catch {}
        }
    }
}

# ---------------------------------------------------------------------------
# 2. Pomocné funkcie
# ---------------------------------------------------------------------------
function Format-Elapsed([System.Diagnostics.Stopwatch]$sw) {
    $e = $sw.Elapsed
    return "{0:D2}:{1:D2}:{2:D2}" -f [int]$e.TotalHours, $e.Minutes, $e.Seconds
}

function Clone-Message([Azure.Messaging.ServiceBus.ServiceBusReceivedMessage]$src) {
    $dst = [Azure.Messaging.ServiceBus.ServiceBusMessage]::new($src.Body)

    # Systémové properties
    if ($src.MessageId)    { $dst.MessageId    = $src.MessageId    }
    if ($src.ContentType)  { $dst.ContentType  = $src.ContentType  }
    if ($src.CorrelationId){ $dst.CorrelationId= $src.CorrelationId}
    if ($src.Subject)      { $dst.Subject      = $src.Subject      }
    if ($src.To)           { $dst.To           = $src.To           }
    if ($src.ReplyTo)      { $dst.ReplyTo      = $src.ReplyTo      }
    if ($src.ReplyToSessionId) { $dst.ReplyToSessionId = $src.ReplyToSessionId }
    if ($src.SessionId)    { $dst.SessionId    = $src.SessionId    }
    if ($src.PartitionKey) { $dst.PartitionKey = $src.PartitionKey }

    # TTL – zachovaj zostatok životnosti správy
    if ($src.TimeToLive -and $src.TimeToLive -ne [System.TimeSpan]::MaxValue) {
        $remaining = $src.ExpiresAt - [System.DateTimeOffset]::UtcNow
        if ($remaining.TotalSeconds -gt 1) {
            $dst.TimeToLive = $remaining
        } else {
            Write-Warning "  Správa $($src.MessageId) má TTL < 1s, preskakujem."
            return $null
        }
    }

    # Custom / Application properties
    foreach ($key in $src.ApplicationProperties.Keys) {
        $dst.ApplicationProperties[$key] = $src.ApplicationProperties[$key]
    }

    return $dst
}

# ---------------------------------------------------------------------------
# 3. Hlavná logika
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "=================================================="
Write-Host " Service Bus Queue → Topic Kopírovač (PEEK only)"
Write-Host "=================================================="
Write-Host " Zdroj  : $SourceQueueName"
Write-Host " Cieľ   : $TargetTopicName"
Write-Host " DryRun : $($DryRun.IsPresent)"
Write-Host " Batch  : Peek=$BatchSize  Send=$SendBatchMaxSize"
Write-Host "=================================================="
Write-Host ""

if ($DryRun) {
    Write-Host "[DRY RUN] Správy sa NEBUDÚ posielať do topicu."
    Write-Host ""
}

$sw = [System.Diagnostics.Stopwatch]::StartNew()

$client   = [Azure.Messaging.ServiceBus.ServiceBusClient]::new($ConnectionString)
$receiver = $client.CreateReceiver(
    $SourceQueueName,
    (New-Object Azure.Messaging.ServiceBus.ServiceBusReceiverOptions -Property @{
        ReceiveMode = [Azure.Messaging.ServiceBus.ServiceBusReceiveMode]::PeekLock
    })
)
$sender = $client.CreateSender($TargetTopicName)

$totalPeeked  = 0
$totalSent    = 0
$totalSkipped = 0
$fromSeq      = 0L   # Sequence number odkiaľ začíname ďalší peek

try {
    do {
        # --- PEEK dávky správ (READ-ONLY, queue sa nemení) ---
        $peeked = $receiver.PeekMessagesAsync($BatchSize, $fromSeq).GetAwaiter().GetResult()

        if ($peeked.Count -eq 0) {
            Write-Host "[INFO] Žiadne ďalšie správy (fromSeq=$fromSeq). Koniec."
            break
        }

        $totalPeeked += $peeked.Count
        Write-Host "[PEEK] fromSeq=$fromSeq  získaných=$($peeked.Count)  celkom=$totalPeeked  čas=$(Format-Elapsed $sw)"

        # Posun sequence number pre ďalšiu iteráciu
        $fromSeq = ($peeked | Sort-Object SequenceNumber | Select-Object -Last 1).SequenceNumber + 1

        if ($DryRun) { continue }

        # --- Rozdeľ na send-batche a odošli ---
        $chunks = [System.Collections.Generic.List[object]]::new()
        $chunk  = [System.Collections.Generic.List[object]]::new()

        foreach ($msg in $peeked) {
            $cloned = Clone-Message $msg
            if ($null -eq $cloned) { $totalSkipped++; continue }
            $chunk.Add($cloned)
            if ($chunk.Count -ge $SendBatchMaxSize) {
                $chunks.Add($chunk)
                $chunk = [System.Collections.Generic.List[object]]::new()
            }
        }
        if ($chunk.Count -gt 0) { $chunks.Add($chunk) }

        foreach ($sendChunk in $chunks) {
            $batch = $sender.CreateMessageBatchAsync().GetAwaiter().GetResult()
            $overflow = [System.Collections.Generic.List[object]]::new()

            foreach ($m in $sendChunk) {
                if (-not $batch.TryAddMessage($m)) {
                    # Správa je príliš veľká pre batch – pošli individuálne
                    $overflow.Add($m)
                }
            }

            if ($batch.Count -gt 0) {
                $sender.SendMessagesAsync($batch).GetAwaiter().GetResult()
                $totalSent += $batch.Count
            }

            foreach ($m in $overflow) {
                $sender.SendMessageAsync($m).GetAwaiter().GetResult()
                $totalSent++
                Write-Host "  [OVERFLOW] Veľká správa odoslaná individuálne: $($m.MessageId)"
            }
        }

        Write-Host "  → Odoslaných do topicu: $totalSent  preskočených: $totalSkipped"

    } while ($peeked.Count -eq $BatchSize)

} finally {
    $receiver.DisposeAsync().GetAwaiter().GetResult()
    $sender.DisposeAsync().GetAwaiter().GetResult()
    $client.DisposeAsync().GetAwaiter().GetResult()
    $sw.Stop()
}

# ---------------------------------------------------------------------------
# 4. Záverečný súhrn
# ---------------------------------------------------------------------------
Write-Host ""
Write-Host "=================================================="
Write-Host " HOTOVO"
Write-Host "=================================================="
Write-Host " Celkom peek-nutých : $totalPeeked"
Write-Host " Celkom odoslaných  : $totalSent"
Write-Host " Preskočených (TTL) : $totalSkipped"
Write-Host " Celkový čas        : $(Format-Elapsed $sw)"
Write-Host "=================================================="

if ($DryRun) {
    Write-Host ""
    Write-Host "[DRY RUN] Žiadna správa nebola odoslaná. Spusti bez -DryRun pre ostrý beh."
}
