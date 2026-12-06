using System.Globalization;
using System.IO.Compression;
using System.Security.Cryptography;
using System.Text;
using XerToCsvConverter.BrowserProcessing;
using XerToCsvConverter.ProgrammeReview;
using Xunit;

namespace XerToCsvConverter.Core.Tests;

public sealed class BrowserMemoryScalingTests
{
    [Fact]
    public void Chunked_memory_stream_preserves_zip_bytes_across_segments_and_releases_drained_blocks()
    {
        var random = new Random(20261206);
        byte[] payloadA = new byte[190_000];
        byte[] payloadB = new byte[210_000];
        random.NextBytes(payloadA);
        random.NextBytes(payloadB);

        using var chunked = new ChunkedMemoryStream(16 * 1024);
        using (var archive = new ZipArchive(chunked, ZipArchiveMode.Create, leaveOpen: true))
        {
            using (Stream first = archive.CreateEntry("a.bin", CompressionLevel.NoCompression).Open())
                first.Write(payloadA);
            using (Stream second = archive.CreateEntry("b.bin", CompressionLevel.Fastest).Open())
                second.Write(payloadB);
        }

        Assert.True(chunked.Length > payloadA.Length);
        Assert.True(chunked.CapacityBytes >= chunked.Length);

        chunked.Position = 0;
        using (var verify = new ZipArchive(chunked, ZipArchiveMode.Read, leaveOpen: true))
        {
            using var copyA = new MemoryStream();
            verify.GetEntry("a.bin")!.Open().CopyTo(copyA);
            Assert.Equal(payloadA, copyA.ToArray());

            using var copyB = new MemoryStream();
            verify.GetEntry("b.bin")!.Open().CopyTo(copyB);
            Assert.Equal(payloadB, copyB.ToArray());
        }

        using var transferred = new MemoryStream();
        Span<byte> transferBuffer = stackalloc byte[32 * 1024];
        int read;
        while ((read = chunked.ReadAndRelease(transferBuffer)) > 0)
            transferred.Write(transferBuffer[..read]);

        Assert.Equal(chunked.Length, transferred.Length);
        Assert.Equal(0, chunked.ReadAndRelease(transferBuffer));

        transferred.Position = 0;
        using var transferredZip = new ZipArchive(transferred, ZipArchiveMode.Read);
        using var finalA = new MemoryStream();
        transferredZip.GetEntry("a.bin")!.Open().CopyTo(finalA);
        Assert.Equal(payloadA, finalA.ToArray());
    }

    [Fact]
    public void Review_row_values_match_dictionary_semantics_and_ordinal_csv_writer()
    {
        ProgrammeReviewTableContract contract = ProgrammeReviewContract.GetTable("01_XER_TASK");
        ReviewRowSchema schema = ReviewRowSchema.For(contract, contract.Columns, column => column.Name);
        ReviewRowValues row = schema.CreateRow();

        row["TASK_CODE"] = "A1000";
        row["task_name"] = "Foundation, \"Phase 1\"";
        row["ProjectCode"] = "J5001";

        Assert.Equal("A1000", row["task_code"]);
        Assert.True(row.ContainsKey("TASK_NAME"));
        Assert.False(row.ContainsKey("non_existent_column"));
        Assert.True(row.TryGetValue("projectcode", out string code));
        Assert.Equal("J5001", code);

        ReviewRowValues clone = row.Clone();
        clone["task_code"] = "A2000";
        Assert.Equal("A1000", row["task_code"]);
        Assert.Equal("A2000", clone["task_code"]);

        var dict = row.ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.OrdinalIgnoreCase);
        using var fastOut = new StringWriter();
        using var dictOut = new StringWriter();
        new BufferedCsvRecordWriter(fastOut).WriteProjected(schema.ColumnNames, row);
        new BufferedCsvRecordWriter(dictOut).WriteProjected(schema.ColumnNames, dict);
        Assert.Equal(dictOut.ToString(), fastOut.ToString());
    }

    [Fact]
    public async Task Review_table_row_filter_skips_unused_rows_while_still_validating_all_table_headers()
    {
        var validWithHugeUdf = new StringBuilder();
        validWithHugeUdf.Append("%T\tPROJECT\r\n%F\tproj_id\tlast_recalc_date\r\n%R\tP1\t2026-08-31\r\n");
        validWithHugeUdf.Append("%T\tUDFVALUE\r\n%F\tudf_type_id\tfk_id\tudf_text\r\n");
        for (int i = 0; i < 5000; i++)
            validWithHugeUdf.Append("%R\t1\t").Append(i).Append("\tUnused UDF payload\r\n");
        validWithHugeUdf.Append("%E\r\n");

        using (var stream = new MemoryStream(Encoding.UTF8.GetBytes(validWithHugeUdf.ToString()), writable: false))
        {
            XerDataStore parsed = await new XerParser(64, shareOwnedRowArrays: true, retainRowsForTables: BrowserMemoryLimits.ReviewSourceTables)
                .ParseXerStreamAsync(stream, "filtered.xer", null, default);
            Assert.NotNull(parsed.GetTable("PROJECT"));
            Assert.Null(parsed.GetTable("UDFVALUE"));
        }

        byte[] duplicateUnusedHeader = Encoding.UTF8.GetBytes(
            "%T\tPROJECT\r\n%F\tproj_id\tlast_recalc_date\r\n%R\tP1\t2026-08-31\r\n" +
            "%T\tUDFVALUE\r\n%F\tudf_type_id\tudf_type_id\r\n%R\t1\t2\r\n%E\r\n");
        using var invalidStream = new MemoryStream(duplicateUnusedHeader, writable: false);
        await Assert.ThrowsAsync<InvalidDataException>(() =>
            new XerParser(64, shareOwnedRowArrays: true, retainRowsForTables: BrowserMemoryLimits.ReviewSourceTables)
                .ParseXerStreamAsync(invalidStream, "invalid.xer", null, default));
    }

    [Fact]
    public async Task Programme_review_8_by_24mb_bundle_completes_with_bounded_heap_and_valid_hashes()
    {
        const int snapshotCount = 8;
        const int targetBytesPerFile = 24 * 1024 * 1024;

        byte[][] snapshotPayloads = new byte[snapshotCount][];
        var sources = new BrowserSource[snapshotCount];
        var snapshots = new List<ProgrammeReviewSnapshot>(snapshotCount);
        int[] readsByIndex = new int[snapshotCount];

        string? samplePath = TryFindRealSampleXer();
        string? baseSampleText = samplePath is not null ? File.ReadAllText(samplePath, XerTextEncoding.Windows1252) : null;

        for (int i = 0; i < snapshotCount; i++)
        {
            DateOnly monthUpdate = new(2026, i + 1, 1);
            DateOnly dataDate = new(2026, i + 1, DateTime.DaysInMonth(2026, i + 1));
            string tag = i == 0 ? "BL01" : $"26{i + 1:D2}";
            string name = $"J5001-C-{tag}_{dataDate:yyyyMMdd}.xer";
            byte[] content = Build24MbSchedule(baseSampleText, dataDate, i, targetBytesPerFile);
            Assert.True(content.Length >= targetBytesPerFile, $"Expected >= 24 MiB snapshot, got {content.Length} bytes.");

            snapshotPayloads[i] = content;
            sources[i] = new BrowserSource($"source-{i:D2}", name, content.LongLength);
            snapshots.Add(new ProgrammeReviewSnapshot
            {
                OriginalXerFilename = name,
                SnapshotKind = i == 0 ? ProgrammeReviewSnapshotKind.Baseline : ProgrammeReviewSnapshotKind.Update,
                SnapshotTag = tag,
                MonthUpdate = monthUpdate,
                DataDate = dataDate
            });
        }

        var indexByToken = sources
            .Select((source, idx) => (source.SourceToken, idx))
            .ToDictionary(item => item.SourceToken, item => item.idx, StringComparer.Ordinal);

        var session = new BrowserProcessingSession((source, token) =>
        {
            token.ThrowIfCancellationRequested();
            int idx = indexByToken[source.SourceToken];
            readsByIndex[idx]++;
            return Task.FromResult(snapshotPayloads[idx]);
        });

        for (int i = 0; i < snapshotCount; i++)
        {
            BrowserResult metadata = await session.RunAsync(new BrowserJob
            {
                JobId = $"meta-{i}",
                Generation = 1,
                Kind = "metadata",
                Sources = [sources[i]]
            });
            Assert.NotNull(metadata.SourceSha256);
            sources[i] = sources[i] with { SourceSha256 = metadata.SourceSha256 };
            snapshots[i] = snapshots[i] with { SourceSha256 = metadata.SourceSha256 };
        }

        // Because 8 x 24 MiB (192 MiB) exceeds the 64 MiB PendingRawBytesBudget, earlier uploads were evicted
        // during metadata scanning and will be cleanly reread once during parsing.
        var request = new ProgrammeReviewBundleRequest
        {
            ProjectCode = "J5001",
            ProjectName = "Large 8x24MB Browser Programme History",
            ProgrammeType = "C",
            ExportedAtUtc = new DateTimeOffset(2026, 9, 30, 0, 0, 0, TimeSpan.Zero),
            Snapshots = snapshots
        };

        BrowserResult bundle = await session.RunAsync(new BrowserJob
        {
            JobId = "programme-8x24mb",
            Generation = 1,
            Kind = "programme",
            Sources = sources,
            ProgrammeRequest = request
        });

        Assert.Equal(12, bundle.FileCount);
        Assert.Equal(8, bundle.ParsedSources);
        Assert.Equal(0, bundle.CacheHits);
        Assert.Equal(0, bundle.RetainedCacheBytes);
        Assert.True(readsByIndex[0] == 2, "Oldest metadata buffer should have been evicted and reread once during parse.");
        Assert.True(
            bundle.SampledManagedHeapHighWaterBytes < 1_900L * 1024 * 1024,
            $"Expected 8x24MB sampled managed heap high-water mark < 1.9 GiB, got {bundle.SampledManagedHeapHighWaterBytes / (1024 * 1024)} MiB.");

        using ChunkedMemoryStream zip = Assert.IsType<ChunkedMemoryStream>(bundle.ZipContent);
        zip.Position = 0;
        using var archive = new ZipArchive(zip, ZipArchiveMode.Read, leaveOpen: true);
        Assert.Equal(12, archive.Entries.Count);
        foreach ((string csvName, string expectedSha) in bundle.CsvSha256ByFile)
        {
            ZipArchiveEntry? entry = archive.GetEntry($"{bundle.BundleId}/{csvName}");
            Assert.NotNull(entry);
            using Stream stream = entry!.Open();
            string actualSha = Convert.ToHexString(SHA256.HashData(stream)).ToLowerInvariant();
            Assert.Equal(expectedSha, actualSha);
        }
    }

    private static string? TryFindRealSampleXer()
    {
        DirectoryInfo? dir = new(AppContext.BaseDirectory);
        while (dir is not null)
        {
            string candidate = Path.Combine(dir.FullName, "XER Sample", "2608-EBA_PAA_8.0 (draft).xer");
            if (File.Exists(candidate)) return candidate;
            dir = dir.Parent;
        }
        return null;
    }

    private static byte[] Build24MbSchedule(string? baseSampleText, DateOnly dataDate, int snapshotIndex, int targetBytes)
    {
        var sb = new StringBuilder(targetBytes + 512 * 1024);
        string dateStr = dataDate.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture) + " 08:00";

        if (baseSampleText is not null)
        {
            int endMarker = baseSampleText.LastIndexOf("%E", StringComparison.Ordinal);
            string body = endMarker >= 0 ? baseSampleText[..endMarker] : baseSampleText;
            // Replace PROJECT last_recalc_date row's date or build synthetic if needed; easiest is synthetic P6 tables
            // plus real schedule tables if single-project date matches, so let's update PROJECT last_recalc_date cleanly:
            sb.Append(RewriteProjectDataDate(body, dateStr));
        }
        else
        {
            sb.Append("%T\tPROJECT\r\n%F\tproj_id\tproj_short_name\tlast_recalc_date\r\n");
            sb.Append($"%R\tP1\tJ5001\t{dateStr}\r\n");
            sb.Append("%T\tCALENDAR\r\n%F\tclndr_id\tclndr_name\tclndr_type\tday_hr_cnt\tclndr_data\r\n");
            sb.Append("%R\tC1\tStandard 5d\tCA_Base\t8\t(0||CalendarData()(0||DaysOfWeek()(0||1()())(0||2()(0||0(s|08:00|f|16:00)()))(0||3()(0||0(s|08:00|f|16:00)()))(0||4()(0||0(s|08:00|f|16:00)()))(0||5()(0||0(s|08:00|f|16:00)()))(0||6()(0||0(s|08:00|f|16:00)()))(0||7()()))(0||Exceptions()()))\r\n");
            sb.Append("%T\tPROJWBS\r\n%F\twbs_id\tproj_id\tparent_wbs_id\twbs_short_name\twbs_name\r\n");
            sb.Append("%R\tW1\tP1\t\tJ5001\tRoot WBS\r\n");
            sb.Append("%T\tTASK\r\n%F\ttask_id\tproj_id\twbs_id\tclndr_id\ttask_type\tstatus_code\ttask_code\ttask_name\tearly_start_date\tearly_end_date\tlate_start_date\tlate_end_date\ttarget_start_date\ttarget_end_date\tremain_drtn_hr_cnt\ttarget_drtn_hr_cnt\ttotal_float_hr_cnt\tfree_float_hr_cnt\r\n");
            for (int t = 1; t <= 8000; t++)
                sb.Append($"%R\tT{t}\tP1\tW1\tC1\tTT_Task\tTK_NotStart\tA{t:D5}\tActivity {t} Snapshot {snapshotIndex}\t{dateStr}\t{dateStr}\t{dateStr}\t{dateStr}\t{dateStr}\t{dateStr}\t40\t40\t0\t0\r\n");
        }

        // Pad up to >= 24 MiB using a realistic mix of TASKACTV and UDFVALUE rows (matching real 24 MB P6 exports).
        sb.Append("%T\tUDFVALUE\r\n%F\tudf_type_id\tfk_id\tproj_id\tudf_text\r\n");
        int udfId = 1;
        while (sb.Length < targetBytes)
        {
            sb.Append("%R\t901\t").Append(udfId++).Append("\tP1\tExtended P6 custom field text payload for snapshot ")
              .Append(snapshotIndex).Append(" occurrence padding row ").Append(udfId).Append("\r\n");
        }
        sb.Append("%E\r\n");
        return XerTextEncoding.Windows1252.GetBytes(sb.ToString());
    }

    private static string RewriteProjectDataDate(string xerBody, string replacementDate)
    {
        string[] lines = xerBody.Split("\r\n");
        bool inProject = false;
        int recalcIndex = -1;
        for (int i = 0; i < lines.Length; i++)
        {
            string line = lines[i];
            if (line.StartsWith("%T\t", StringComparison.Ordinal))
            {
                inProject = string.Equals(line[3..].Trim(), "PROJECT", StringComparison.OrdinalIgnoreCase);
                recalcIndex = -1;
            }
            else if (inProject && line.StartsWith("%F\t", StringComparison.Ordinal))
            {
                string[] headers = line.Split('\t');
                recalcIndex = Array.FindIndex(headers, h => string.Equals(h.Trim(), "last_recalc_date", StringComparison.OrdinalIgnoreCase));
            }
            else if (inProject && recalcIndex > 0 && line.StartsWith("%R\t", StringComparison.Ordinal))
            {
                string[] cells = line.Split('\t');
                if (recalcIndex < cells.Length)
                {
                    cells[recalcIndex] = replacementDate;
                    lines[i] = string.Join('\t', cells);
                }
            }
        }
        return string.Join("\r\n", lines) + "\r\n";
    }
}
