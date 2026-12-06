using System.Collections.Frozen;

namespace XerToCsvConverter.BrowserProcessing;

internal static class BrowserMemoryLimits
{
    public const int MaxFiles = 36;
    public const int MaxStandardFiles = 36;

    public const int MaxFileMegabytes = 256;
    public const int MaxStandardFileMegabytes = 256;
    public const int MaxTotalMegabytes = 512;
    public const int MaxUploadedTotalMegabytes = 768;

    public const long MaxFileBytes = MaxFileMegabytes * 1024L * 1024L;
    public const long MaxStandardFileBytes = MaxStandardFileMegabytes * 1024L * 1024L;
    public const long MaxTotalBytes = MaxTotalMegabytes * 1024L * 1024L;
    public const long MaxUploadedTotalBytes = MaxUploadedTotalMegabytes * 1024L * 1024L;

    public const long HighMemoryWarningBytes = 128L * 1024L * 1024L;
    public const long PendingRawBytesBudget = 64L * 1024L * 1024L;
    public const long DefaultParsedCacheBudgetBytes = 256L * 1024L * 1024L;
    public const long MaxParsedCacheBudgetBytes = 512L * 1024L * 1024L;
    public const long MultiSourceCacheBypassBytes = 96L * 1024L * 1024L;

    public static readonly FrozenSet<string> ReviewSourceTables = new[]
    {
        TableNames.Task,
        TableNames.Project,
        TableNames.ProjWbs,
        TableNames.TaskPred,
        TableNames.ActvType,
        TableNames.ActvCode,
        TableNames.TaskActv,
        TableNames.Calendar,
        TableNames.Rsrc,
        TableNames.TaskRsrc,
        TableNames.Umeasure,
        "SCHEDOPTIONS",
        "RSRCCURVDATA"
    }.ToFrozenSet(StringComparer.OrdinalIgnoreCase);
}
