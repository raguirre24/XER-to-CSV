using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Globalization;

namespace XerToCsvConverter;

public partial class XerTransformer
{
    // Export needs allowance/classification/warning values. The immutable empty
    // assessment has no source roots; each returned result is a record copy.
    private static readonly RelationshipFloatAssessment EmptyExportRelationshipAssessment = new();

    private sealed class RelationshipScheduleOptions
    {
        public DataRow? ProjectRow { get; }
        public DataRow? OptionRow { get; }
        public bool ProjectAmbiguous { get; }
        public bool OptionsAmbiguous { get; }
        public bool IsAmbiguous => ProjectAmbiguous || OptionsAmbiguous;
        public string DefaultCalendarId { get; }
        public string DataDateText { get; }
        public DateTime? DataDate { get; }
        public string LagCalendarInputText { get; }
        public string LagCalendar { get; }
        public string RetainedLogicText { get; }
        public string ProgressOverrideText { get; }
        public string OuterDependType { get; }
        public string Mode { get; }
        public string SsBasis { get; }

        public RelationshipScheduleOptions(DataRow? projectRow, DataRow? optionRow,
            bool projectAmbiguous, bool optionsAmbiguous)
        {
            ProjectRow = projectRow;
            OptionRow = optionRow;
            ProjectAmbiguous = projectAmbiguous;
            OptionsAmbiguous = optionsAmbiguous;
            DefaultCalendarId = RawText(projectRow, "clndr_id");
            DataDateText = RawText(projectRow, "last_recalc_date");
            DataDate = DateParser.TryParse(DataDateText);
            var rawLagCalendar = optionRow?.GetEvaluationField("sched_calendar_on_relationship_lag");
            LagCalendarInputText = rawLagCalendar?.RawValue.Trim() ?? "";
            LagCalendar = rawLagCalendar?.State == XerRawFieldState.Blank ? "rcal_Successor"
                : rawLagCalendar?.State == XerRawFieldState.Present ? LagCalendarInputText : "";
            RetainedLogicText = RawText(optionRow, "sched_retained_logic");
            ProgressOverrideText = RawText(optionRow, "sched_progress_override");
            OuterDependType = RawText(optionRow, "sched_outer_depend_type");
            Mode = IsAmbiguous ? "Unresolved" :
                (RetainedLogicText.ToUpperInvariant(), ProgressOverrideText.ToUpperInvariant()) switch
                {
                    ("Y", "N") => "RetainedLogic", ("N", "Y") => "ProgressOverride",
                    ("N", "N") => "ActualDates", _ => "Unresolved"
                };
            SsBasis = IsAmbiguous ? "Unresolved" : Mode == "ActualDates" ? "NotApplicable" :
                RawText(optionRow, "sched_lag_early_start_flag").ToUpperInvariant() switch
                { "Y" => "EarlyStart", "N" => "ActualStart", _ => "Unresolved" };
        }
    }

    private Dictionary<(string Source, string Project), RelationshipScheduleOptions> BuildProjectScheduleOptionsLookup(XerTable? options)
    {
        // Assemble both row owners before deriving immutable values. Record cloning
        // here would otherwise carry cached values from an incomplete project entry.
        var inputs = new Dictionary<(string Source, string Project),
            (DataRow? ProjectRow, DataRow? OptionRow, bool ProjectAmbiguous, bool OptionsAmbiguous)>();
        var projects = _dataStore.GetTable(TableNames.Project);
        if (IsTableValid(projects))
            foreach (var group in projects.Rows.GroupBy(row => (Source: row.SourceToken, Project: RawText(row, "proj_id"))))
                if (group.Key.Project.Length > 0)
                    inputs[group.Key] = (group.First(), null, group.Skip(1).Any(), false);
        if (IsTableValid(options))
            foreach (var group in options.Rows.GroupBy(row => (Source: row.SourceToken, Project: RawText(row, "proj_id"))))
                if (group.Key.Project.Length > 0)
                {
                    inputs.TryGetValue(group.Key, out var prior);
                    inputs[group.Key] = (prior.ProjectRow, group.First(), prior.ProjectAmbiguous, group.Skip(1).Any());
                }
        return inputs.ToDictionary(pair => pair.Key, pair => new RelationshipScheduleOptions(
            pair.Value.ProjectRow, pair.Value.OptionRow, pair.Value.ProjectAmbiguous, pair.Value.OptionsAmbiguous));
    }

    /// <summary>One assessment per TASKPRED row in input order. Does not mutate the store or export any files.</summary>
    public IReadOnlyList<RelationshipFloatAssessment> AssessRelationships(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var relationships = _dataStore.GetTable(TableNames.TaskPred);
        if (!IsTableValid(relationships)) return Array.Empty<RelationshipFloatAssessment>();
        var tasks = BuildRelationshipTaskLookup(_dataStore.GetTable(TableNames.Task));
        var calendars = BuildRelationshipCalendars();
        var options = BuildProjectScheduleOptionsLookup(_dataStore.GetTable("SCHEDOPTIONS"));
        var ordinals = new Dictionary<string, int>(StringComparer.Ordinal);
        var results = new List<RelationshipFloatAssessment>(relationships.RowCount);
        foreach (var row in relationships.Rows)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ordinals.TryGetValue(row.SourceToken, out int ordinal);
            ordinals[row.SourceToken] = ++ordinal;
            results.Add(AssessRelationship(row, tasks, calendars, options, ordinal, true, cancellationToken));
        }
        return results.AsReadOnly();
    }

    // Existing export entry point uses exactly the same evaluator, without materialising
    // the potentially large optional audit evidence for every edge in a browser export.
    private string CalculateFreeFloat(DataRow relationship, IReadOnlyDictionary<string, int> predIndexes,
        Dictionary<(string Source, string Task), RelationshipTask[]> tasks,
        Dictionary<(string Source, string Calendar), RelationshipCalendar> calendars,
        Dictionary<(string Source, string Project), RelationshipScheduleOptions> options) =>
        AssessRelationship(relationship, tasks, calendars, options, 0, false, default).FormattedDays;

    private RelationshipFloatAssessment AssessRelationship(DataRow row,
        Dictionary<(string Source, string Task), RelationshipTask[]> tasks,
        Dictionary<(string Source, string Calendar), RelationshipCalendar> calendars,
        Dictionary<(string Source, string Project), RelationshipScheduleOptions> scheduleOptions,
        int ordinal, bool includeEvidence, CancellationToken cancellationToken,
        ConcurrentDictionary<(string Source, string Calendar), string>? missingBaseCalendarsUsed = null)
    {
        cancellationToken.ThrowIfCancellationRequested();
        string Read(string field) => RawText(row, field);
        string Key(string id) => id.Length == 0 ? "" : CreateKey(row.SourceFilename, id);
        string type = Read("pred_type").ToUpperInvariant();
        var successor = ResolveRelationshipTask(tasks, row.SourceToken, Read("task_id"), Read("proj_id"));
        var predecessor = ResolveRelationshipTask(tasks, row.SourceToken, Read("pred_task_id"), Read("pred_proj_id"));
        string successorProject = successor?.ProjectId ?? Read("proj_id");
        string predecessorProject = predecessor?.ProjectId ?? Read("pred_proj_id");
        scheduleOptions.TryGetValue((row.SourceToken, successorProject), out var options);
        scheduleOptions.TryGetValue((row.SourceToken, predecessorProject), out var otherOptions);
        bool external = successorProject.Length > 0 && predecessorProject.Length > 0 && successorProject != predecessorProject;
        var assessment = includeEvidence ? new RelationshipFloatAssessment
            {
                FileName = row.OriginalSourceFilename, SourceNamespace = row.SourceFilename, SourceRowNumber = ordinal,
                RelationshipId = Read("task_pred_id"), RelationshipIdKey = Key(Read("task_pred_id")),
                ProjectIdKey = Key(successorProject), PredecessorProjectIdKey = Key(predecessorProject),
                SuccessorIdKey = successor is null ? "" : Key(Read("task_id")),
                PredecessorIdKey = predecessor is null ? "" : Key(Read("pred_task_id")),
                RelationshipType = type, PredecessorStatus = predecessor?.Status ?? "", SuccessorStatus = successor?.Status ?? "",
                SchedulingMode = options?.Mode ?? "Unresolved", SsLagBasis = options?.SsBasis ?? "Unresolved",
                LagCalendarSetting = options?.LagCalendar ?? "", RawLag = row.GetRawField("lag_hr_cnt").RawValue,
                ProjectDataDate = options?.DataDate,
                PredecessorCalendarKey = predecessor is null ? "" : Key(predecessor.CalendarId),
                InputEvidence = BuildRelationshipEvidence(row, predecessor, successor, otherOptions, options)
            } : EmptyExportRelationshipAssessment;
        RelationshipFloatAssessment Result(RelationshipFloatClassification classification, string reason, string message) =>
            assessment with
            {
                Classification = classification, ReasonCode = reason, Message = message,
                AllowanceStatus = classification switch
                {
                    RelationshipFloatClassification.Ignored => RelationshipAllowanceStatus.NoFiniteBound,
                    RelationshipFloatClassification.Historical => RelationshipAllowanceStatus.Historical,
                    RelationshipFloatClassification.MissingData => RelationshipAllowanceStatus.MissingData,
                    RelationshipFloatClassification.InvalidData => RelationshipAllowanceStatus.InvalidData,
                    _ => RelationshipAllowanceStatus.RequiresContext
                },
                CalculationBasis = classification switch
                {
                    RelationshipFloatClassification.Ignored => "IgnoredRelationship",
                    RelationshipFloatClassification.Historical => "HistoricalActualEvent",
                    RelationshipFloatClassification.Unsupported => "UnresolvedContext",
                    _ => "None"
                }
            };
        RelationshipFloatAssessment Missing(string reason, string message) => Result(RelationshipFloatClassification.MissingData, reason, message);
        RelationshipFloatAssessment Invalid(string reason, string message) => Result(RelationshipFloatClassification.InvalidData, reason, message);
        RelationshipFloatAssessment Unsupported(string reason, string message) => Result(RelationshipFloatClassification.Unsupported, reason, message);

        if (external && options is { IsAmbiguous: false } &&
            string.Equals(options.OuterDependType, "SD_None", StringComparison.OrdinalIgnoreCase))
            return Result(RelationshipFloatClassification.Ignored, "IgnoredExternalRelationship",
                "External relationship is ignored under the successor project's exported settings; no governing scheduling run is inferred.");

        if (predecessor is null || successor is null)
        {
            foreach (string field in new[] { "pred_task_id", "task_id" })
                if (tasks.TryGetValue((row.SourceToken, Read(field)), out var candidates) && candidates.Length != 1)
                    return Invalid("AmbiguousEndpointIdentity", "Duplicate source-local task IDs cannot establish a relationship endpoint.");
            return Missing("UnresolvedEndpointIdentity", "An endpoint is missing or its exported project identity does not match; no cross-source matching is performed.");
        }
        if (predecessor.ProjectId.Length == 0 || successor.ProjectId.Length == 0)
            return Missing("MissingProjectIdentity", "Both endpoints need an exported owning project identity.");
        if (predecessor.Status is not ("TK_NOTSTART" or "TK_ACTIVE" or "TK_COMPLETE") ||
            successor.Status is not ("TK_NOTSTART" or "TK_ACTIVE" or "TK_COMPLETE"))
            return Invalid("UnknownActivityStatus", "An endpoint has an unrecognised progress status.");
        if (type is not ("PR_FS" or "PR_SS" or "PR_FF" or "PR_SF"))
            return Unsupported("UnsupportedRelationshipType", "The relationship type is not FS, SS, FF or SF.");
        if (successor.Status == "TK_COMPLETE")
            return Result(RelationshipFloatClassification.Historical, "HistoricalSuccessor", "The successor is complete; there is no remaining successor event for this metric.");
        if (predecessor.Status == "TK_COMPLETE")
            return Result(RelationshipFloatClassification.Historical, "HistoricalFixedPredecessor", "There is no movable remaining predecessor event. A fixed historical release or unexpired lag may still affect the successor.");
        if (predecessor.Type == "TT_WBS" || successor.Type == "TT_WBS")
            return Result(RelationshipFloatClassification.Ignored, "IgnoredSummaryRelationship",
                "Direct WBS-summary relationships are ignored during scheduling; summary rollups are a separate dependency mechanism.");
        if (predecessor.Type is not ("TT_TASK" or "TT_RSRC" or "TT_MILE" or "TT_FINMILE") ||
            successor.Type is not ("TT_TASK" or "TT_RSRC" or "TT_MILE" or "TT_FINMILE"))
            return Unsupported("UnsupportedActivityType", predecessor.Type == "TT_LOE" || successor.Type == "TT_LOE"
                ? "LOE movement depends on its linked activity network; an independent remaining endpoint allowance cannot be established."
                : "The exported activity type has no supported remaining endpoint movement model.");
        foreach (var task in new[] { predecessor, successor })
        {
            if (task.ActualEndText.Length > 0 ||
                (task.Status == "TK_NOTSTART" && task.ActualStartText.Length > 0))
                return Invalid("InconsistentActivityState", "Actual dates conflict with the exported unfinished activity status; source dates are not repaired.");
            var start = RemainingEndpoint(task, true);
            var finish = RemainingEndpoint(task, false);
            if (start.Date.HasValue && finish.Date.HasValue && finish.Date < start.Date)
                return Invalid("ReversedRemainingPeriod", "An exported remaining finish precedes its remaining start.");
        }

        // An active predecessor needs the same evidence as an active successor.
        // Validate chronology before scheduling-mode exclusions so contradictory
        // actuals cannot receive a numeric finish allowance or a fixed-event label.
        foreach (var task in new[] { predecessor, successor }.Where(task => task.Status == "TK_ACTIVE"))
        {
            DateTime? actual = task.ActualStart;
            if (!actual.HasValue)
                return Result(task.ActualStartText.Length > 0
                        ? RelationshipFloatClassification.InvalidData : RelationshipFloatClassification.MissingData,
                    "UnresolvedActualStart", "Every active endpoint requires an explicit valid actual start; no source dates are repaired.");
            foreach (bool startEndpoint in new[] { true, false })
            {
                var remaining = RemainingEndpoint(task, startEndpoint);
                if (remaining.Date.HasValue && actual > remaining.Date)
                    return Invalid("ActualStartAfterRemainingEndpoint", "An active endpoint's actual start is after its exported remaining start or finish.");
            }
            var owningOptions = ReferenceEquals(task, predecessor) ? otherOptions : options;
            if (owningOptions?.ProjectAmbiguous == true || owningOptions?.DataDate is null)
                return Result(owningOptions?.ProjectAmbiguous == true || owningOptions?.DataDateText.Length > 0
                        ? RelationshipFloatClassification.InvalidData : RelationshipFloatClassification.MissingData,
                    "UnresolvedProjectDataDate", "Every active endpoint requires a valid unambiguous owning project Data Date.");
            if (actual > owningOptions.DataDate)
                return Unsupported("ActualStartAfterDataDate", "The recorded actual start is after its owning project's Data Date; remaining scheduling context is not established.");
        }
        if (external && (predecessor.Status == "TK_ACTIVE" || successor.Status == "TK_ACTIVE"))
            return Unsupported("UnverifiedMultiProjectProgressContext", "A progressed cross-project relationship needs the governing scheduling project and progress context; matching flags alone is insufficient.");

        if (predecessor.Status == "TK_ACTIVE" && (type == "PR_SF" ||
            (type == "PR_SS" && options is { Mode: "RetainedLogic" or "ProgressOverride", SsBasis: "ActualStart" })))
        {
            var fixedEvent = Result(RelationshipFloatClassification.Unsupported, "FixedActualPredecessorStart",
                "The relationship uses the predecessor's fixed actual start; remaining work delay cannot move this event. Any fixed release or unexpired lag is separate from remaining allowance.") with
            {
                AllowanceStatus = RelationshipAllowanceStatus.FixedEvent,
                CalculationBasis = "FixedActualStart"
            };
            return includeEvidence ? fixedEvent with
                { PredecessorEndpoint = predecessor.ActualStart, PredecessorEndpointField = "act_start_date" } : fixedEvent;
        }

        var rawLag = row.GetEvaluationField("lag_hr_cnt");
        if (rawLag.State != XerRawFieldState.Present)
            return Missing("MissingRelationshipLag", "An absent, truncated or blank lag cannot establish zero lag.");
        if (!decimal.TryParse(rawLag.RawValue, NumberStyles.Float, CultureInfo.InvariantCulture, out decimal lagHours))
            return Invalid("InvalidRelationshipLag", "Relationship lag is not a finite representable decimal hour value.");
        if (includeEvidence) assessment = assessment with { EffectiveLagHours = lagHours };

        bool activeSuccessor = successor.Status == "TK_ACTIVE";
        if (activeSuccessor)
        {
            if (options?.Mode is null or "Unresolved")
            {
                bool invalid = options?.IsAmbiguous == true ||
                    (options?.RetainedLogicText.Length > 0 &&
                     options?.ProgressOverrideText.Length > 0);
                return Result(invalid ? RelationshipFloatClassification.InvalidData : RelationshipFloatClassification.MissingData,
                    "UnresolvedProgressMode", "Progress-sensitive evaluation requires explicit unambiguous Retained Logic/Progress Override flags; absent flags do not imply Actual Dates.");
            }
            if (options.Mode == "ActualDates")
                return Unsupported("UnsupportedActualDatesProgressCase", "This progressed Actual Dates case is not verified; actual events are never moved or replaced by invented remaining events.");
            if (options.Mode == "ProgressOverride")
                return type == "PR_FS" && lagHours == 0
                    ? Result(RelationshipFloatClassification.Ignored, "IgnoredUnderExportedProgressOverride",
                        "Zero-lag FS has an unfinished predecessor and a successor started by the Data Date; ignored under the exported Progress Override setting.")
                    : Unsupported("UnsupportedProgressOverrideCase", "This progressed relationship is not the verified zero-lag FS override case; it is not assumed to be ignored.");
            if (type == "PR_SS")
                return Unsupported("UnsupportedProgressedRelationship", "The successor's actual start is fixed; substituting a remaining restart for SS requires an unverified progressed relationship rule.");
        }
        if (predecessor.Status == "TK_ACTIVE" && type is "PR_SS" or "PR_SF")
            return Unsupported("UnsupportedProgressedStartEndpoint", "An actual predecessor start cannot be substituted into the movable remaining-start solver; remaining SS/SF lag semantics are not verified.");

        var from = RemainingEndpoint(predecessor, type is "PR_SS" or "PR_SF");
        var to = RemainingEndpoint(successor, type is "PR_FS" or "PR_SS");
        if (includeEvidence)
            assessment = assessment with { PredecessorEndpoint = from.Date, PredecessorEndpointField = from.Field,
                SuccessorEndpoint = to.Date, SuccessorEndpointField = to.Field };
        if (from.Date is null || to.Date is null)
        {
            bool malformed = (from.Date is null && predecessor.Row.GetEvaluationField(from.Field).State == XerRawFieldState.Present) ||
                (to.Date is null && successor.Row.GetEvaluationField(to.Field).State == XerRawFieldState.Present);
            return malformed ? Invalid("InvalidRemainingEndpoint", "A selected remaining endpoint is malformed; no actual/early-date repair is made.")
                : Missing("MissingRemainingEndpoint", "A required remaining endpoint is unavailable; active endpoints require explicit remaining dates.");
        }
        if (!calendars.TryGetValue((row.SourceToken, predecessor.CalendarId), out var predecessorCalendar))
            return Missing("UnresolvedPredecessorCalendar", "The required predecessor calendar identity is absent.");
        if (predecessorCalendar.Calculator is null)
            return Invalid("InvalidPredecessorCalendar", predecessorCalendar.Failure ?? "The predecessor calendar cannot be resolved.");
        if (includeEvidence) assessment = assessment with { PredecessorHoursPerDay = predecessorCalendar.HoursPerDay };
        if (predecessorCalendar.HoursPerDay is not > 0)
            return Result(predecessorCalendar.HoursPerDayInput.State == XerRawFieldState.Present
                    ? RelationshipFloatClassification.InvalidData : RelationshipFloatClassification.MissingData,
                "UnresolvedPredecessorHoursPerDay", $"A positive predecessor hours-per-day factor is required; supplied day_hr_cnt='{predecessorCalendar.HoursPerDayInput.RawValue}'. Eight hours is not assumed.");
        WorkingDayCalculator lagCalendar = predecessorCalendar.Calculator;
        string lagKey = includeEvidence ? Key(predecessor.CalendarId) : "";
        string lagCalendarId = predecessor.CalendarId;
        string lagMissingBaseId = string.Empty;
        if (lagHours != 0)
        {
            if (options?.IsAmbiguous == true || !RelationshipLagCalendarPolicy.TryParse(options?.LagCalendar, out var kind))
                return Result(options?.IsAmbiguous == true || options?.LagCalendarInputText.Length > 0
                        ? RelationshipFloatClassification.InvalidData : RelationshipFloatClassification.MissingData,
                    "UnresolvedLagCalendarSetting", "Nonzero lag requires a recognised unambiguous lag-calendar setting; missing is not an explicit blank default.");
            if (external && (otherOptions is null || otherOptions.IsAmbiguous ||
                !RelationshipLagCalendarPolicy.TryParse(otherOptions.LagCalendar, out var otherKind) || otherKind != kind ||
                (kind == RelationshipLagCalendar.ProjectDefault && otherOptions.DefaultCalendarId != options!.DefaultCalendarId)))
                return Missing("ConflictingMultiProjectLagContext", "Both projects must resolve the same lag operation; no governing scheduling run is guessed.");
            string calendarId = kind == RelationshipLagCalendar.Successor ? successor.CalendarId : options!.DefaultCalendarId;
            if (kind is RelationshipLagCalendar.Successor or RelationshipLagCalendar.ProjectDefault)
            {
                if (!calendars.TryGetValue((row.SourceToken, calendarId), out var definition))
                    return Missing("UnresolvedLagCalendar", "The selected successor/project lag calendar identity is absent.");
                if (definition.Calculator is null)
                    return Invalid("InvalidLagCalendar", definition.Failure ?? "The selected lag calendar cannot be resolved.");
                lagCalendar = definition.Calculator;
                lagCalendarId = calendarId;
                lagMissingBaseId = definition.MissingBaseCalendarId;
                if (includeEvidence) lagKey = Key(calendarId);
            }
            else if (kind == RelationshipLagCalendar.TwentyFourHour)
            {
                lagCalendar = ContinuousRelationshipCalendar;
                lagCalendarId = string.Empty;
                lagKey = "24Hour";
            }
        }
        if (includeEvidence) assessment = assessment with { LagCalendarKey = lagHours == 0 ? "NotRequired" : lagKey };
        var suspension = ResolveRelationshipSuspension(predecessor);
        if (suspension.Failure.HasValue)
            return Result(suspension.Failure.Value, suspension.Reason!,
                "Predecessor suspension requires active task/resource work, a coherent actual start and valid closed suspend/resume dates. Open or absent bounds are not invented.");
        try
        {
            bool suspensionAdjusted = suspension.Start.HasValue && suspension.Finish > suspension.Start;
            WorkingDayCalculator movementCalendar = suspensionAdjusted
                ? predecessorCalendar.Calculator.WithNonWorkingPeriod(suspension.Start!.Value, suspension.Finish!.Value)
                : predecessorCalendar.Calculator;
            decimal hours = RelationshipFreeFloatCalculator.CalculateHours(movementCalendar, lagCalendar,
                from.Date.Value, to.Date.Value, lagHours, type is "PR_SS" or "PR_SF", cancellationToken);
            decimal days = hours / predecessorCalendar.HoursPerDay.Value;
            bool resourceEstimate = predecessor.Type == "TT_RSRC" || successor.Type == "TT_RSRC";
            bool predMissingBase = predecessorCalendar.MissingBaseCalendarId.Length > 0;
            bool lagMissingBase = lagMissingBaseId.Length > 0;
            bool missingBaseCalendar = predMissingBase || lagMissingBase;
            if (missingBaseCalendarsUsed is not null)
            {
                if (predMissingBase)
                    missingBaseCalendarsUsed.TryAdd((row.SourceToken, predecessor.CalendarId), predecessorCalendar.MissingBaseCalendarId);
                if (lagMissingBase)
                    missingBaseCalendarsUsed.TryAdd((row.SourceToken, lagCalendarId), lagMissingBaseId);
            }
            string message = resourceEstimate
                ? "Task-calendar estimate with a fixed successor endpoint; assigned-resource calendars, date rollups and leveling are not simulated."
                : "Signed predecessor-working-time allowance with a fixed successor endpoint and any valid closed suspension removed from movement availability; not a reschedule or native P6 driving flag.";
            if (missingBaseCalendar)
            {
                string[] missingIds = new[] { predecessorCalendar.MissingBaseCalendarId, lagMissingBaseId }
                    .Where(id => id.Length > 0).Distinct(StringComparer.Ordinal).ToArray();
                string baseDetail = missingIds.Length == 1
                    ? $"Referenced base calendar '{missingIds[0]}' is absent from this XER; local calendar rules were used and unexported base-calendar exceptions cannot be verified."
                    : $"Referenced base calendars {string.Join(", ", missingIds.Select(id => $"'{id}'"))} are absent from this XER; local calendar rules were used and unexported base-calendar exceptions cannot be verified.";
                message = $"{message} {baseDetail}";
            }
            return assessment with { Classification = RelationshipFloatClassification.Calculated,
                AllowanceStatus = resourceEstimate || missingBaseCalendar
                    ? RelationshipAllowanceStatus.Estimated : RelationshipAllowanceStatus.Finite,
                CalculationBasis = (resourceEstimate, missingBaseCalendar, suspensionAdjusted) switch
                {
                    (true, true, true) => "TaskCalendarResourceMissingBaseEstimateSuspensionAdjusted",
                    (true, true, false) => "TaskCalendarResourceMissingBaseEstimate",
                    (false, true, true) => "TaskCalendarMissingBaseEstimateSuspensionAdjusted",
                    (false, true, false) => "TaskCalendarMissingBaseEstimate",
                    (true, false, true) => "TaskCalendarResourceEstimateSuspensionAdjusted",
                    (true, false, false) => "TaskCalendarResourceEstimate",
                    (false, false, true) => "TaskCalendarSuspensionAdjusted",
                    _ => "TaskCalendarRemainingEndpoint"
                },
                ReasonCode = activeSuccessor ? type == "PR_SF" ? "CalculatedRetainedStartToFinish"
                    : "CalculatedRetainedRemainingRelationship" : "CalculatedRemainingRelationship",
                FloatHours = hours, FloatDays = days,
                Message = message };
        }
        catch (Exception ex) when (ex is InvalidDataException or ArgumentOutOfRangeException or OverflowException)
        {
            return Unsupported("UnprojectableCalendarBoundary", $"Calendar boundary could not be verified: {ex.Message}");
        }
    }

    private static (DateTime? Date, string Field) RemainingEndpoint(RelationshipTask task, bool start) =>
        start ? task.RemainingStart : task.RemainingFinish;

    private static (DateTime? Start, DateTime? Finish, RelationshipFloatClassification? Failure, string? Reason)
        ResolveRelationshipSuspension(RelationshipTask task)
    {
        string suspendText = task.SuspendText, resumeText = task.ResumeText;
        if (suspendText.Length == 0 && resumeText.Length == 0) return default;
        if (task.Status != "TK_ACTIVE" || task.Type is not ("TT_TASK" or "TT_RSRC"))
            return (null, null, RelationshipFloatClassification.InvalidData, "InconsistentSuspensionState");
        DateTime? suspend = task.Suspend, resume = task.Resume;
        if ((suspendText.Length > 0 && !suspend.HasValue) || (resumeText.Length > 0 && !resume.HasValue))
            return (null, null, RelationshipFloatClassification.InvalidData, "InvalidSuspensionBounds");
        if (!suspend.HasValue || !resume.HasValue)
            return (null, null, RelationshipFloatClassification.Unsupported, "UnresolvedSuspensionBounds");
        // P6 suspension/resumption takes effect at the beginning of each recorded day.
        // A same-day pair excludes no time; raw intraday clock differences do not reverse it.
        if (resume.Value.Date < suspend.Value.Date)
            return (null, null, RelationshipFloatClassification.InvalidData, "InvalidSuspensionBounds");
        if (suspend.Value.Date < task.ActualStart!.Value.Date)
            return (null, null, RelationshipFloatClassification.InvalidData, "InconsistentSuspensionState");
        return (suspend.Value.Date, resume.Value.Date, null, null);
    }

    private static IReadOnlyDictionary<string, RelationshipFieldEvidence> BuildRelationshipEvidence(DataRow relationship,
        RelationshipTask? predecessor, RelationshipTask? successor,
        RelationshipScheduleOptions? predecessorOptions, RelationshipScheduleOptions? successorOptions)
    {
        var evidence = new Dictionary<string, RelationshipFieldEvidence>(StringComparer.Ordinal);
        Add("relationship", relationship, ["task_pred_id", "task_id", "pred_task_id", "proj_id", "pred_proj_id", "pred_type", "lag_hr_cnt", "aref", "arls"]);
        foreach (var (prefix, task, options) in new[] { ("predecessor", predecessor, predecessorOptions), ("successor", successor, successorOptions) })
        {
            Add(prefix, task?.Row, ["task_id", "proj_id", "clndr_id", "task_type", "status_code", "act_start_date", "act_end_date",
                "restart_date", "reend_date", "early_start_date", "early_end_date", "remain_drtn_hr_cnt", "suspend_date", "resume_date",
                "expect_end_date", "cstr_type", "cstr_date", "cstr_type2", "cstr_date2"]);
            Add(prefix + "_project", options?.ProjectRow, ["proj_id", "clndr_id", "last_recalc_date"]);
            Add(prefix + "_options", options?.OptionRow, ["sched_retained_logic", "sched_progress_override", "sched_lag_early_start_flag",
                "sched_calendar_on_relationship_lag", "sched_outer_depend_type", "sched_use_expect_end_flag", "level_all_rsrc_flag",
                "level_keep_sched_date_flag", "level_within_float_flag", "sched_float_type", "sched_use_project_end_date_for_float"]);
            evidence[prefix + "_project.identity"] = new("", options?.ProjectAmbiguous == true ? "Ambiguous" : options?.ProjectRow is null ? "Missing" : "Unique");
            evidence[prefix + "_options.identity"] = new("", options?.OptionsAmbiguous == true ? "Ambiguous" : options?.OptionRow is null ? "Missing" : "Unique");
        }
        return new ReadOnlyDictionary<string, RelationshipFieldEvidence>(evidence);

        void Add(string prefix, DataRow? row, string[] fields)
        {
            foreach (string field in fields)
            {
                var raw = row?.GetRawField(field) ?? new XerRawField("", XerRawFieldState.AbsentHeader);
                var evaluation = row?.GetEvaluationField(field) ?? raw;
                evidence[prefix + "." + field] = new(raw.RawValue, EvidenceState(field, raw))
                {
                    EvaluationValue = evaluation == raw ? null : evaluation.RawValue,
                    EvaluationState = evaluation == raw ? null : EvidenceState(field, evaluation)
                };
            }
        }
    }

    private static string EvidenceState(string field, XerRawField raw)
    {
        if (raw.State != XerRawFieldState.Present) return raw.State.ToString();
        bool invalid = field.EndsWith("_date", StringComparison.Ordinal) || field is "aref" or "arls" or "cstr_date2"
            ? !DateParser.TryParse(raw.RawValue).HasValue
            : field is "lag_hr_cnt" or "remain_drtn_hr_cnt"
                ? !decimal.TryParse(raw.RawValue, NumberStyles.Float, CultureInfo.InvariantCulture, out _)
                : field == "sched_calendar_on_relationship_lag"
                    ? !RelationshipLagCalendarPolicy.TryParse(raw.RawValue, out _)
                    : field.EndsWith("_flag", StringComparison.Ordinal) || field is "sched_retained_logic" or "sched_progress_override" or "sched_use_project_end_date_for_float"
                        ? raw.RawValue.Trim().ToUpperInvariant() is not ("Y" or "N") : false;
        return invalid ? "Malformed" : "Valid";
    }
}
