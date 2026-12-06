using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Frozen;

namespace XerToCsvConverter;

internal sealed class ReviewRowSchema
{
    private static readonly ConcurrentDictionary<object, ReviewRowSchema> Cache = new(ReferenceEqualityComparer.Instance);

    public string[] ColumnNames { get; }
    public FrozenDictionary<string, int> ColumnIndexes { get; }

    private ReviewRowSchema(string[] columnNames)
    {
        ColumnNames = columnNames;
        var indexes = new Dictionary<string, int>(columnNames.Length, StringComparer.OrdinalIgnoreCase);
        for (int index = 0; index < columnNames.Length; index++)
            indexes[columnNames[index]] = index;
        ColumnIndexes = indexes.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);
    }

    public static ReviewRowSchema For<TColumn>(object contractKey, IReadOnlyList<TColumn> columns, Func<TColumn, string> nameSelector)
    {
        ArgumentNullException.ThrowIfNull(contractKey);
        ArgumentNullException.ThrowIfNull(columns);
        ArgumentNullException.ThrowIfNull(nameSelector);
        return Cache.GetOrAdd(contractKey, _ =>
        {
            var names = new string[columns.Count];
            for (int index = 0; index < columns.Count; index++)
                names[index] = nameSelector(columns[index]);
            return new ReviewRowSchema(names);
        });
    }

    public ReviewRowValues CreateRow()
    {
        var values = new string[ColumnNames.Length];
        Array.Fill(values, string.Empty);
        return new ReviewRowValues(this, values);
    }
}

/// <summary>
/// Compact fixed-schema row dictionary backed by an ordinal string[] array instead of per-row hash buckets.
/// </summary>
internal sealed class ReviewRowValues : IReadOnlyDictionary<string, string>
{
    private readonly ReviewRowSchema _schema;
    private readonly string[] _values;

    internal ReviewRowValues(ReviewRowSchema schema, string[] values)
    {
        _schema = schema;
        _values = values;
    }

    internal ReviewRowSchema Schema => _schema;
    internal ReadOnlySpan<string> OrderedValues => _values;

    internal string GetAt(int index) => _values[index];
    internal void SetAt(int index, string? value) => _values[index] = value ?? string.Empty;

    internal bool MatchesColumns(IReadOnlyList<string> names)
    {
        if (ReferenceEquals(_schema.ColumnNames, names)) return true;
        if (names.Count != _schema.ColumnNames.Length) return false;
        for (int index = 0; index < names.Count; index++)
            if (!string.Equals(_schema.ColumnNames[index], names[index], StringComparison.Ordinal))
                return false;
        return true;
    }

    internal ReviewRowValues Clone() => new(_schema, (string[])_values.Clone());

    public string this[string key]
    {
        get => _schema.ColumnIndexes.TryGetValue(key, out int index)
            ? _values[index]
            : throw new KeyNotFoundException($"Column '{key}' is not part of this review table schema.");
        set
        {
            if (!_schema.ColumnIndexes.TryGetValue(key, out int index))
                throw new KeyNotFoundException($"Column '{key}' is not part of this review table schema.");
            _values[index] = value ?? string.Empty;
        }
    }

    public IEnumerable<string> Keys => _schema.ColumnNames;
    public IEnumerable<string> Values => _values;
    public int Count => _values.Length;

    public bool ContainsKey(string key) => _schema.ColumnIndexes.ContainsKey(key);

    public bool TryGetValue(string key, out string value)
    {
        if (_schema.ColumnIndexes.TryGetValue(key, out int index))
        {
            value = _values[index];
            return true;
        }
        value = string.Empty;
        return false;
    }

    public IEnumerator<KeyValuePair<string, string>> GetEnumerator()
    {
        for (int index = 0; index < _values.Length; index++)
            yield return new KeyValuePair<string, string>(_schema.ColumnNames[index], _values[index]);
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}
