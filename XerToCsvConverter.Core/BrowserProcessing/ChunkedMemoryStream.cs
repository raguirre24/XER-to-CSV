namespace XerToCsvConverter.BrowserProcessing;

/// <summary>
/// Seekable in-memory stream backed by fixed 64 KiB segments (below the 85,000-byte LOH threshold)
/// to avoid contiguous Large Object Heap array doubling in WebAssembly linear memory, while allowing
/// progressive segment release as completed ZIP chunks are transferred out of the worker.
/// </summary>
internal sealed class ChunkedMemoryStream : Stream
{
    public const int DefaultSegmentSize = 64 * 1024;

    private readonly int _segmentSize;
    private readonly List<byte[]?> _segments = new();
    private long _length;
    private long _position;
    private int _drainSegmentIndex;
    private int _drainSegmentOffset;
    private bool _disposed;

    public ChunkedMemoryStream(int segmentSize = DefaultSegmentSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(segmentSize);
        _segmentSize = segmentSize;
    }

    public long CapacityBytes => (long)_segments.Count * _segmentSize;

    public override bool CanRead => !_disposed;
    public override bool CanSeek => !_disposed;
    public override bool CanWrite => !_disposed;
    public override long Length
    {
        get { ThrowIfDisposed(); return _length; }
    }

    public override long Position
    {
        get { ThrowIfDisposed(); return _position; }
        set
        {
            ThrowIfDisposed();
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            _position = value;
        }
    }

    public override void Flush() => ThrowIfDisposed();

    public override int Read(byte[] buffer, int offset, int count)
    {
        ValidateBufferArguments(buffer, offset, count);
        return Read(buffer.AsSpan(offset, count));
    }

    public override int Read(Span<byte> buffer)
    {
        ThrowIfDisposed();
        if (buffer.IsEmpty || _position >= _length) return 0;

        int maxToRead = (int)Math.Min(buffer.Length, _length - _position);
        int totalRead = 0;
        while (totalRead < maxToRead)
        {
            int segmentIndex = (int)(_position / _segmentSize);
            int segmentOffset = (int)(_position % _segmentSize);
            byte[] segment = _segments[segmentIndex]
                ?? throw new InvalidOperationException("Cannot read from a segment that was already drained.");
            int copyCount = Math.Min(maxToRead - totalRead, _segmentSize - segmentOffset);
            segment.AsSpan(segmentOffset, copyCount).CopyTo(buffer.Slice(totalRead, copyCount));
            _position += copyCount;
            totalRead += copyCount;
        }
        return totalRead;
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
        ValidateBufferArguments(buffer, offset, count);
        Write(buffer.AsSpan(offset, count));
    }

    public override void Write(ReadOnlySpan<byte> buffer)
    {
        ThrowIfDisposed();
        if (buffer.IsEmpty) return;

        long targetEnd = checked(_position + buffer.Length);
        EnsureCapacity(targetEnd);

        int written = 0;
        while (written < buffer.Length)
        {
            int segmentIndex = (int)(_position / _segmentSize);
            int segmentOffset = (int)(_position % _segmentSize);
            byte[] segment = _segments[segmentIndex]
                ?? throw new InvalidOperationException("Cannot write to a segment that was already drained.");
            int copyCount = Math.Min(buffer.Length - written, _segmentSize - segmentOffset);
            buffer.Slice(written, copyCount).CopyTo(segment.AsSpan(segmentOffset, copyCount));
            _position += copyCount;
            written += copyCount;
        }
        if (_position > _length) _length = _position;
    }

    /// <summary>
    /// Reads up to <paramref name="destination"/> bytes sequentially from the start of the stream
    /// and immediately releases fully consumed segments so GC can reclaim them during transfer.
    /// </summary>
    public int ReadAndRelease(Span<byte> destination)
    {
        ThrowIfDisposed();
        if (destination.IsEmpty) return 0;

        long consumed = (long)_drainSegmentIndex * _segmentSize + _drainSegmentOffset;
        if (consumed >= _length) return 0;

        int maxToRead = (int)Math.Min(destination.Length, _length - consumed);
        int totalRead = 0;
        while (totalRead < maxToRead)
        {
            byte[] segment = _segments[_drainSegmentIndex]
                ?? throw new InvalidOperationException("Stream segment was already released.");
            int copyCount = Math.Min(maxToRead - totalRead, _segmentSize - _drainSegmentOffset);
            segment.AsSpan(_drainSegmentOffset, copyCount).CopyTo(destination.Slice(totalRead, copyCount));
            _drainSegmentOffset += copyCount;
            totalRead += copyCount;
            consumed += copyCount;

            if (_drainSegmentOffset == _segmentSize || consumed == _length)
            {
                _segments[_drainSegmentIndex] = null;
                _drainSegmentIndex++;
                _drainSegmentOffset = 0;
            }
        }
        return totalRead;
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        ThrowIfDisposed();
        long target = origin switch
        {
            SeekOrigin.Begin => offset,
            SeekOrigin.Current => checked(_position + offset),
            SeekOrigin.End => checked(_length + offset),
            _ => throw new ArgumentOutOfRangeException(nameof(origin))
        };
        if (target < 0) throw new IOException("Attempted to seek before the beginning of the stream.");
        _position = target;
        return _position;
    }

    public override void SetLength(long value)
    {
        ThrowIfDisposed();
        ArgumentOutOfRangeException.ThrowIfNegative(value);
        EnsureCapacity(value);
        if (value < _length)
        {
            int keepSegments = (int)((value + _segmentSize - 1) / _segmentSize);
            if (keepSegments < _segments.Count)
                _segments.RemoveRange(keepSegments, _segments.Count - keepSegments);
        }
        _length = value;
        if (_position > _length) _position = _length;
    }

    protected override void Dispose(bool disposing)
    {
        if (!_disposed && disposing)
        {
            _segments.Clear();
            _disposed = true;
        }
        base.Dispose(disposing);
    }

    private void EnsureCapacity(long requiredBytes)
    {
        int requiredSegments = (int)((requiredBytes + _segmentSize - 1) / _segmentSize);
        while (_segments.Count < requiredSegments)
            _segments.Add(new byte[_segmentSize]);
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed, this);
}
