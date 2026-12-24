using System.Threading.Channels;

namespace TaskClippers;

public struct Publisher<T>
{
    private readonly ChannelWriter<T> writer;

    internal Publisher(ChannelWriter<T> writer)
    {
        this.writer = writer;
    }

    public readonly ValueTask WriteAsync(T value, CancellationToken ct = default) => writer.WriteAsync(value, ct);
    public readonly bool TryWrite(T value) => writer.TryWrite(value);
}
