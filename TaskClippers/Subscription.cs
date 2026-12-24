using System.Threading.Channels;

namespace TaskClippers;

public struct Subscription<T>
{
    private readonly Channel<T> channel;

    internal Subscription(Channel<T> channel)
    {
        this.channel = channel;
    }

    public readonly void Unsubscribe()
    {
        // TryComplete вместо Complete: повторная отписка не должна бросать исключение.
        channel.Writer.TryComplete();
    }


    public readonly IAsyncEnumerable<T> ReadAllAsync(CancellationToken ct = default) => channel.Reader.ReadAllAsync(ct);
}
