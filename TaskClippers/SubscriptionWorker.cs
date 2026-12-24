using System.Threading.Channels;

namespace TaskClippers;

public struct SubscriptionWorker<T>
{
    private readonly ChannelReader<T> reader;
    private readonly Channel<T> channel;

    internal SubscriptionWorker(Channel<T> channel)
    {
        this.channel = channel;
        reader = channel.Reader;
    }

    public event Action<T>? OnGetData;

    public readonly async Task ReadAllAsync(CancellationToken ct = default)
    {
        await foreach (var item in reader.ReadAllAsync(ct))
        {
            OnGetData?.Invoke(item);
        }
    }

    public readonly void Unsubscribe()
    {
        // TryComplete вместо Complete: повторная отписка не должна бросать исключение.
        channel.Writer.TryComplete();
    }
}
