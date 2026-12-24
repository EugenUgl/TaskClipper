using System.Collections.Immutable;
using System.Threading.Channels;

namespace TaskClippers;

/// <summary>
/// Работает по потокобезопасной схеме много производителей, много потребителей.
/// Подписка возможна в любом состоянии: до запуска она ждёт насос, после завершения сразу возвращает закрытый поток.
/// </summary>
/// <typeparam name="T"></typeparam>
public sealed class TaskClipper<T> : IDisposable, ITaskClipper
{
    private readonly Channel<T> _publishersChannel = Channel.CreateBounded<T>(new BoundedChannelOptions(100) { SingleReader = true });
    private ImmutableList<Channel<T>> _subscribers = [];

    public event Action<Exception>? OnException;
    private readonly CancellationTokenSource _cts = new();
    private readonly Lock _gate = new();
    private ClipperState _state = ClipperState.Created;
    private Task? _pumpTask;



    public Publisher<T> GetPublisher() => new(_publishersChannel.Writer);
    public SubscriptionWorker<T> GetSubscriptionWorker() => new(RegisterSubscriber());
    public Subscription<T> Subscribe() => new(RegisterSubscriber());

    /// <summary>
    /// Регистрирует подписчика независимо от того, запущен клиппер или нет.
    /// После завершения возвращает уже закрытый канал, поэтому чтение сразу закончится.
    /// </summary>
    private Channel<T> RegisterSubscriber()
    {
        var subChannel = Channel.CreateUnbounded<T>(new UnboundedChannelOptions { SingleReader = true });

        lock (_gate)
        {
            if (_state is ClipperState.Completed or ClipperState.Disposed)
            {
                subChannel.Writer.TryComplete();
                return subChannel;
            }

            _subscribers = _subscribers.Add(subChannel);
            return subChannel;
        }
    }

    public void Run()
    {
        lock (_gate)
        {
            if (_state != ClipperState.Created) return;
            _state = ClipperState.Running;
            _pumpTask = StartPublisherPump(_publishersChannel);
        }
    }

    private Task StartPublisherPump(Channel<T> pubChannel)
    {
        // Токен фиксируется до запуска: после Dispose источник уже освобождён.
        var token = _cts.Token;

        return Task.Run(async () =>
        {
            try
            {
                await foreach (var item in pubChannel.Reader.ReadAllAsync(token))
                {
                    foreach (var sub in _subscribers)
                    {
                        if (sub.Writer.TryWrite(item)) continue;

                        // Канал закрыт: подписчик отписался.
                        lock (_gate)
                        {
                            _subscribers = _subscribers.Remove(sub);
                        }
                    }
                }
            }
            catch (OperationCanceledException)
            {

            }
            catch (Exception ex)
            {
                OnException?.Invoke(ex);
            }
            finally
            {
                CompleteSubscribersAndReset(forceCompleteSubscribers: true);
            }
        });
    }

    private void CompleteSubscribersAndReset(bool forceCompleteSubscribers)
    {
        ImmutableList<Channel<T>>? orphaned = null;

        lock (_gate)
        {
            if (_state == ClipperState.Disposed && !forceCompleteSubscribers) return;

            var wasCreated = _state == ClipperState.Created;
            var wasCompleted = _state == ClipperState.Completed;

            if (!forceCompleteSubscribers && wasCompleted) return;

            if (_state != ClipperState.Disposed)
            {
                _state = ClipperState.Completed;
            }

            if ((forceCompleteSubscribers || wasCreated) && _subscribers.Count > 0)
            {
                orphaned = _subscribers;
                _subscribers = [];
            }
        }

        _publishersChannel.Writer.TryComplete();

        if (orphaned is null) return;

        foreach (var sub in orphaned)
        {
            sub.Writer.TryComplete();
        }
    }


    public void Complete()
    {
        CompleteSubscribersAndReset(forceCompleteSubscribers: false);
    }


    public void Dispose()
    {
        Complete();

        Task? pump;
        lock (_gate)
        {
            if (_state == ClipperState.Disposed) return;
            _state = ClipperState.Disposed;
            pump = _pumpTask;
            _pumpTask = null;
        }

        _cts.Cancel();

        if (pump is null)
        {
            _cts.Dispose();
        }
        else
        {
            _ = pump.ContinueWith(
                static (_, state) => ((CancellationTokenSource)state!).Dispose(),
                _cts,
                TaskContinuationOptions.ExecuteSynchronously);
        }
    }
}
