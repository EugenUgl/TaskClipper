using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using TaskClippers;

namespace ConsoleAppTaskExp;

internal class Program
{
    //static TaskClipper clipper = new();

    private static async Task Main(string[] args)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton<Clippers>();
        builder.Services.AddSingleton<VendorService>();
        builder.Services.AddSingleton<DataFactoryService>();

        var host = builder.Build();

        List<Task> tasks =
        [
            host.Services.GetRequiredService<VendorService>().Produce(),       
            host.Services.GetRequiredService<DataFactoryService>().Produce(),            
        ];

        host.Services.GetRequiredService<Clippers>().Run(); 

        await Task.WhenAll(tasks);       

        Console.WriteLine("Finish");
    }
}


public class VendorService(Clippers couriers)
{
    Publisher<Data> publisher = couriers.DataEvents.GetPublisher();

    public int value = 0;

    public Task Produce() => Task.Run(async () =>
    {
        while (true)
        {
            await publisher.WriteAsync(new(Interlocked.Increment(ref value).ToString()));
            await Task.Delay(100);
        }
    });
}

public class DataFactoryService
{
    SubscriptionWorker<Data> subscription;

    public DataFactoryService(Clippers couriers)
    {
        subscription = couriers.DataEvents.GetSubscriptionWorker();

        subscription.OnGetData += Console.WriteLine;
    }

    public async Task Produce() => await subscription.ReadAllAsync();
}



public record Data(string Mess);