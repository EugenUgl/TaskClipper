namespace TaskClippers;

public interface ITaskClipper
{
    void Complete();
    void Dispose();
    void Run();
}
