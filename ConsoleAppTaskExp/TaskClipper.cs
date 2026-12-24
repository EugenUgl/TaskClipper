using TaskClippers;

namespace ConsoleAppTaskExp;

public class Clippers
{
    private readonly List<ITaskClipper> RegistrationList = [];

    public TaskClipper<Data> DataEvents = new();

    public Clippers() 
    {
        RegistrationList.Add(DataEvents);
    }

    public void Run()
    {
        foreach (var task in RegistrationList)
        {
            task.Run();
        }
    }
}
