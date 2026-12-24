namespace TaskClippers;   


/// <summary>
/// Состояние клиппера. Меняется только под <see cref="TaskClipper{T}"/>._gate.
/// </summary>
public enum ClipperState
{
    Created,
    Running,
    Completed,
    Disposed
}
        