namespace WebAPI.Utility
{
    public interface IEventQueue
    {
        public Task EnqueueAsync(EventData message);
        public Task<EventData> DequeueAsync();
        public Task<EventData> DequeueAsync(string key);
    }
}
