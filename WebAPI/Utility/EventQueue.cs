using Microsoft.AspNetCore.Mvc.Diagnostics;
using System.Collections.Concurrent;
using System.Net.Mail;

namespace WebAPI.Utility
{
    public class EventQueue : IEventQueue
    {
        private readonly List<EventData> _queue = [];
        private static object _queueLock = new ();

        public Task EnqueueAsync(EventData message)
        {
            lock(_queueLock)
            {
                _queue.Add(message);
            }
            return Task.CompletedTask;
        }

        public Task<EventData> DequeueAsync()
        {
            EventData eventData;

            lock (_queueLock)
            {
                if (_queue.Count > 0)
                {
                    eventData = _queue[^1];
                    _queue.RemoveAt(_queue.Count - 1);
                }
                else
                    eventData = null;
            }

            return Task.FromResult<EventData>(eventData);
        }

        public Task<EventData> DequeueAsync(string key)
        {
            lock (_queueLock)
            {
                for (var i = _queue.Count - 1; i >= 0; i--)
                {
                    if (_queue[i].Key != key) 
                        continue;

                    var eventData = _queue[i];
                    _queue.RemoveAt(i);
                    return Task.FromResult<EventData>(eventData);
                }
            }

            return Task.FromResult<EventData>(null);
        }
    }
}
