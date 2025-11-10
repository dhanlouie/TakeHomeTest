using Confluent.Kafka;
using Data.Models;
using Newtonsoft.Json;
using WebAPI.Utility;

namespace WebAPI.Services
{
    public class KafkaService(IConsumer<string, string> consumer, IEventQueue eventQueue) : IHostedService
    {
        private const string TopicReply = "events-reply";
        private string[] listenKeys = [ "user-reply-list", "user-reply-get", "order-reply-list", "order-reply-get"];

        public Task StartAsync(CancellationToken cancellationToken)
        {
            consumer.Subscribe(TopicReply);

            Task.Run(async () =>
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var consumeResult = consumer.Consume(cancellationToken);
                    if (consumeResult is null)
                        return;

                    if (listenKeys.Contains(consumeResult.Message.Key))
                    {
                        await eventQueue.EnqueueAsync(new EventData()
                        {
                            Key = consumeResult.Message.Key,
                            Value = consumeResult.Message.Value
                        });
                    }
                }
            }, cancellationToken);

            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }
    }
}
