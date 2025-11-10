using Confluent.Kafka;
using Data.Models;
using Data.ViewModels;
using ECommerceService.Database;
using Microsoft.EntityFrameworkCore;
using Newtonsoft.Json;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using static Confluent.Kafka.ConfigPropertyNames;

namespace ECommerceService.Services
{
    public class KafkaService(IProducer<string, string> producer, IConsumer<string, string> consumer, IDbContextFactory<ApplicationDbContext> contextFactory) : IHostedService
    {
        private const string Topic = "events";
        private const string TopicReply = "events-reply";

        public Task StartAsync(CancellationToken cancellationToken)
        {
            consumer.Subscribe(Topic);

            Task.Run(async () =>
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var consumeResult = consumer.Consume(cancellationToken);
                    if (consumeResult is null)
                        return;

                    switch (consumeResult.Message.Key)
                    {
                        case "user-list":
                            await using (var context = await contextFactory.CreateDbContextAsync(cancellationToken))
                            {
                                try
                                {
                                    await producer.ProduceAsync(TopicReply, new Message<string, string>()
                                    {
                                        Key = "user-reply-list",
                                        Value = JsonConvert.SerializeObject(context.Users.ToArray())
                                    }, cancellationToken);
                                }
                                catch (Exception e)
                                {
                                    await producer.ProduceAsync(TopicReply, new Message<string, string>()
                                    {
                                        Key = "user-reply-list",
                                        Value = $"ERR:{e.Message}"
                                    }, cancellationToken);
                                }
                            }

                            break;
                        case "user-get":
                            await using (var context = await contextFactory.CreateDbContextAsync(cancellationToken))
                            {
                                try
                                {
                                    await producer.ProduceAsync(TopicReply, new Message<string, string>()
                                    {
                                        Key = "user-reply-get",
                                        Value = JsonConvert.SerializeObject(
                                            await context.Users.FirstOrDefaultAsync(
                                                x => x.Id == Guid.Parse(consumeResult.Message.Value),
                                                cancellationToken: cancellationToken))
                                    }, cancellationToken);
                                }
                                catch (Exception e)
                                {
                                    await producer.ProduceAsync(TopicReply, new Message<string, string>()
                                    {
                                        Key = "user-reply-get",
                                        Value = $"ERR:{e.Message}"
                                    }, cancellationToken);
                                }
                            }

                            break;
                        case "user-create":
                            await using (var context = await contextFactory.CreateDbContextAsync(cancellationToken))
                            {
                                var userCreate = JsonConvert.DeserializeObject<UserCreateUpdate>(consumeResult.Message.Value);

                                if (context.Users.Any(x => x.Email == userCreate.Email))
                                    break; //email already exists.

                                context.Users.Add(new User()
                                {
                                    Name = userCreate.Name,
                                    Email = userCreate.Email
                                });

                                await context.SaveChangesAsync(cancellationToken);
                            }
                            break;
                        case "user-update":
                            await using (var context = await contextFactory.CreateDbContextAsync(cancellationToken))
                            {
                                var userVm = JsonConvert.DeserializeObject<User>(consumeResult.Message.Value);

                                var user = context.Users.FirstOrDefault(x => x.Id == userVm.Id);

                                user.Name = userVm.Name;
                                user.Email = userVm.Email;

                                context.Users.Update(user);

                                await context.SaveChangesAsync(cancellationToken);
                            }
                            break;
                        case "user-delete":
                            await using (var context = await contextFactory.CreateDbContextAsync(cancellationToken))
                            {
                                var user = context.Users.FirstOrDefault(x =>
                                    x.Id == Guid.Parse(consumeResult.Message.Value));

                                context.Users.Remove(user);

                                await context.SaveChangesAsync(cancellationToken);
                            }
                            break;
                        case "order-list":
                            await using (var context = await contextFactory.CreateDbContextAsync(cancellationToken))
                            {
                                try
                                {
                                    await producer.ProduceAsync(TopicReply, new Message<string, string>()
                                    {
                                        Key = "order-reply-list",
                                        Value = JsonConvert.SerializeObject(context.Orders.ToArray())
                                    }, cancellationToken);
                                }
                                catch (Exception e)
                                {
                                    await producer.ProduceAsync(TopicReply, new Message<string, string>()
                                    {
                                        Key = "order-reply-list",
                                        Value = $"ERR:{e.Message}"
                                    }, cancellationToken);
                                }
                            }

                            break;
                        case "order-get":
                            await using (var context = await contextFactory.CreateDbContextAsync(cancellationToken))
                            {
                                try
                                {
                                    await producer.ProduceAsync(TopicReply, new Message<string, string>()
                                    {
                                        Key = "order-reply-get",
                                        Value = JsonConvert.SerializeObject(
                                            await context.Orders.FirstOrDefaultAsync(
                                                x => x.Id == Guid.Parse(consumeResult.Message.Value),
                                                cancellationToken: cancellationToken))
                                    }, cancellationToken);
                                }
                                catch (Exception e)
                                {
                                    await producer.ProduceAsync(TopicReply, new Message<string, string>()
                                    {
                                        Key = "order-reply-get",
                                        Value = $"ERR:{e.Message}"
                                    }, cancellationToken);
                                }
                            }

                            break;
                        case "order-create":
                            await using (var context = await contextFactory.CreateDbContextAsync(cancellationToken))
                            {
                                var orderCreate = JsonConvert.DeserializeObject<OrderCreate>(consumeResult.Message.Value);

                                if (!context.Users.Any(x => x.Id == orderCreate.UserId))
                                    break; //user does not exist.

                                context.Orders.Add(new Order()
                                {
                                    UserId = orderCreate.UserId,
                                    Product = orderCreate.Product,
                                    Quantity = orderCreate.Quantity,
                                    Price = orderCreate.Price
                                });

                                await context.SaveChangesAsync(cancellationToken);
                            }
                            break;
                        case "order-update":
                            await using (var context = await contextFactory.CreateDbContextAsync(cancellationToken))
                            {
                                var userVm = JsonConvert.DeserializeObject<Order>(consumeResult.Message.Value);

                                var order = context.Orders.FirstOrDefault(x => x.Id == userVm.Id);

                                order.Product = userVm.Product;
                                order.Quantity = userVm.Quantity;
                                order.Price = userVm.Price;

                                context.Orders.Update(order);

                                await context.SaveChangesAsync(cancellationToken);
                            }
                            break;
                        case "order-delete":
                            await using (var context = await contextFactory.CreateDbContextAsync(cancellationToken))
                            {
                                var order = context.Orders.FirstOrDefault(x =>
                                    x.Id == Guid.Parse(consumeResult.Message.Value));

                                context.Orders.Remove(order);

                                await context.SaveChangesAsync(cancellationToken);
                            }
                            break;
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
