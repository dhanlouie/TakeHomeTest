using Confluent.Kafka;
using ECommerceService.Database;
using ECommerceService.Services;
using Microsoft.EntityFrameworkCore;

namespace ECommerceService
{
    public class Program
    {
        public static async Task Main(string[] args)
        {
            var builder = Host.CreateApplicationBuilder(args);

            var configBuilder = new ConfigurationBuilder()
                .SetBasePath(Directory.GetCurrentDirectory())
                .AddJsonFile("appsettings.json", optional: false, reloadOnChange: true);
            var config = configBuilder.Build();

            //Kafka
            var cfgKafka = config.GetSection("KafkaConfig");

            var producerConfig = new ProducerConfig
            {
                BootstrapServers = cfgKafka["bootstrapServers"],
                ClientId = cfgKafka["clientId"] + "-reply"
            };

            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = cfgKafka["bootstrapServers"],
                GroupId = cfgKafka["clientId"],
                AutoOffsetReset = AutoOffsetReset.Earliest
            };

            builder.Services.AddSingleton(
                new ConsumerBuilder<string, string>(consumerConfig).Build());

            builder.Services.AddSingleton(
                new ProducerBuilder<string, string>(producerConfig).Build());

            builder.Services.AddHostedService<KafkaService>();

            builder.Services.AddDbContextFactory<ApplicationDbContext>(options =>
            {
                options.UseSqlite(
                    builder.Configuration.GetConnectionString("DefaultConnection"));
            });

            var host = builder.Build();

            using (var serviceScope = host.Services.GetService<IServiceScopeFactory>().CreateScope())
            {
                var context = serviceScope.ServiceProvider.GetRequiredService<ApplicationDbContext>();
                await context.Database.EnsureCreatedAsync();
            }

            host.Run();
        }
    }
}