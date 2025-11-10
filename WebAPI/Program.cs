
using Confluent.Kafka;
using WebAPI.Services;
using WebAPI.Utility;

namespace WebAPI
{
    public class Program
    {
        public static void Main(string[] args)
        {
            var builder = WebApplication.CreateBuilder(args);

            var configBuilder = new ConfigurationBuilder()
                .SetBasePath(Directory.GetCurrentDirectory())
                .AddJsonFile("appsettings.json", optional: false, reloadOnChange: true);
            var config = configBuilder.Build();

            var cfgKafka = config.GetSection("KafkaConfig");

            // Add services to the container.
            builder.Services.AddControllers();
            builder.Services.AddEndpointsApiExplorer();
            builder.Services.AddSwaggerGen();

            // Kafka
            var producerConfig = new ProducerConfig
            {
                BootstrapServers = cfgKafka["bootstrapServers"],
                ClientId = cfgKafka["clientId"]
            };

            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = cfgKafka["bootstrapServers"],
                GroupId = cfgKafka["clientId"] + "-reply",
                AutoOffsetReset = AutoOffsetReset.Earliest
            };

            builder.Services.AddSingleton(
                new ProducerBuilder<string, string>(producerConfig).Build());

            builder.Services.AddSingleton(
                new ConsumerBuilder<string, string>(consumerConfig).Build());

            builder.Services.AddHostedService<KafkaService>();

            builder.Services.AddSingleton<IEventQueue>(new EventQueue());

            var app = builder.Build();

            // Configure the HTTP request pipeline.
            app.UseSwagger();
            app.UseSwaggerUI();

            app.UseHttpsRedirection();
            app.UseAuthorization();
            app.MapControllers();

            app.Run();
        }
    }
}
