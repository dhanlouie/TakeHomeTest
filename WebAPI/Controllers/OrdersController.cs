using Confluent.Kafka;
using Data.Models;
using Data.ViewModels;
using Microsoft.AspNetCore.Mvc;
using Newtonsoft.Json;
using WebAPI.Utility;
using static Confluent.Kafka.ConfigPropertyNames;

// For more information on enabling Web API for empty projects, visit https://go.microsoft.com/fwlink/?LinkID=397860

namespace WebAPI.Controllers
{
    [Route("api/[controller]")]
    [ApiController]
    public class OrdersController(IProducer<string, string> producer, IEventQueue eventQueue) : ControllerBase
    {
        private readonly IProducer<string, string> _producer = producer;
        private const string Topic = "events";
        private const int Timeout = 500; //5 seconds (10 ms * 500)

        /// <summary>
        /// Get all orders
        /// </summary>
        /// <returns>A list of all orders</returns>
        [HttpGet]
        public async Task<ActionResult<IEnumerable<Order>>> Get()
        {
            if (!ModelState.IsValid)
            {
                // Returns HTTP 400 with detailed validation errors.
                return BadRequest(ModelState);
            }

            try
            {
                var kafkaMessage = new Message<string, string>()
                {
                    Key = "order-list"
                };

                await _producer.ProduceAsync(Topic, kafkaMessage);
            }
            catch (ProduceException<string, string> pex)
            {
                return BadRequest($"Error publishing order list: {pex.Error.Reason}");
            }
            catch (Exception ex)
            {
                return BadRequest(ex.Message);
            }

            EventData eventData;
            var timeElapsed = 0;
            do
            {
                eventData = await eventQueue.DequeueAsync("order-reply-list");
                if (eventData == null)
                {
                    Thread.Sleep(10);
                    timeElapsed++;
                }

            } while (eventData == null && timeElapsed < Timeout);

            if (timeElapsed >= Timeout)
                return BadRequest("Timeout");

            if (eventData.Value.StartsWith("ERR:"))
                return BadRequest(eventData.Value[4..]);

            return Ok(JsonConvert.DeserializeObject<Order[]>(eventData.Value));
        }

        /// <summary>
        /// Get order by ID
        /// </summary>
        /// <param name="id">A unique id that is used to identify the order.</param>
        /// <returns>Details of the user with the specified user id.</returns>
        [HttpGet("{id}")]
        public async Task<ActionResult<Order>> Get(Guid id)
        {
            if (!ModelState.IsValid)
            {
                // Returns HTTP 400 with detailed validation errors.
                return BadRequest(ModelState);
            }

            try
            {
                var kafkaMessage = new Message<string, string>()
                {
                    Key = "order-get",
                    Value = id.ToString()
                };

                await _producer.ProduceAsync(Topic, kafkaMessage);
            }
            catch (ProduceException<string, string> pex)
            {
                return BadRequest($"Error publishing order get: {pex.Error.Reason}");
            }
            catch (Exception ex)
            {
                return BadRequest(ex.Message);
            }

            EventData eventData;
            var timeElapsed = 0;
            do
            {
                eventData = await eventQueue.DequeueAsync("order-reply-get");
                if (eventData != null) 
                    continue;

                Thread.Sleep(10);
                timeElapsed++;

            } while (eventData == null && timeElapsed < Timeout);

            if (timeElapsed >= Timeout)
                return BadRequest("Timeout");

            if (eventData.Value.StartsWith("ERR:"))
                return BadRequest(eventData.Value[4..]);

            return Ok(JsonConvert.DeserializeObject<Order>(eventData.Value));
        }

        /// <summary>
        /// Create a new order
        /// </summary>
        /// <param name="order">Details of the new order to be created.</param>
        /// <returns>Identifier of the newly created order.</returns>
        [HttpPost]
        public async Task<ActionResult> Post([FromBody] OrderCreate order)
        {
            if (!ModelState.IsValid)
            {
                // Returns HTTP 400 with detailed validation errors.
                return BadRequest(ModelState);
            }

            try
            {
                var kafkaMessage = new Message<string, string>()
                {
                    Key = "order-create",
                    Value = JsonConvert.SerializeObject(order)
                };

                await _producer.ProduceAsync(Topic, kafkaMessage);
            }
            catch (ProduceException<string, string> pex)
            {
                return BadRequest($"Error publishing order creation: {pex.Error.Reason}");
            }
            catch (Exception ex)
            {
                return BadRequest(ex.Message);
            }

            return Ok();
        }

        /// <summary>
        /// Update an existing order
        /// </summary>
        /// <param name="id">A unique id that is used to identify the order.</param>
        /// <param name="order">New details to be applied to the specified order.</param>
        [HttpPut("{id}")]
        public async Task<ActionResult> Put(Guid id, [FromBody] OrderUpdate order)
        {
            if (!ModelState.IsValid)
            {
                // Returns HTTP 400 with detailed validation errors.
                return BadRequest(ModelState);
            }

            try
            {
                var orderUpdate = new Order()
                {
                    Id = id,
                    Product = order.Product,
                    Quantity = order.Quantity,
                    Price = order.Price,
                };

                var kafkaMessage = new Message<string, string>()
                {
                    Key = "order-update",
                    Value = JsonConvert.SerializeObject(orderUpdate)
                };

                await _producer.ProduceAsync(Topic, kafkaMessage);
            }
            catch (ProduceException<string, string> pex)
            {
                return BadRequest($"Error publishing order update: {pex.Error.Reason}");
            }
            catch (Exception ex)
            {
                return BadRequest(ex.Message);
            }

            return Ok();
        }

        // Delete an order
        [HttpDelete("{id}")]
        public async Task<ActionResult> Delete(Guid id)
        {
            if (!ModelState.IsValid)
            {
                // Returns HTTP 400 with detailed validation errors.
                return BadRequest(ModelState);
            }

            try
            {
                var kafkaMessage = new Message<string, string>()
                {
                    Key = "order-delete",
                    Value = id.ToString()
                };

                await _producer.ProduceAsync(Topic, kafkaMessage);
            }
            catch (ProduceException<string, string> pex)
            {
                return BadRequest($"Error publishing order delete: {pex.Error.Reason}");
            }
            catch (Exception ex)
            {
                return BadRequest(ex.Message);
            }

            return Ok();
        }
    }
}
