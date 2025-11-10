using Confluent.Kafka;
using Data.Models;
using Data.ViewModels;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Mvc.Diagnostics;
using Newtonsoft.Json;
using WebAPI.Utility;
using static Confluent.Kafka.ConfigPropertyNames;
using EventData = WebAPI.Utility.EventData;

// For more information on enabling Web API for empty projects, visit https://go.microsoft.com/fwlink/?LinkID=397860

namespace WebAPI.Controllers
{
    [Route("api/[controller]")]
    [ApiController]
    public class UsersController(IProducer<string, string> producer, IEventQueue eventQueue) : ControllerBase
    {
        private readonly IProducer<string, string> _producer = producer;
        private const string Topic = "events";
        private const int Timeout = 500; //5 seconds (10 ms * 500)

        /// <summary>
        /// Get all users
        /// </summary>
        /// <returns>A list of all users.</returns>
        [HttpGet]
        public async Task<ActionResult<IEnumerable<User>>> Get()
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
                    Key = "user-list"
                };

                await _producer.ProduceAsync(Topic, kafkaMessage);
            }
            catch (ProduceException<string, string> pex)
            {
                return BadRequest($"Error publishing user list: {pex.Error.Reason}");
            }
            catch (Exception ex)
            {
                return BadRequest(ex.Message);
            }

            EventData eventData;
            var timeElapsed = 0;
            do
            {
                eventData = await eventQueue.DequeueAsync("user-reply-list");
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

            return Ok(JsonConvert.DeserializeObject<User[]>(eventData.Value));
        }

        /// <summary>
        /// Get user by id
        /// </summary>
        /// <param name="id">A unique id that is used to identify the user.</param>
        /// <returns>Details of the user with the specified user id.</returns>
        [HttpGet("{id}")]
        public async Task<ActionResult<User>> Get(Guid id)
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
                    Key = "user-get",
                    Value = id.ToString()
                };

                await _producer.ProduceAsync(Topic, kafkaMessage);
            }
            catch (ProduceException<string, string> pex)
            {
                return BadRequest($"Error publishing user get: {pex.Error.Reason}");
            }
            catch (Exception ex)
            {
                return BadRequest(ex.Message);
            }

            EventData eventData;
            var timeElapsed = 0;
            do
            {
                eventData = await eventQueue.DequeueAsync("user-reply-get");
                if (eventData != null) 
                    continue;

                Thread.Sleep(10);
                timeElapsed++;

            } while (eventData == null && timeElapsed < Timeout);

            if (timeElapsed >= Timeout)
                return BadRequest("Timeout");

            if (eventData.Value.StartsWith("ERR:"))
                return BadRequest(eventData.Value[4..]);

            return Ok(JsonConvert.DeserializeObject<User>(eventData.Value));
        }

        /// <summary>
        /// Create a new user
        /// </summary>
        /// <param name="user">Details of the new user to be created.</param>
        /// <returns>Identifier of the newly created user.</returns>
        [HttpPost]
        public async Task<ActionResult> Post([FromBody] UserCreateUpdate user)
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
                    Key = "user-create",
                    Value = JsonConvert.SerializeObject(user)
                };

                await _producer.ProduceAsync(Topic, kafkaMessage);
            }
            catch (ProduceException<string, string> pex)
            {
                return BadRequest($"Error publishing user creation: {pex.Error.Reason}");
            }
            catch (Exception ex)
            {
                return BadRequest(ex.Message);
            }

            return Ok();
        }

        /// <summary>
        /// Update user
        /// </summary>
        /// <param name="id">A unique id that is used to identify the user.</param>
        /// <param name="user">New details to be applied to the specified user.</param>
        [HttpPut("{id}")]
        public async Task<ActionResult> Put(Guid id, [FromBody] UserCreateUpdate user)
        {
            if (!ModelState.IsValid)
            {
                // Returns HTTP 400 with detailed validation errors.
                return BadRequest(ModelState);
            }

            try
            {
                var userUpdate = new User()
                {
                    Id = id,
                    Name = user.Name,
                    Email = user.Email
                };

                var kafkaMessage = new Message<string, string>()
                {
                    Key = "user-update",
                    Value = JsonConvert.SerializeObject(userUpdate)
                };

                await _producer.ProduceAsync(Topic, kafkaMessage);
            }
            catch (ProduceException<string, string> pex)
            {
                return BadRequest($"Error publishing user update: {pex.Error.Reason}");
            }
            catch (Exception ex)
            {
                return BadRequest(ex.Message);
            }

            return Ok();
        }

        /// <summary>
        /// Delete user
        /// </summary>
        /// <param name="id">A unique id that is used to identify the user.</param>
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
                    Key = "user-delete",
                    Value = id.ToString()
                };

                await _producer.ProduceAsync(Topic, kafkaMessage);
            }
            catch (ProduceException<string, string> pex)
            {
                return BadRequest($"Error publishing user delete: {pex.Error.Reason}");
            }
            catch (Exception ex)
            {
                return BadRequest(ex.Message);
            }

            return Ok();
        }
    }
}
