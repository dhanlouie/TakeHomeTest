using Confluent.Kafka;
using Data.Models;
using Moq;
using Data.ViewModels;
using Microsoft.AspNetCore.Mvc;
using Newtonsoft.Json;
using WebAPI.Controllers;
using WebAPI.Utility;

namespace UnitTests
{
    public class OrderControllerUnitTests
    {
        private Mock<IEventQueue> _mockQueue;

        [SetUp]
        public void Setup()
        {
            _mockQueue = new Mock<IEventQueue>();
        }

        #region Positive Tests

        [Test]
        public async Task GivenValidOrderDetails_OnListOrder_ThenReturnOk()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            var eventQueue = new EventQueue();
            eventQueue.EnqueueAsync(new EventData()
            {
                Key = "order-reply-list",
                Value = JsonConvert.SerializeObject(new Order[]{})
            });

            var orderController = new OrdersController(mockProducer.Object, eventQueue);
            
            var result = await orderController.Get();

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<OkObjectResult>(result.Result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenValidOrderDetails_OnGetOrder_ThenReturnOk()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            var eventQueue = new EventQueue();
            eventQueue.EnqueueAsync(new EventData()
            {
                Key = "order-reply-get",
                Value = JsonConvert.SerializeObject(new Order())
            });

            var orderController = new OrdersController(mockProducer.Object, eventQueue);

            var result = await orderController.Get(Guid.NewGuid());

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<OkObjectResult>(result.Result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenValidOrderDetails_OnCreateOrder_ThenReturnOk()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            var orderController = new OrdersController(mockProducer.Object, _mockQueue.Object);
            var order = new OrderCreate();

            var result = await orderController.Post(order);

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<OkResult>(result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenValidOrderDetails_OnUpdateOrder_ThenReturnOk()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            var orderController = new OrdersController(mockProducer.Object, _mockQueue.Object);
            var order = new OrderUpdate();

            var result = await orderController.Put(Guid.NewGuid(), order);

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<OkResult>(result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenValidOrderDetails_OnDeleteOrder_ThenReturnOk()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            var orderController = new OrdersController(mockProducer.Object, _mockQueue.Object);

            var result = await orderController.Delete(Guid.NewGuid());

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<OkResult>(result);
            Assert.Pass();
        }

        #endregion

        #region Negative Tests

        [Test]
        public async Task GivenInvalidOrderDetails_OnListOrder_ThenReturnBadRequest()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            mockProducer.Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
                .Throws(new ProduceException<string, string>(new Error(ErrorCode.UnknownProducerId, "Invalid message"), new DeliveryResult<string, string>()));

            var orderController = new OrdersController(mockProducer.Object, _mockQueue.Object);

            var result = await orderController.Get();

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<BadRequestObjectResult>(result.Result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenInvalidOrderDetails_OnGetOrder_ThenReturnBadRequest()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            mockProducer.Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
                .Throws(new ProduceException<string, string>(new Error(ErrorCode.UnknownProducerId, "Invalid message"), new DeliveryResult<string, string>()));

            var orderController = new OrdersController(mockProducer.Object, _mockQueue.Object);

            var result = await orderController.Get(Guid.NewGuid());

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<BadRequestObjectResult>(result.Result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenInvalidOrderDetails_OnCreateOrder_ThenReturnBadRequest()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            mockProducer.Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
                .Throws(new ProduceException<string, string>(new Error(ErrorCode.UnknownProducerId, "Invalid message"), new DeliveryResult<string, string>()));

            var orderController = new OrdersController(mockProducer.Object, _mockQueue.Object);
            var order = new OrderCreate();

            var result = await orderController.Post(order);

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<BadRequestObjectResult>(result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenInvalidOrderDetails_OnUpdateOrder_ThenReturnBadRequest()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            mockProducer.Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
                .Throws(new ProduceException<string, string>(new Error(ErrorCode.UnknownProducerId, "Invalid message"), new DeliveryResult<string, string>()));

            var orderController = new OrdersController(mockProducer.Object, _mockQueue.Object);
            var order = new OrderUpdate();

            var result = await orderController.Put(Guid.NewGuid(), order);

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<BadRequestObjectResult>(result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenInvalidOrderDetails_OnDeleteOrder_ThenReturnBadRequest()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            mockProducer.Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
                .Throws(new ProduceException<string, string>(new Error(ErrorCode.UnknownProducerId, "Invalid message"), new DeliveryResult<string, string>()));

            var orderController = new OrdersController(mockProducer.Object, _mockQueue.Object);

            var result = await orderController.Delete(Guid.NewGuid());

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<BadRequestObjectResult>(result);
            Assert.Pass();
        }

        #endregion
    }
}
