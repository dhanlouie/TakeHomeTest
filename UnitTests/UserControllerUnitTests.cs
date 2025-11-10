using Confluent.Kafka;
using Data.Models;
using Data.ViewModels;
using Microsoft.AspNetCore.Mvc;
using Moq;
using Newtonsoft.Json;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using WebAPI.Controllers;
using WebAPI.Utility;

namespace UnitTests
{
    public class UserControllerUnitTests
    {
        private Mock<IEventQueue> _mockQueue;

        [SetUp]
        public void Setup()
        {
            _mockQueue = new Mock<IEventQueue>();
        }

        #region Positive Tests

        [Test]
        public async Task GivenValidUserDetails_OnListUser_ThenReturnOk()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            var eventQueue = new EventQueue();
            eventQueue.EnqueueAsync(new EventData()
            {
                Key = "user-reply-list",
                Value = JsonConvert.SerializeObject(new User[] { })
            });

            var UserController = new UsersController(mockProducer.Object, eventQueue);

            var result = await UserController.Get();

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<OkObjectResult>(result.Result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenValidUserDetails_OnGetUser_ThenReturnOk()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            var eventQueue = new EventQueue();
            eventQueue.EnqueueAsync(new EventData()
            {
                Key = "user-reply-get",
                Value = JsonConvert.SerializeObject(new User())
            });

            var UserController = new UsersController(mockProducer.Object, eventQueue);

            var result = await UserController.Get(Guid.NewGuid());

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<OkObjectResult>(result.Result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenValidUserDetails_OnCreateUser_ThenReturnOk()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            var UserController = new UsersController(mockProducer.Object, _mockQueue.Object);
            var User = new UserCreateUpdate();

            var result = await UserController.Post(User);

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<OkResult>(result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenValidUserDetails_OnUpdateUser_ThenReturnOk()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            var UserController = new UsersController(mockProducer.Object, _mockQueue.Object);
            var User = new UserCreateUpdate();

            var result = await UserController.Put(Guid.NewGuid(), User);

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<OkResult>(result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenValidUserDetails_OnDeleteUser_ThenReturnOk()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            var UserController = new UsersController(mockProducer.Object, _mockQueue.Object);

            var result = await UserController.Delete(Guid.NewGuid());

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<OkResult>(result);
            Assert.Pass();
        }

        #endregion

        #region Negative Tests

        [Test]
        public async Task GivenInvalidUserDetails_OnListUser_ThenReturnBadRequest()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            mockProducer.Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
                .Throws(new ProduceException<string, string>(new Error(ErrorCode.UnknownProducerId, "Invalid message"), new DeliveryResult<string, string>()));

            var UserController = new UsersController(mockProducer.Object, _mockQueue.Object);

            var result = await UserController.Get();

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<BadRequestObjectResult>(result.Result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenInvalidUserDetails_OnGetUser_ThenReturnBadRequest()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            mockProducer.Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
                .Throws(new ProduceException<string, string>(new Error(ErrorCode.UnknownProducerId, "Invalid message"), new DeliveryResult<string, string>()));

            var UserController = new UsersController(mockProducer.Object, _mockQueue.Object);

            var result = await UserController.Get(Guid.NewGuid());

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<BadRequestObjectResult>(result.Result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenInvalidUserDetails_OnCreateUser_ThenReturnBadRequest()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            mockProducer.Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
                .Throws(new ProduceException<string, string>(new Error(ErrorCode.UnknownProducerId, "Invalid message"), new DeliveryResult<string, string>()));

            var UserController = new UsersController(mockProducer.Object, _mockQueue.Object);
            var User = new UserCreateUpdate();

            var result = await UserController.Post(User);

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<BadRequestObjectResult>(result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenInvalidUserDetails_OnUpdateUser_ThenReturnBadRequest()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            mockProducer.Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
                .Throws(new ProduceException<string, string>(new Error(ErrorCode.UnknownProducerId, "Invalid message"), new DeliveryResult<string, string>()));

            var UserController = new UsersController(mockProducer.Object, _mockQueue.Object);
            var User = new UserCreateUpdate();

            var result = await UserController.Put(Guid.NewGuid(), User);

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<BadRequestObjectResult>(result);
            Assert.Pass();
        }

        [Test]
        public async Task GivenInvalidUserDetails_OnDeleteUser_ThenReturnBadRequest()
        {
            var mockProducer = new Mock<IProducer<string, string>>();
            mockProducer.Setup(p => p.ProduceAsync(It.IsAny<string>(), It.IsAny<Message<string, string>>(), It.IsAny<CancellationToken>()))
                .Throws(new ProduceException<string, string>(new Error(ErrorCode.UnknownProducerId, "Invalid message"), new DeliveryResult<string, string>()));

            var UserController = new UsersController(mockProducer.Object, _mockQueue.Object);

            var result = await UserController.Delete(Guid.NewGuid());

            Assert.IsNotNull(result);
            Assert.IsInstanceOf<BadRequestObjectResult>(result);
            Assert.Pass();
        }

        #endregion
    }
}
