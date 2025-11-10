# Take-Home Test

## What's this project about?
This project implements a microservice-based e-commerce system utilizing Kafka for events and demonstrates the use of key requirements such as:
- Entity Framework Core with in-memory database
- Event publishing and consumption through Kafka
- Validation, error handling and unit tests to ensure code quality.

## Decisions and assumptions made and why

- For in-memory database, SQLite was used as it is pretty lightweight has in-memory database mode too.
- Data validation is done via Data Annotations as this makes it easier to validate view model data.
- For response data, reply message are posted via Kafka. The web api method waits for a couple of seconds to get the reply coming from the ECommerceService. Rely messages are awaited by another consumer which then places incoming messages into a local queue for the api methods waiting for the message.

## How to run?

From the solution's directory, just run `docker-compose up -d` to run all of the services in detached mode

### Notes
- When running in docker, set bootstrapServers in appsettings.json to kafka:9092 like so:
`"KafkaConfig": {
    "bootstrapServers": "kafka:9092",
    "clientId": "ecommerce-producer"
  }`
- When running in local, change it to localhost:9092 instead
- No AI was used, just good old fashioned research in the internet, it's much more accurate anyways and is not prone to hallucinations 😅