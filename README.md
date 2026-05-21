# СОА ДЗ 6

`sudo docker compose up --build`

`sudo docker compose down -v`

`sudo docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic warehouse-events --from-beginning`

`sudo docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic warehouse-events-dlq --from-beginning`

`sudo docker compose  exec -it cassandra cqlsh`
