# СОА ДЗ 6

### Ключи
В partition key засовываем нормальный ключ, по которому хорошо размазываются данные по партициям. Также этот ключ всегда должен будет быть в запросе. В clustering key засовываем остальную часть primary key

### Консистентность

Для чтений нужно использовать ONE консистентность, чтобы у нас читалось хотя бы две реплики (записи пишут хотя бы в две реплики), чтобы гарантировать свежесть данных. Не хочется делать две записи подряд и для второй записи читать старые данные, которые не обновила первая запись

### Команды

`sudo docker compose up --build`

`sudo docker compose down -v`

`sudo docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic warehouse-events --from-beginning`

`sudo docker compose exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic warehouse-events-dlq --from-beginning`

`sudo docker compose  exec -it cassandra-1 cqlsh`

`curl localhost:8000/event -X POST -H "Content-Type: application/json" -d "{\"event_id\": 123, \"timestamp\":\"2026-05-10T12:00:00\", \"event_type\": \"PRODUCT_RECEIVED\", \"products\": [{\"product_id\": \"SKU-005\", \"zone_id\": \"ZONE-A\", \"quantity\": 10}], \"order_id\": 0}"`
