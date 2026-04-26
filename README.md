# Домашнее задание к занятию «Очереди RabbitMQ» - Моськов Максим
---

## Среда выполнения

Две виртуальные машины на Debian 12 (bookworm), поднятые одним Vagrantfile в VirtualBox:

- **rmq01** — `192.168.56.10`, 1 ГБ RAM, 1 CPU
- **rmq02** — `192.168.56.11`, 1 ГБ RAM, 1 CPU

Обе ноды находятся в одной приватной сети VirtualBox и видят друг друга по hostname через `/etc/hosts`. Из Windows-хоста проброшены порты:

- `15672` → rmq01 (management UI)
- `15673` → rmq02 (management UI)
- `5672` → rmq01 (AMQP)
- `5673` → rmq02 (AMQP)

RabbitMQ установлен из стандартного репозитория Debian (`apt install rabbitmq-server`) — пакеты Cloudsmith из РФ недоступны (403 Forbidden), а штатной версии 3.10.8 для учебных задач достаточно.

---

## Задание 1. Установка RabbitMQ

Установка пакета и запуск сервиса:

```bash
sudo apt update
sudo apt install -y rabbitmq-server
sudo systemctl status rabbitmq-server
```

Активация плагина веб-интерфейса:

```bash
sudo rabbitmq-plugins enable rabbitmq_management
```

Создание административного пользователя (встроенный `guest` работает только с localhost):

```bash
sudo rabbitmqctl add_user admin admin123
sudo rabbitmqctl set_user_tags admin administrator
sudo rabbitmqctl set_permissions -p / admin ".*" ".*" ".*"
```

Те же шаги выполнены на обеих нодах. Веб-интерфейсы доступны:
- rmq01 — `http://localhost:15672`
- rmq02 — `http://localhost:15673`

![Веб-интерфейс RabbitMQ на обеих нодах](img/img_1.png)

На скриншоте видны обе ноды (`rabbit@rmq01` и `rabbit@rmq02`) с RabbitMQ 3.10.8 и Erlang 25.2.3. Обе работают независимо друг от друга — кластер пока не настроен.

---

## Задание 2. Отправка и получение сообщений

Установка библиотеки Pika для Python (была включена в provision Vagrantfile):

```bash
sudo apt install -y python3-pika
```

Скрипты `producer.py` и `consumer.py` помещены в `~/rabbitmq-test/`. Поскольку RabbitMQ работает на той же машине, что и скрипты, в качестве `host` оставлен `localhost`.

**producer.py:**

```python
#!/usr/bin/env python
import pika

connection = pika.BlockingConnection(
    pika.ConnectionParameters(host='localhost'))
channel = connection.channel()

channel.queue_declare(queue='hello')

channel.basic_publish(exchange='',
                      routing_key='hello',
                      body='Hello World!')
print(" [x] Sent 'Hello World!'")
connection.close()
```

**consumer.py:**

```python
#!/usr/bin/env python
import pika, sys, os

def main():
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host='localhost'))
    channel = connection.channel()

    channel.queue_declare(queue='hello')

    def callback(ch, method, properties, body):
        print(" [x] Received %r" % body.decode())

    channel.basic_consume(queue='hello',
                          on_message_callback=callback,
                          auto_ack=True)

    print(' [*] Waiting for messages. To exit press CTRL+C')
    channel.start_consuming()

if __name__ == '__main__':
    try:
        main()
    except KeyboardInterrupt:
        print('Interrupted')
        try:
            sys.exit(0)
        except SystemExit:
            os._exit(0)
```

Запуск producer:

```bash
python3 producer.py
```

После отправки в веб-интерфейсе на вкладке **Queues** появилась очередь `hello` с состоянием `Ready: 1` (одно сообщение ждёт получателя):

![Очередь hello в веб-интерфейсе после producer](img/img_2.png)

Запуск consumer:

```bash
python3 consumer.py
```

Результат — сообщение получено:

![Вывод consumer.py](img/img_3.png)

После работы consumer в веб-интерфейсе очередь `hello` ещё существует, но `Ready: 0` — сообщение прочитано и удалено из очереди.

---

## Задание 3. HA-кластер

### Объединение нод в кластер

Чтобы две ноды доверяли друг другу, у них должна быть одинаковая Erlang cookie. Cookie с rmq01 скопирована в блокнот, после чего rmq02 переконфигурирована:

```bash
# на rmq01
sudo cat /var/lib/rabbitmq/.erlang.cookie

# на rmq02
sudo systemctl stop rabbitmq-server
echo -n 'COOKIE_FROM_RMQ01' | sudo tee /var/lib/rabbitmq/.erlang.cookie
sudo chmod 600 /var/lib/rabbitmq/.erlang.cookie
sudo chown rabbitmq:rabbitmq /var/lib/rabbitmq/.erlang.cookie
sudo systemctl start rabbitmq-server
```

Подключение rmq02 к кластеру rmq01:

```bash
# на rmq02
sudo rabbitmqctl stop_app
sudo rabbitmqctl reset
sudo rabbitmqctl join_cluster rabbit@rmq01
sudo rabbitmqctl start_app
```

Проверка статуса кластера на обеих нодах командой `rabbitmqctl cluster_status`:

![cluster_status на rmq02](img/img_4.png)

![cluster_status на rmq01](img/img_5.png)

В обоих выводах видны Disk Nodes и Running Nodes, содержащие обе ноды (`rabbit@rmq01`, `rabbit@rmq02`). Версии RabbitMQ и Erlang одинаковые. Network Partitions пуст — кластер здоров.

### Создание политики ha-all

```bash
sudo rabbitmqctl set_policy ha-all ".*" '{"ha-mode":"all"}'
```

Политика `ha-all` применяется ко всем очередям (паттерн `.*`) и зеркалирует их на все ноды кластера. В веб-интерфейсе на вкладке **Admin → Policies** политика отображается:

![Политика ha-all в веб-интерфейсе](img/img_6.png)

На главной странице **Overview** в разделе **Nodes** видны обе ноды кластера:

![Раздел Nodes на Overview](img/img_7.png)

### Проверка реплицированной очереди на обеих нодах

После повторного запуска `producer.py` сообщение проверено через `rabbitmqadmin` на каждой из нод:

```bash
rabbitmqadmin -u admin -p admin123 get queue=hello ackmode=ack_requeue_true
```

(параметр `ackmode=ack_requeue_true` нужен, чтобы сообщение возвращалось в очередь после прочтения — иначе на второй ноде уже нечего будет смотреть)

На rmq01:

![rabbitmqadmin get на rmq01](img/img_8.png)

На rmq02:

![rabbitmqadmin get на rmq02](img/img_9.png)

На обеих нодах видно одно и то же сообщение `Hello World!` — значит, репликация через `ha-all` работает.

### Тест отказоустойчивости

Финальная проверка: на rmq01 (где изначально publish-или сообщение) останавливаем сервис:

```bash
sudo systemctl stop rabbitmq-server
```

С rmq02 запускаем consumer.py — он подключается к локальному RabbitMQ (который теперь единственная живая нода кластера) и получает сообщение из реплики:

![consumer.py на rmq02 после выключения rmq01](img/img_10.png)

Сообщение `Hello World!` успешно получено, несмотря на падение rmq01. Кластер выполнил свою главную задачу — обеспечил отказоустойчивость.