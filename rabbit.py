import argparse
import json
import os
import re
import sqlite3
from dataclasses import asdict, dataclass
from pathlib import Path
from uuid import UUID

import pika


CORE_QUEUES = ("email", "tuition", "timetable")
CODE_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")


@dataclass(frozen=True)
class Registration:
    event_id: str
    student_id: str
    course_id: str
    credits: int

    def __post_init__(self):
        if not isinstance(self.event_id, str) or str(UUID(self.event_id)) != self.event_id:
            raise ValueError("Mã thông báo phải là UUID chuẩn.")
        for code in (self.student_id, self.course_id):
            if not isinstance(code, str) or not CODE_PATTERN.fullmatch(code):
                raise ValueError("Mã sinh viên và mã môn phải có 1–64 ký tự hợp lệ (A–Z, a–z, 0–9, _ hoặc -).")
        if type(self.credits) is not int or not 1 <= self.credits <= 100:
            raise ValueError("Số tín chỉ phải là số nguyên từ 1 đến 100.")

    def to_bytes(self):
        return json.dumps(asdict(self)).encode("utf-8")

    @classmethod
    def from_bytes(cls, body):
        if len(body) > 2048:
            raise ValueError("Thông báo vượt quá kích thước cho phép.")
        data = json.loads(body.decode("utf-8"))
        return cls(**data)


def connection():
    url = os.environ.get("AMQP_URL", "amqp://guest:guest@127.0.0.1:5672/%2F")
    try:
        parameters = pika.URLParameters(url)
    except ValueError:
        raise ValueError("AMQP_URL không hợp lệ.") from None
    return pika.BlockingConnection(parameters)


def exchange_name(shared=False):
    return queue_name("shared.events" if shared else "events")


def queue_name(kind):
    namespace = os.environ.get("HOMEWORK_NAMESPACE", "registration")
    if not CODE_PATTERN.fullmatch(namespace) or namespace == "amq":
        raise ValueError("HOMEWORK_NAMESPACE phải là một mã hợp lệ và khác 'amq'.")
    return f"{namespace}.{kind}"


def database(filename):
    directory = Path(os.environ.get("HOMEWORK_DATA_DIR", ".data"))
    directory.mkdir(parents=True, exist_ok=True)
    return sqlite3.connect(directory / filename, timeout=10)


def declare_exchange(channel, shared=False):
    name = exchange_name(shared)
    channel.exchange_declare(exchange=name, exchange_type="fanout", durable=True)
    return name


def declare_queue(channel, kind):
    exchange = declare_exchange(channel, shared=kind == "shared")
    queue = queue_name(kind)
    channel.queue_declare(queue=queue, durable=True)
    channel.queue_bind(queue=queue, exchange=exchange)
    return queue


def publish(event, shared=False):
    with connection() as conn:
        channel = conn.channel()
        exchange = declare_exchange(channel, shared)
        channel.confirm_delivery()
        channel.basic_publish(
            exchange=exchange,
            routing_key="",
            body=event.to_bytes(),
            properties=pika.BasicProperties(
                content_type="application/json",
                delivery_mode=pika.DeliveryMode.Persistent,
                message_id=event.event_id,
            ),
            mandatory=True,
        )


def worker_parser(label, *, allow_shared=True):
    parser = argparse.ArgumentParser(description=label)
    if allow_shared:
        parser.add_argument("--shared", action="store_true", help="dùng hàng đợi chung")
    parser.add_argument("--limit", type=positive_integer, help="dừng sau khi xử lý đủ số thông báo")
    return parser


def positive_integer(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("phải là số nguyên dương")
    return number


def consume(label, kind, handler, *, shared=False, limit=None):
    with connection() as conn:
        channel = conn.channel()
        queue = declare_queue(channel, "shared" if shared else kind)
        channel.basic_qos(prefetch_count=1)
        processed = 0

        def on_message(ch, method, properties, body):
            nonlocal processed
            try:
                event = Registration.from_bytes(body)
                if properties.message_id != event.event_id:
                    raise ValueError("Mã thông báo không khớp.")
            except (TypeError, ValueError, RecursionError):
                print(f"[{label}] Bỏ qua thông báo sai định dạng.", flush=True)
                ch.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
                return

            # Nếu xử lý lỗi, kết nối đóng và RabbitMQ đưa bản tin chưa ACK lại vào hàng đợi.
            handler(event)
            ch.basic_ack(delivery_tag=method.delivery_tag)
            processed += 1
            if processed == limit:
                ch.stop_consuming()

        channel.basic_consume(queue=queue, on_message_callback=on_message, auto_ack=False)
        print(f"[{label}] Đang chờ thông báo tại {queue}.", flush=True)
        channel.start_consuming()


def cli(main):
    try:
        main()
    except KeyboardInterrupt:
        return
    except pika.exceptions.UnroutableError:
        raise SystemExit("RabbitMQ chưa có hàng đợi nhận. Hãy chạy lệnh setup tương ứng.") from None
    except pika.exceptions.AMQPError as error:
        raise SystemExit(f"Lỗi RabbitMQ ({type(error).__name__}). Kiểm tra broker và cấu hình kết nối.") from None
    except (OSError, sqlite3.Error, ValueError) as error:
        raise SystemExit(str(error)) from None


def main():
    parser = argparse.ArgumentParser(description="Thiết lập và kiểm tra hàng đợi RabbitMQ")
    commands = parser.add_subparsers(dest="command", required=True)
    for command in ("setup", "status"):
        commands.add_parser(command).add_argument("--shared", action="store_true", help="dùng hàng đợi chung")
    args = parser.parse_args()
    kinds = ("shared",) if args.shared else CORE_QUEUES
    with connection() as conn:
        channel = conn.channel()
        for kind in kinds:
            if args.command == "setup":
                queue = declare_queue(channel, kind)
                print(f"[{queue}] Đã sẵn sàng.")
            else:
                queue = queue_name(kind)
                info = channel.queue_declare(queue=queue, passive=True).method
                print(f"[{queue}] Đang chờ: {info.message_count} | Consumer: {info.consumer_count}")


if __name__ == "__main__":
    cli(main)
