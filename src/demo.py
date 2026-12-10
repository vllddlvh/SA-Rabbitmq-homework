"""Chạy năm thí nghiệm với RabbitMQ và in kết quả thực tế."""

import argparse
import os
import queue
import re
import shlex
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from contextlib import ExitStack, contextmanager
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from rabbit import connection, exchange_name, queue_name


ROOT = Path(__file__).resolve().parents[1]
CORE_WORKERS = ("email_worker.py", "tuition.py", "timetable.py")
EVENT_ID = re.compile(r"\bid=([0-9a-f-]{36})\b")
TIMEOUT = 12


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


class Demo:
    def __init__(self, workers, shared):
        self.workers = workers
        self.output = queue.Queue()
        self.stopped = set()
        self.kinds = ["shared"] if shared else ["email", "tuition", "timetable"]
        self.mode = ("--shared",) if shared else ()

    def run(self, script, *options, quiet=False, show_command=True):
        args = (f"src/{script}", *options)
        if show_command and not quiet:
            print("$ python " + shlex.join(args))
        result = subprocess.run(
            [sys.executable, "-u", *args],
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            encoding="utf-8", check=False, timeout=TIMEOUT,
        )
        if not quiet or result.returncode:
            print(result.stdout, end="")
        require(result.returncode == 0, f"{args[0]} thoát với mã {result.returncode}.")
        return result.stdout

    def start(self, script, *options):
        args = (f"src/{script}", *self.mode, *options)
        print("$ python " + shlex.join(args))
        worker = subprocess.Popen(
            [sys.executable, "-u", *args],
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            encoding="utf-8",
        )
        self.workers.callback(self.stop, worker)
        if script == "statistics_worker.py":
            self.kinds.append("statistics")

        def read_output():
            with worker.stdout:
                for line in worker.stdout:
                    self.output.put((worker, line.rstrip()))
            self.output.put((worker, None))

        threading.Thread(target=read_output, daemon=True).start()
        ready_worker, ready = self.next_line()
        require(
            ready_worker is worker and "Đang chờ thông báo" in ready,
            f"{script} chưa đăng ký consumer.",
        )
        return worker

    def stop(self, worker):
        self.stopped.add(worker)
        if worker.poll() is None:
            worker.terminate()
            try:
                worker.wait(timeout=4)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait()

    def next_line(self):
        deadline = time.monotonic() + TIMEOUT
        while True:
            try:
                worker, line = self.output.get(timeout=max(0, deadline - time.monotonic()))
            except queue.Empty as error:
                raise RuntimeError("Hết thời gian chờ log từ consumer.") from error
            if worker in self.stopped:
                continue
            require(line is not None, f"{Path(worker.args[2]).name} đã thoát.")
            print(line)
            return worker, line

    def publish(self, course="CT101", credits=3, student="SV001", *, show_command=True):
        output = self.run(
            "register.py", *self.mode, "add", student, course, str(credits),
            show_command=show_command,
        )
        event_id = EVENT_ID.search(output)
        require(event_id is not None, "Đăng ký chưa in mã thông báo được gửi.")
        return event_id[1]

    def resend(self, event_id):
        output = self.run("register.py", *self.mode, "resend", event_id)
        require("Đã gửi lại" in output and f"id={event_id}" in output, "Mã gửi lại phải giữ nguyên.")

    def receive(self, expected_ids):
        observed_ids = []
        lines = []
        for _ in expected_ids:
            _, line = self.next_line()
            event_id = EVENT_ID.search(line)
            require(event_id is not None, "Consumer chưa in mã thông báo đã xử lý.")
            observed_ids.append(event_id[1])
            lines.append(line)
        require(Counter(observed_ids) == Counter(expected_ids), "Các mã nhận được lệch so với mã đã gửi.")
        return lines

    def state(self, kind):
        with connection() as conn:
            status = conn.channel().queue_declare(queue=queue_name(kind), passive=True).method
        print(f"[{kind}] Tin chờ xử lý = {status.message_count} | Consumer = {status.consumer_count}")
        return status.message_count, status.consumer_count

    def cleanup(self):
        with connection() as conn:
            channel = conn.channel()
            for kind in self.kinds:
                channel.queue_delete(queue=queue_name(kind))
            channel.exchange_delete(exchange=exchange_name(bool(self.mode)))


@contextmanager
def isolated_broker(*, shared=False, show_setup=True):
    namespace = f"demo-{uuid4().hex[:8]}"
    with tempfile.TemporaryDirectory(prefix="rabbitmq-homework-") as data_dir:
        sandbox = {
            "HOMEWORK_NAMESPACE": namespace,
            "HOMEWORK_DATA_DIR": data_dir,
            "PYTHONIOENCODING": "utf-8",
        }
        with patch.dict(os.environ, sandbox), ExitStack() as cleanup, ExitStack() as workers:
            demo = Demo(workers, shared)
            demo.run("rabbit.py", "setup", *demo.mode, quiet=not show_setup)
            cleanup.callback(demo.cleanup)
            yield demo


def check_fanout():
    print("CÂU 1 · MỖI ỨNG DỤNG CÓ HÀNG ĐỢI RIÊNG")
    with isolated_broker() as demo:
        for script in CORE_WORKERS:
            demo.start(script)
        event_id = demo.publish()
        received = demo.receive([event_id] * 3)
        require(
            {line.split("]")[0] for line in received} == {"[Email", "[Học phí", "[Thời khóa biểu"},
            "Cần thấy thông báo ở đủ ba ứng dụng.",
        )
        print("Kết quả · 3 ứng dụng đều xử lý cùng một mã thông báo.")


def check_shared_queue():
    print("CÂU 2 · BA ỨNG DỤNG ĐỌC CHUNG MỘT HÀNG ĐỢI")
    with isolated_broker(shared=True) as demo:
        for script in CORE_WORKERS:
            demo.start(script)
        require(demo.state("shared") == (0, 3), "Cần đủ ba consumer trên hàng đợi chung.")
        print("Gửi sáu thông báo đăng ký từ CT101 đến CT106 vào hàng đợi chung.")
        event_ids = [demo.publish(f"CT{course}", show_command=False) for course in range(101, 107)]
        demo.receive(event_ids)
        print("Kết quả · 6 thông báo gửi đi, mỗi mã xuất hiện đúng 1 lần trong log xử lý.")


def check_offline():
    print("CÂU 3 · HỌC PHÍ TẮT KHI ĐĂNG KÝ NĂM MÔN")
    with isolated_broker() as demo:
        worker = demo.start("tuition.py")
        demo.stop(worker)
        print("Đã dừng chương trình Học phí.")
        print("Đăng ký năm môn từ CT101 đến CT105 khi Học phí đang tắt.")
        event_ids = [
            demo.publish(f"CT{course}", credits, show_command=False)
            for course, credits in enumerate((3, 2, 4, 2, 3), start=101)
        ]
        require(demo.state("tuition") == (5, 0), "Cần có năm tin chờ khi Học phí tắt.")
        demo.start("tuition.py")
        received = demo.receive(event_ids)
        require("Tổng học phí: 7.000.000 đ" in received[-1], "Tổng 14 tín chỉ phải là 7.000.000 đ.")
        require(demo.state("tuition") == (0, 1), "Hàng đợi vẫn còn tin chờ.")
        print("Kết quả · Học phí nhận đủ 5 thông báo sau khi bật lại.")


def check_statistics():
    print("CÂU 4 · THÊM CHƯƠNG TRÌNH THỐNG KÊ")
    with isolated_broker() as demo:
        for script in CORE_WORKERS:
            demo.start(script)
        demo.start("statistics_worker.py")
        for student, count in (("SV001", 1), ("SV002", 2)):
            event_id = demo.publish(student=student)
            received = demo.receive([event_id] * 4)
            require(
                any(f"Sĩ số CT101: {count}" in line for line in received),
                f"Thống kê phải báo sĩ số CT101 là {count}.",
            )
        print("Kết quả · Dùng nguyên lệnh Đăng ký và Thống kê nhận đủ hai thông báo.")


def check_duplicate():
    print("CÂU 5 · GỬI LẠI CÙNG MỘT THÔNG BÁO")
    modes = (
        ("Chưa kiểm tra mã thông báo", False, "3.000.000 đ"),
        ("Kiểm tra mã thông báo bằng SQLite", True, "1.500.000 đ"),
    )
    for title, check_id, total in modes:
        print(f"\n{title}")
        options = ("--limit", "1") if check_id else ("--allow-duplicates",)
        with isolated_broker(show_setup=False) as demo:
            worker = demo.start("tuition.py", *options)
            event_id = demo.publish()
            first, = demo.receive([event_id])
            require("Tổng học phí: 1.500.000 đ" in first, "Mỗi môn 3 tín chỉ có giá 1.500.000 đ.")
            if check_id:
                require(worker.wait(timeout=TIMEOUT) == 0, "Học phí thoát trước khi hoàn tất.")
                demo.stop(worker)
                print("Khởi động lại Học phí, giữ nguyên dữ liệu SQLite.")
                demo.start("tuition.py")
            demo.resend(event_id)
            second, = demo.receive([event_id])
            require(f"Tổng học phí: {total}" in second, "Tổng học phí sau khi gửi lại lệch dự kiến.")
            if check_id:
                require("Bỏ qua thông báo trùng" in second, "Consumer phải nhận ra mã đã xử lý.")
    print("Kết quả · Khi kiểm tra mã, 2 lượt nhận chỉ làm tăng học phí 1 lần.")


CHECKS = {
    "1": check_fanout,
    "2": check_shared_queue,
    "3": check_offline,
    "4": check_statistics,
    "5": check_duplicate,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=[*CHECKS, "all"])
    args = parser.parse_args()
    checks = CHECKS.values() if args.case == "all" else (CHECKS[args.case],)
    for index, check in enumerate(checks):
        if index:
            print()
        check()


if __name__ == "__main__":
    main()
