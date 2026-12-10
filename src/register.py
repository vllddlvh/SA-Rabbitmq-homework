import argparse
import sys
from contextlib import closing
from uuid import UUID, uuid4

import pika

from rabbit import Registration, cli, database, publish


def main():
    parser = argparse.ArgumentParser(description="Gửi thông báo đăng ký môn học")
    parser.add_argument("--shared", action="store_true", help="gửi đến hàng đợi chung của bài thử")
    commands = parser.add_subparsers(dest="command", required=True)
    add = commands.add_parser("add", help="đăng ký môn và gửi thông báo mới")
    add.add_argument("student_id", metavar="MÃ_SV")
    add.add_argument("course_id", metavar="MÃ_MÔN")
    add.add_argument("credits", type=int, metavar="SỐ_TÍN_CHỈ")
    resend = commands.add_parser("resend", help="gửi lại thông báo theo mã cũ")
    resend.add_argument("event_id", metavar="MÃ_THÔNG_BÁO")
    args = parser.parse_args()

    with closing(database("registrations.sqlite3")) as db:
        db.execute("CREATE TABLE IF NOT EXISTS events (event_id TEXT PRIMARY KEY, body BLOB NOT NULL)")
        if args.command == "add":
            event = Registration(str(uuid4()), args.student_id, args.course_id, args.credits)
            # Lưu trước khi gửi để vẫn có thể gửi lại nếu kết nối lỗi hoặc bị ngắt.
            with db:
                db.execute("INSERT INTO events VALUES (?, ?)", (event.event_id, event.to_bytes()))
            action = "Đã gửi"
        else:
            try:
                event_id = str(UUID(args.event_id))
            except ValueError:
                raise SystemExit("Mã thông báo phải là UUID chuẩn.") from None
            row = db.execute("SELECT body FROM events WHERE event_id = ?", (event_id,)).fetchone()
            if row is None:
                raise SystemExit(f"Không tìm thấy thông báo {event_id}.")
            event = Registration.from_bytes(row[0])
            action = "Đã gửi lại"

    try:
        publish(event, shared=args.shared)
    except (pika.exceptions.AMQPError, OSError, ValueError):
        shared_option = " --shared" if args.shared else ""
        print(
            f"[Đăng ký] Đã lưu id={event.event_id}. Gửi lại bằng "
            f"`python src/register.py{shared_option} resend {event.event_id}`.",
            file=sys.stderr,
            flush=True,
        )
        raise

    print(
        f"[Đăng ký] {action} | id={event.event_id} | {event.student_id} | "
        f"{event.course_id} | {event.credits} tín chỉ",
        flush=True,
    )


if __name__ == "__main__":
    cli(main)
