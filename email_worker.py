from rabbit import cli, consume, worker_parser


def send_email(event):
    print(
        f"[Email] Đã gửi email cho {event.student_id} về môn {event.course_id} | id={event.event_id}",
        flush=True,
    )


def main():
    args = worker_parser("In thông báo gửi email cho sinh viên").parse_args()
    consume("Email", "email", send_email, shared=args.shared, limit=args.limit)


if __name__ == "__main__":
    cli(main)
