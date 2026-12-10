from contextlib import closing

from rabbit import cli, consume, database, worker_parser


PRICE_PER_CREDIT = 500_000


def format_money(amount):
    return f"{amount:,}".replace(",", ".") + " đ"


def main():
    parser = worker_parser("Tính học phí theo số tín chỉ")
    parser.add_argument("--allow-duplicates", action="store_true", help="minh họa trường hợp cộng trùng")
    args = parser.parse_args()

    parts = ["tuition"]
    if args.shared:
        parts.append("shared")
    if args.allow_duplicates:
        parts.append("duplicates")
    filename = "-".join(parts) + ".sqlite3"

    with closing(database(filename)) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS charges (
                event_id TEXT NOT NULL,
                student_id TEXT NOT NULL,
                amount INTEGER NOT NULL
            )
        """)
        if not args.allow_duplicates:
            db.execute("CREATE UNIQUE INDEX IF NOT EXISTS one_charge_per_event ON charges(event_id)")

        def add_charge(event):
            amount = event.credits * PRICE_PER_CREDIT
            values = (event.event_id, event.student_id, amount)
            # Ghi khoản thu và đánh dấu mã đã xử lý bằng cùng một hàng trong SQLite.
            with db:
                if args.allow_duplicates:
                    inserted = db.execute("INSERT INTO charges VALUES (?, ?, ?)", values)
                else:
                    inserted = db.execute(
                        "INSERT INTO charges VALUES (?, ?, ?) ON CONFLICT(event_id) DO NOTHING", values
                    )
                total = db.execute(
                    "SELECT COALESCE(SUM(amount), 0) FROM charges WHERE student_id = ?",
                    (event.student_id,),
                ).fetchone()[0]

            if inserted.rowcount:
                result = f"{event.student_id} +{format_money(amount)}"
            else:
                result = f"Bỏ qua thông báo trùng cho {event.student_id}"
            print(
                f"[Học phí] {result} | Tổng học phí: {format_money(total)} | id={event.event_id}",
                flush=True,
            )

        consume("Học phí", "tuition", add_charge, shared=args.shared, limit=args.limit)


if __name__ == "__main__":
    cli(main)
