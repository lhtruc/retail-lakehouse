"""Đóng vai cửa hàng: đọc CSV, đổi mỗi dòng thành một tin JSON, gửi vào Kafka.

Ví dụ: docker compose run --rm simulator --topic sales --start 2016-08-01 --end 2016-08-01
"""
import argparse
import json
import os
import sys
import time
from bisect import bisect_left

from confluent_kafka import Producer

failed = 0


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--topic", required=True, choices=["sales", "transactions"])
    p.add_argument("--start", required=True, help="ngày đầu, ví dụ 2016-08-01")
    p.add_argument("--end", required=True, help="ngày cuối, có gửi cả ngày này")
    p.add_argument("--rate", type=int, default=0, help="số tin mỗi giây, 0 là nhanh hết mức")
    p.add_argument("--to-topic", help="gửi sang topic khác tên, dùng khi thử")
    return p.parse_args()


def read(path, start, end):
    """Trả về từng dòng trong khoảng ngày. File đã xếp theo ngày nên nhảy thẳng tới chỗ cần."""
    with open(path, "rb") as f:
        header = f.readline().decode().strip().split(",")
        date_col = header.index("date")
        first, size = f.tell(), os.path.getsize(path)

        def date_at(pos):
            f.seek(pos)
            f.readline()  # bỏ dòng đang dở
            line = f.readline().decode()
            return line.split(",")[date_col] if line else "9999"

        skip = bisect_left(range(first, size), start, key=date_at)
        f.seek(first + skip)
        if skip:
            f.readline()

        for line in f:
            row = dict(zip(header, line.decode().strip().split(",")))
            if row["date"] > end:
                return
            if row["date"] >= start:
                yield row


def on_delivery(err, _msg):
    global failed
    if err:
        failed += 1


def send(producer, topic, row):
    value = json.dumps(row)
    while True:
        try:
            producer.produce(topic, key=row["store_nbr"], value=value, on_delivery=on_delivery)
            return
        except BufferError:  # hàng đợi đầy, chờ Kafka nhận bớt
            producer.poll(0.1)


def main():
    args = parse_args()
    topic = args.to_topic or args.topic
    producer = Producer({
        "bootstrap.servers": "kafka:9092",
        "compression.type": "lz4",
        "linger.ms": 50,
        "enable.idempotence": True,  # mạng lỗi phải gửi lại cũng không tạo tin trùng
    })

    sent, day, began = 0, None, time.time()
    for row in read(f"/data/{args.topic}.csv", args.start, args.end):
        if row["date"] != day:
            day = row["date"]
            print(f"{day}  đã gửi {sent:,}", flush=True)
        send(producer, topic, row)
        sent += 1
        if sent % 1000 == 0:
            producer.poll(0)
        if args.rate and sent % max(1, args.rate // 10) == 0:
            time.sleep(max(0, began + sent / args.rate - time.time()))

    producer.flush()
    seconds = time.time() - began
    print(f"Xong: {sent:,} tin vào topic {topic}, {seconds:.0f} giây, {sent / seconds:,.0f} tin/giây")
    if failed:
        sys.exit(f"Lỗi: {failed:,} tin không gửi được")


main()
