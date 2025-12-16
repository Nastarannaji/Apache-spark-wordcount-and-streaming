# producer_socket.py
import socket
import json
import time
from datetime import datetime
import random

HOST = 'localhost'
PORT = 9999

# اتصال به socket
with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
    s.bind((HOST, PORT))
    s.listen(1)
    print(f"Listening on {HOST}:{PORT}...")
    conn, addr = s.accept()
    with conn:
        print(f"Connected by {addr}")
        while True:
            # تولید داده تصادفی
            data = {
                "event_timestamp": datetime.now().isoformat(timespec='seconds'),
                "number": random.randint(1, 100)
            }
            message = json.dumps(data)
            conn.sendall((message + '\n').encode('utf-8'))  # ارسال با newline
            print(f"Sent: {message}")
            time.sleep(2)  # هر ۲ ثانیه یک داده
