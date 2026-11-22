import json
import random
import time
import os
from datetime import datetime
from pathlib import Path

OUTPUT_DIR = Path("input")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

produk = {
    "Laptop": 7000000,
    "Mouse": 150000,
    "Keyboard": 300000,
    "Monitor": 1800000
}

nomor = 1
print("File Producer aktif. Tekan CTRL+C untuk berhenti.")

try:
    while True:
        nama_produk = random.choice(list(produk.keys()))
        transaksi = {
            "id_transaksi": f"T{nomor:04d}",
            "produk": nama_produk,
            "jumlah": random.randint(1, 5),
            "harga": produk[nama_produk],
            "event_time": datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
        }

        file_final = OUTPUT_DIR / f"transaksi_{nomor:06d}.json"
        file_temp = OUTPUT_DIR / f"transaksi_{nomor:06d}.tmp"

        with open(file_temp, "w", encoding="utf-8")as f:
            f.write(json.dumps(transaksi)+ "\n")

        os.replace(file_temp, file_final)
        print("File dibuat:", transaksi)

        nomor += 1
        time.sleep(2)
except KeyboardInterrupt:
    print("\nFile Producer dihentikan.")
