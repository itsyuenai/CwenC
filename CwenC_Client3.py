#!/usr/bin/env python3
import socket
import sys
import pickle
import struct
import argparse
import threading
import sqlite3
from datetime import datetime

# --- DATABASE LOKAL (HANYA UNTUK FAVORIT) ---
DB_FILE = "client_favorites.db"

def init_local_db():
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    # Tabel hanya menyimpan ID pesan yang difavoritkan
    c.execute('''CREATE TABLE IF NOT EXISTS favorites (msg_id INTEGER PRIMARY KEY)''')
    conn.commit()
    conn.close()

def add_favorite(msg_id):
    try:
        conn = sqlite3.connect(DB_FILE)
        c = conn.cursor()
        c.execute("INSERT OR IGNORE INTO favorites (msg_id) VALUES (?)", (msg_id,))
        conn.commit()
        conn.close()
        print(f"--- [Sistem] Pesan ID:{msg_id} ditambahkan ke Favorit ---")
    except Exception as e:
        print(f"--- [Sistem] Gagal favorit: {e} ---")

def is_favorite(msg_id):
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("SELECT 1 FROM favorites WHERE msg_id = ?", (msg_id,))
    result = c.fetchone()
    conn.close()
    return result is not None

# --- NETWORK FUNCTIONS ---
def send(channel, *args):
    try:
        buffer = pickle.dumps(args)
        value = socket.htonl(len(buffer))
        size = struct.pack("L",value)
        channel.send(size)
        channel.send(buffer)
    except socket.error:
        pass

def receive(channel):
    try:
        size = struct.calcsize("L")
        size_data = channel.recv(size)
        if not size_data: return None
        size = socket.ntohl(struct.unpack("L", size_data)[0])
        buf = b""
        while len(buf) < size:
            data = channel.recv(size - len(buf))
            if not data: return None
            buf += data
        return pickle.loads(buf)[0]
    except (socket.error, struct.error, IndexError):
        return None

class ChatClient(object):
    def __init__(self, name, port, host):
        self.name = name
        self.connected = False
        self.host = host
        self.port = port
        self.prompt_text = f'[{name}]> '
        
        init_local_db()
        
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.connect((host, self.port))
            print(f"--- [Sistem] Menghubungkan ke server {host}:{port} ---")
            self.connected = True
            
            send(self.sock,'NAME: ' + self.name)
            data = receive(self.sock)
            
            if data and 'CLIENT:' in data:
                print("--- [Sistem] Berhasil terhubung! ---")
            else:
                print("--- [Sistem] Gagal handshake. ---")
                self.connected = False

        except socket.error:
            print(f"--- [Sistem] Gagal terhubung. ---")
            sys.exit(1)
    
    def listen_to_server(self):
        while self.connected:
            data = receive(self.sock)
            if not data:
                print('\n--- [Sistem] Koneksi terputus. ---')
                self.connected = False
                break
            
            # Cek apakah data adalah History (Tuple) atau Pesan Biasa (String)
            if isinstance(data, tuple) and data[0] == 'HISTORY_DATA':
                self.display_history(data[1])
            else:
                sys.stdout.write('\r' + ' ' * 50 + '\r') 
                sys.stdout.write(str(data) + '\n')
                sys.stdout.write(self.prompt_text)
                sys.stdout.flush()

    def display_history(self, history_rows):
        print("\n--- [Riwayat Chat Server] ---")
        for row in history_rows:
            # row = (id, ts, sender, target, content)
            msg_id, ts, sender, target, content = row
            dt = datetime.fromtimestamp(ts).strftime('%H:%M')
            
            # Cek favorit di DB lokal
            fav_icon = "⭐" if is_favorite(msg_id) else ""
            
            prefix = ""
            if target == 'ALL':
                prefix = f"#[{sender}]"
            elif sender == self.name:
                prefix = f"(PM ke {target})"
            else:
                prefix = f"(PM dari {sender})"
            
            print(f"ID:{msg_id} {fav_icon} [{dt}] {prefix}>> {content}")
        print("--- [Akhir Riwayat] ---\n")
        sys.stdout.write(self.prompt_text)
        sys.stdout.flush()

    def run(self):
        t = threading.Thread(target=self.listen_to_server)
        t.daemon = True
        t.start()

        while self.connected:
            try:
                sys.stdout.write(self.prompt_text)
                sys.stdout.flush()
                msg = input()
                
                if not self.connected: break

                if msg.lower() == 'q':
                    self.connected = False
                    self.sock.close()
                    break
                
                elif msg.lower() == '/help':
                    print("\n--- [Bantuan] ---")
                    print("/users          : Lihat user online")
                    print("@nama pesan     : Chat personal")
                    print("/history        : Lihat riwayat (ID & Favorit)")
                    print("/favorite [ID]  : Tandai pesan penting")
                    print("/q              : Keluar")
                    print("-----------------\n")
                
                elif msg.startswith('/favorite'):
                    parts = msg.split()
                    if len(parts) == 2 and parts[1].isdigit():
                        add_favorite(int(parts[1]))
                    else:
                        print("--- [Sistem] Gunakan: /favorite [ID Angka] ---")

                elif msg:
                    send(self.sock, msg)
            
            except (EOFError, KeyboardInterrupt):
                self.connected = False
                self.sock.close()
                break

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', action="store", dest="host", required=True)
    parser.add_argument('--name', action="store", dest="name", required=True)
    parser.add_argument('--port', action="store", dest="port", type=int, required=True)
    given_args = parser.parse_args()
    
    client = ChatClient(given_args.name, given_args.port, given_args.host)
    client.run()