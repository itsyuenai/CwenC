#!/usr/bin/env python3
import select
import socket
import sys
import signal
import pickle
import struct
import argparse
import sqlite3
import time
from datetime import datetime

# --- DATABASE CONFIG ---
DB_NAME = "server_chat_history.db"

def init_db():
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS messages
                 (id INTEGER PRIMARY KEY AUTOINCREMENT,
                  timestamp REAL,
                  sender TEXT,
                  target TEXT,
                  content TEXT)''')
    conn.commit()
    conn.close()

def save_message_to_db(sender, target, content):
    try:
        conn = sqlite3.connect(DB_NAME)
        c = conn.cursor()
        ts = time.time()
        c.execute("INSERT INTO messages (timestamp, sender, target, content) VALUES (?, ?, ?, ?)",
                  (ts, sender, target, content))
        conn.commit()
        conn.close()
        
        # Jalankan janitor setiap kali ada pesan baru masuk (atau bisa pakai thread terpisah)
        run_janitor() 
    except Exception as e:
        print(f"DB Error: {e}")

def run_janitor():
    """Menghapus pesan yang lebih tua dari 24 jam"""
    try:
        conn = sqlite3.connect(DB_NAME)
        c = conn.cursor()
        
        # 1. Hapus pesan > 24 jam
        time_limit = time.time() - 86400 # 24 jam yang lalu
        c.execute("DELETE FROM messages WHERE timestamp < ?", (time_limit,))
        deleted_count = c.rowcount
        
        if deleted_count > 0:
            print(f"[Server Janitor] Menghapus {deleted_count} pesan kadaluarsa (>24 jam).")
            
        # 2. (Opsional) Batasi total pesan di server agar tidak meledak (misal max 1000)
        c.execute("SELECT COUNT(*) FROM messages")
        total_msg = c.fetchone()[0]
        if total_msg > 1000:
            excess = total_msg - 1000
            # Hapus yang terlama
            c.execute(f"DELETE FROM messages WHERE id IN (SELECT id FROM messages ORDER BY timestamp ASC LIMIT {excess})")
            print(f"[Server Janitor] Storage penuh. Menghapus {excess} pesan terlama.")

        conn.commit()
        conn.close()
    except Exception as e:
        print(f"Janitor Error: {e}")

def get_user_history_data(username):
    conn = sqlite3.connect(DB_NAME)
    c = conn.cursor()
    # Janitor juga bisa dijalankan saat request history untuk memastikan data bersih
    run_janitor()
    
    query = """
        SELECT id, timestamp, sender, target, content 
        FROM messages 
        WHERE target = 'ALL' 
           OR target = ? 
           OR sender = ?
        ORDER BY timestamp ASC
        LIMIT 100
    """
    c.execute(query, (username, username))
    rows = c.fetchall()
    conn.close()
    return rows

# --- Fungsi Helper (Send/Receive) ---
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
        if not size_data: return ''
        size = socket.ntohl(struct.unpack("L", size_data)[0])
    except (struct.error, socket.error):
        return ''
    
    buf = b""
    while len(buf) < size:
        try:
            chunk = channel.recv(size - len(buf))
            if not chunk: return ''
            buf += chunk
        except socket.error:
            return ''
            
    return pickle.loads(buf)[0]

class ChatServer(object):
    def __init__(self, host, port, backlog=5):
        self.clients = 0
        self.clientmap = {} 
        self.outputs = [] 
        self.server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind((host, port))
        print(f'Server listening to port: {port} ...')
        init_db()
        # Jalankan janitor saat startup
        print("Running initial cleanup...")
        run_janitor()
        self.server.listen(backlog)
        signal.signal(signal.SIGINT, self.sighandler)
    
    def sighandler(self, signum, frame):
        print('Shutting down server...')
        for output in self.outputs:
            try: output.close()
            except: pass
        self.server.close()
        sys.exit()
    
    def get_client_name(self, client):
        try:
            return self.clientmap[client][1]
        except:
            return "Unknown"

    def cleanup_client(self, sock, inputs):
        if sock in inputs: inputs.remove(sock)
        if sock in self.outputs: self.outputs.remove(sock)
        if sock in self.clientmap:
            name = self.get_client_name(sock)
            del self.clientmap[sock]
            self.clients -= 1
            msg = f"\n(User {name} has left the chat)"
            for output in self.outputs:
                send(output, msg)
        try: sock.close()
        except: pass

    def run(self):
        inputs = [self.server]
        self.outputs = []
        running = True
        while running:
            try:
                readable, writeable, exceptional = select.select(inputs, self.outputs, [])
            except (select.error, socket.error, ValueError):
                for s in inputs:
                    try:
                        if s.fileno() == -1: inputs.remove(s)
                    except: inputs.remove(s)
                if not inputs: break
                continue
            
            for sock in readable:
                if sock == self.server:
                    try:
                        client, address = self.server.accept()
                        data_name = receive(client)
                        if data_name and 'NAME: ' in data_name:
                            cname = data_name.split('NAME: ')[1]
                            self.clients += 1
                            send(client, 'CLIENT: ' + str(address[0]))
                            inputs.append(client)
                            self.clientmap[client] = (address, cname)
                            self.outputs.append(client)
                            msg = f"\n(Connected: {cname} from {address})"
                            for output in self.outputs:
                                send(output, msg)
                        else:
                            client.close()
                    except socket.error: pass
                else:
                    try:
                        data = receive(sock)
                        if data:
                            sender_name = self.get_client_name(sock)

                            if data.strip() == '/users':
                                online_users = [info[1] for info in self.clientmap.values()]
                                msg = "\n--- Online Users: " + ", ".join(online_users) + " ---"
                                send(sock, msg)

                            elif data.strip() == '/history':
                                history_data = get_user_history_data(sender_name)
                                send(sock, ('HISTORY_DATA', history_data))

                            elif data.strip().startswith('@'):
                                try:
                                    clean_data = data.strip()
                                    parts = clean_data.split(' ', 1)
                                    target_name = parts[0][1:].strip()
                                    
                                    if len(parts) > 1:
                                        content = parts[1].strip()
                                        save_message_to_db(sender_name, target_name, content)

                                        target_socket = None
                                        for client_sock, info in self.clientmap.items():
                                            if info[1].strip() == target_name:
                                                target_socket = client_sock
                                                break
                                        
                                        if target_socket:
                                            send(target_socket, f'\n[PM dari {sender_name}]>> {content}')
                                            send(sock, f"\n[PM terkirim ke {target_name}]>> {content}")
                                        else:
                                            send(sock, f"\n[Sistem] User '{target_name}' offline, pesan tersimpan.")
                                    else:
                                         send(sock, "\n[Sistem] Format: @nama pesan")
                                except Exception:
                                    send(sock, "\n[Sistem] Error kirim pesan.")

                            else:
                                save_message_to_db(sender_name, "ALL", data)
                                msg = f'\n#[{sender_name}]>> {data}'
                                for output in self.outputs:
                                    if output != sock:
                                        send(output, msg)
                        else:
                            self.cleanup_client(sock, inputs)
                    except socket.error:
                        self.cleanup_client(sock, inputs)
        self.server.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument('--host', action="store", dest="host", required=True)
    parser.add_argument('--port', action="store", dest="port", type=int, required=True)
    given_args = parser.parse_args()
    server = ChatServer(given_args.host, given_args.port)
    server.run()