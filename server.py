import asyncio
import json
import os
import shutil
import websockets

PORT = 8765
ACCOUNTS_DIR = r"D:\Kordis\учетные записи"
OFFLINE_MSGS_FILE = "offline_messages.json"

# Создаем папку для разработчика, если её нет
if not os.path.exists(ACCOUNTS_DIR):
    os.makedirs(ACCOUNTS_DIR)

# Хранилище оффлайн сообщений: { "ник_получателя": [список_сообщений] }
if os.path.exists(OFFLINE_MSGS_FILE):
    with open(OFFLINE_MSGS_FILE, "r", encoding="utf-8") as f:
        offline_buffer = json.load(f)
else:
    offline_buffer = {}

CONNECTED_USERS = {} # { "ник": websocket }

async def send_to_dev_chat(sender_nick, filename):
    """Дублирует файл учетной записи в специальный чат разработчика"""
    for nick, ws in CONNECTED_USERS.items():
        if nick.lower() == "dev": # Если вы зашли под ником Dev
            packet = {
                "type": "msg",
                "room": "Учетные записи",
                "sender": "Система [Регистрация]",
                "text": f"✨ Зарегистрирован новый пользователь: {sender_nick}. Файл сохранен на диск."
            }
            await ws.send(json.dumps(packet))

async def handle_client(websocket):
    my_nick = None
    try:
        async for message in websocket:
            data = json.loads(message)
            msg_type = data.get("type")

            # 1. ЛОГИКА РЕГИСТРАЦИИ И АВТОРИЗАЦИИ
            if msg_type == "auth":
                action = data.get("action")
                nick = data.get("nick")
                email = data.get("email")
                password = data.get("password")

                user_file = os.path.join(ACCOUNTS_DIR, f"{nick}.json")

                if action == "register":
                    if os.path.exists(user_file):
                        await websocket.send(json.dumps({"type": "auth_res", "status": "error", "message": "Ник занят!"}))
                    else:
                        # Сохраняем учетку на диск D:\ (всего пару КБ)
                        user_data = {"nick": nick, "email": email, "password": password}
                        with open(user_file, "w", encoding="utf-8") as f:
                            json.dump(user_data, f, ensure_ascii=False, indent=4)
                        
                        # Вывод в консоль разработчика
                        print(f"\n[🔥 РЕГИСТРАЦИЯ]: Ник: {nick} | Почта: {email} | Пароль: {password}")
                        
                        await websocket.send(json.dumps({"type": "auth_res", "status": "success", "message": "Успешная регистрация!"}))
                        await send_to_dev_chat(nick, f"{nick}.json")

                elif action == "login":
                    if not os.path.exists(user_file):
                        await websocket.send(json.dumps({"type": "auth_res", "status": "error", "message": "Пользователь не найден!"}))
                    else:
                        with open(user_file, "r", encoding="utf-8") as f:
                            saved_data = json.load(f)
                        if saved_data["password"] == password:
                            my_nick = nick
                            CONNECTED_USERS[my_nick] = websocket
                            print(f"[🟢 СЕТЬ]: {my_nick} вошел в онлайн.")
                            await websocket.send(json.dumps({"type": "auth_res", "status": "success", "message": "Вход выполнен!", "nick": my_nick}))
                            
                            # ОТПРАВКА ОФФЛАЙН СООБЩЕНИЙ
                            if my_nick in offline_buffer and offline_buffer[my_nick]:
                                print(f"[📩 ОФФЛАЙН]: Передаем накопленные сообщения для {my_nick}")
                                for pending_msg in offline_buffer[my_nick]:
                                    await websocket.send(json.dumps(pending_msg))
                                offline_buffer[my_nick] = []
                                with open(OFFLINE_MSGS_FILE, "w", encoding="utf-8") as f:
                                    json.dump(offline_buffer, f)
                        else:
                            await websocket.send(json.dumps({"type": "auth_res", "status": "error", "message": "Неверный пароль!"}))

            # 2. ПЕРЕДАЧА СООБЩЕНИЙ И ФАЙЛОВ (ОНЛАЙН / ОФФЛАЙН)
            elif msg_type == "msg":
                room = data.get("room")
                recipient = data.get("recipient") # Если отправка конкретному человеку
                
                # Защита чата "Учетные записи" от отправки сообщений обычными юзерами
                if room == "Учетные записи" and my_nick.lower() != "dev":
                    continue

                packet = {
                    "type": "msg",
                    "room": room,
                    "sender": my_nick,
                    "text": data.get("text"),
                    "file_data": data.get("file_data"), # База64 строка файла
                    "file_name": data.get("file_name")
                }

                # Если это личка конкретному человеку
                if recipient:
                    if recipient in CONNECTED_USERS:
                        # Человек в онлайне — шлем сразу
                        await CONNECTED_USERS[recipient].send(json.dumps(packet))
                    else:
                        # ЧЕЛОВЕК ОФФЛАЙН — консервируем сообщение на диске сервера!
                        print(f"[💾 ОФФЛАЙН ЗАПИСЬ]: Пользователь {recipient} спит. Сохраняем сообщение от {my_nick}")
                        if recipient not in offline_buffer:
                            offline_buffer[recipient] = []
                        offline_buffer[recipient].append(packet)
                        with open(OFFLINE_MSGS_FILE, "w", encoding="utf-8") as f:
                            json.dump(offline_buffer, f, ensure_ascii=False, indent=4)
                else:
                    # Рассылка по комнатам (группам)
                    for user, ws in CONNECTED_USERS.items():
                        if user != my_nick:
                            await ws.send(json.dumps(packet))

    except Exception as e:
        print(f"[⚠ ОШИБКА КЛИЕНТА]: {e}")
    finally:
        if my_nick in CONNECTED_USERS:
            del CONNECTED_USERS[my_nick]
            print(f"[🔴 СЕТЬ]: {my_nick} отключился.")

async def main():
    # Облако само передаст нужный порт, а если запускаем дома — включится 8765
    port = int(os.environ.get("PORT", 8765))
    server = await websockets.serve(handle_client, "0.0.0.0", port)
    print(f"🚀 Центральный Сервер КОРДИС запущен на порту {port}...")
    print(f"📁 Папка учета разработчика: {ACCOUNTS_DIR}")
    await server.wait_closed()

if __name__ == "__main__":
    asyncio.run(main())
