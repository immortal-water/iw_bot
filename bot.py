import dataclasses
import uvicorn
import threading, queue
import json
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from dotenv import dotenv_values
from typing import Literal

config = dotenv_values('.env')
ws_path: str = config.get('ws_path') or '/onebot/v11/ws'
host: str = config.get('host') or '127.0.0.1'
port: int = int(config.get('port') or '8080')

@dataclasses.dataclass
class msg:
    """
        框架处理消息类:
            Type: info: 日志, warn: 警告, error: 错误, event: 事件, cmd: 命令
            Des: 描述
            data: 携带数据
    """
    Type: Literal['info', 'warn', 'error', 'event', 'cmd']
    Des: str = ''
    Data: dict | None = None

@dataclasses.dataclass
class cmd:
    """
        命令类:
            Type: op: 管理员, user: 普通用户, cmd: 控制台
            user_id: 发起人 id
            args: 命令参数
    """
    Type: Literal['op', 'user', 'cmd']
    User_id: int
    Args: list[str]


msg_queue: queue.Queue[msg | None] = queue.Queue(25565)

def start_server():
    app = FastAPI()
    @app.websocket(ws_path)
    async def websocket_endpoint(websocket: WebSocket):
        await websocket.accept()
        try:
            while True:
                data = await websocket.receive_text()
                msg_queue.put(msg('event', '收到事件', json.loads(data)))
        except WebSocketDisconnect:
            msg_queue.put(msg('error', '断开连接'))
        except Exception as e:
            msg_queue.put(msg('error', f'发生错误: {e}'))
    uvicorn.run(app, host = host, port = port)
threading.Thread(target = start_server, daemon = True).start()

def cmd_input():
    while True:
        try:
            line = input()
        except EOFError:
            msg_queue.put(None)
            break
        args = line.split()
        data = dataclasses.asdict(cmd('cmd', 0, args))
        msg_queue.put(msg('cmd', '控制台命令', data))
threading.Thread(target = cmd_input, daemon = True).start()

while True:
    item = msg_queue.get()
    if item is None:
        msg_queue.task_done()
        break
    print(f'[{item.Type}] {item.Des}:\n{'' if item.Data is None else json.dumps(item.Data, ensure_ascii = False, indent = 4)}')
    msg_queue.task_done()