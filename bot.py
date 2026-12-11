import dataclasses
import uvicorn
import threading, queue
import json
import asyncio
import uuid
import datetime
from pathlib import Path
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from dotenv import dotenv_values
from typing import Iterable, Literal, ClassVar, Any
from contextlib import contextmanager

# 配置区
env: dict[str, str | None] = dotenv_values('.env')                  # 配置
ws_path: str = env.get('ws_path') or '/onebot/v11/ws'                       # 端口路径
api_path: str = env.get('api_path') or '/call_api'                          # 外部程序调用路径
host: str = env.get('host') or '127.0.0.1'                                  # 监听 IP
port: int = int(env.get('port') or 8080)                                  # 监听端口
test_group: int = int(env.get('test_group') or 0)                         # 测试群号
owner_id: int = int(env.get('owner_id') or 0)                             # 超级管理员
plg_cfg_path: Path = Path(env.get('plg_cfg_path') or './plugins.config')    # 插件配置文件路径
plg_run_path: Path = Path(env.get('plg_run_path') or './running')           # 插件运行路径
logs_path: Path = Path(env.get('logs_path') or './log.txt')                 # 输出日志文件路径

plg_cfg_path.parent.mkdir(parents = True, exist_ok = True)
plg_run_path.mkdir(parents = True, exist_ok = True)
logs_path.parent.mkdir(parents = True, exist_ok = True)

# 运行时确定
self_id: int = 0                                                                # bot qq 号
wes: WebSocket | None = None                                                    # 连接实例
loop: asyncio.AbstractEventLoop | None = None                                   # 实例协程 loop
pending: dict[str, asyncio.Future] = {}                                         # api 响应字典
log_lock = threading.Lock()                                           # 日志文件锁

# 类区
@dataclasses.dataclass
class Msg:
    """
    框架处理消息类:
        Type: info: 日志, warn: 警告, error: 错误, event: 事件, cmd: 命令
        Des: 描述
        Data: 携带数据
    """
    Type: Literal['info', 'warn', 'error', 'event', 'cmd']
    Des: str = ''
    Data: Any = None

@dataclasses.dataclass
class Cmd:
    """
    命令类:
        Type: op: 管理员, user: 普通用户, cmd: 控制台
        user_id: 发起人 id
        args: 命令参数
    """
    Type: Literal['op', 'user', 'cmd']
    User_id: int
    Args: list[str]
    Data: Any = None
    CONSOLE_USER_ID: ClassVar[int] = 0

class Matcher(dict):
    def __init__(self, _dict: dict):
        def format(_dict):
            if not isinstance(_dict, dict):
                return None
            def fmt_key_limit(_dict):
                if not isinstance(_dict, dict):
                    return {}
                return {
                    k: tuple(
                        x
                        for x in (v if isinstance(v, list) else (v,))
                    )
                    for k, v in _dict.items()
                }
            def fmt_plain_limit(_dict):
                if not isinstance(_dict, dict):
                    return None
                return {
                    'sub': tuple()
                        if not isinstance(_dict.get('sub'), list)
                        else tuple(x for x in _dict['sub'] if isinstance(x, str)),
                    'ful': tuple()
                        if not isinstance(_dict.get('ful'), list)
                        else tuple(x for x in _dict['ful'] if isinstance(x, str)),
                }
            return {
                'key_limit': fmt_key_limit(_dict.get('key_limit')),
                'plain_limit': fmt_plain_limit(_dict.get('plain_limit')),
            }
        super().__init__({
            post_type: format(_dict.get(post_type))
            for post_type in ('message', 'notice', 'request')
        })

class Event(dict):
    def __init__(self, _dict: dict):
        super().__init__(_dict)
        if 'message' in self:
            plain_message = [i for i in self['message'] if i['type'] == 'text']
            self['plaintext'] = ''.join(i['data']['text'] for i in plain_message)

def match(mat: Matcher, event: Event) -> bool:
    """
    检查事件是否匹配适配器
    """
    if not mat.get(event.get('post_type')):
        return False
    ls = mat[event['post_type']]
    key_limit: dict[str, tuple] = ls['key_limit']
    if any(event.get(k) not in v for k, v in key_limit.items()):
        return False
    plain_limit = ls['plain_limit']
    if not plain_limit:
        return True
    if 'plaintext' not in event:
        return False
    plain: str = event['plaintext']
    sub: tuple[str] = plain_limit['sub']
    ful: tuple[str] = plain_limit['ful']
    if plain in ful or any(i in plain for i in sub):
        return True
    return False

# 工具函数区
msg_queue: queue.Queue[Msg | None] = queue.Queue(1024)
def print_log(s: str, print_to_stdout: bool = False, print_to_log: bool = True):
    """日志输出"""
    if print_to_stdout:
        print(s)
    if print_to_log:
        with log_lock:
            with logs_path.open('a', encoding = 'utf-8') as f:
                f.write(s)
                f.write('\n')

def put_msg(msg: Msg | None = None):
    """消息入队"""
    log = []
    try:
        msg_queue.put_nowait(msg)
        if msg:
            log.append(f'[put_msg] <{msg.Type}> {msg.Des}:')
            try:
                if msg.Data:
                    log.append(json.dumps(msg.Data, ensure_ascii = False, indent = 4, default = dataclasses.asdict))
            except json.JSONDecodeError as e:
                log.append(f'json 解析失败 {e}')
        else:
            log.append('[put_msg] <None>')
        print_log('\n'.join(log))
    except queue.Full:
        if msg:
            log.append(f'[lost_msg] <{msg.Type}> {msg.Des}:')
            try:
                if msg.Data:
                    log.append(json.dumps(msg.Data, ensure_ascii = False, indent = 4, default = dataclasses.asdict))
            except json.JSONDecodeError as e:
                log.append(f'json 解析失败 {e}')
        else:
            log.append('[lost_msg] <None>')
        print_log('\n'.join(log), True)

@contextmanager
def get_msg():
    """消息出队"""
    msg = msg_queue.get()
    if msg:
        print_log(f'[get_msg] <{msg.Type}> {msg.Des}:')
        try:
            if msg.Data:
                print_log(json.dumps(msg.Data, ensure_ascii = False, indent = 4, default = dataclasses.asdict))
        except json.JSONDecodeError as e:
            print_log(f'json 解析失败 {e}', True)
    else:
        print_log('[get_msg] <None>')
    try:
        yield msg
    finally:
        msg_queue.task_done()

async def call_api(api_name: str, **data) -> dict:
    """发送 API 请求并等待响应。"""
    if wes is None:
        raise RuntimeError('WebSocket 未连接')
    echo = uuid.uuid4().hex
    payload = {
        'action': api_name,
        'params': data,
        'echo': echo
    }
    loop = asyncio.get_running_loop()
    fut = loop.create_future()
    pending[echo] = fut
    await wes.send_text(json.dumps(payload, ensure_ascii = False))
    print_log(f"[call_api] <{echo} 发送> {payload}", True)
    try:
        return await asyncio.wait_for(fut, timeout = 10)
    except asyncio.TimeoutError:
        raise TimeoutError(f"call_api 超时: {api_name}")
    finally:
        pending.pop(echo, None)

async def print_log_to_test_group(s: str):
    """打印日志到测试群"""
    if test_group:
        await call_api(
            'send_group_msg',
            group_id = test_group,
            message = [
                {
                    'type': 'text',
                    'data': {
                        'text': s
                    }
                }
            ]
        )

def run_sync(func, **data) -> dict:
    """从同步代码调用函数"""
    if loop is None:
        raise RuntimeError('事件循环尚未启动')
    fut = asyncio.run_coroutine_threadsafe(func(**data), loop)
    return fut.result(timeout = 15)

# 初始化
def start_server():
    """连接 bot 并收包"""
    app = FastAPI()
    @app.websocket(ws_path)
    async def websocket_endpoint(websocket: WebSocket):
        """
        连接 bot
        """
        await websocket.accept()
        global wes, loop
        wes = websocket
        loop = asyncio.get_running_loop()
        try:
            while True:
                raw = await websocket.receive_text()
                try:
                    data = json.loads(raw)
                except json.JSONDecodeError as e:
                    put_msg(Msg('warn', f'JSON 解析失败: {e}', {'raw': raw[:500]}))
                    continue
                echo = data.get('echo')
                if echo and echo in pending:
                    fut = pending[echo]
                    if not fut.done():
                        fut.set_result(data)
                        print_log(f"[call_api] <{echo} 接收> {data}", True)
                else:
                    put_msg(Msg('event', '收到事件', Event(data)))
        except WebSocketDisconnect:
            put_msg(Msg('error', '断开连接'))
        except Exception as e:
            put_msg(Msg('error', f'发生错误: {e}'))
        finally:
            wes = None
            for fut in pending.values():
                if not fut.done():
                    fut.set_exception(ConnectionError('WebSocket 已断开'))
            pending.clear()
    @app.post(api_path)
    async def http_call_api(body: dict):
        """
        外部程序通过 HTTP POST 调用 call_api。
        body 格式:
        {
            "api_name": "api_name",
            "data": {
                "arg1": "...",
                ...
            }
        }
        """
        print_log(f'[http_call_api] 收到 body: {body}', True)
        api_name = body.get('api_name')
        data = body.get('data') or {}
        if not isinstance(api_name, str) or not api_name:
            return JSONResponse({'status': 'failed', 'retcode': -1, 'message': 'api_name 必须是非空字符串'}, status_code = 400)
        if not isinstance(data, dict):
            return JSONResponse({'status': 'failed', 'retcode': -1, 'message': 'data 必须是字典'}, status_code = 400)
        if wes is None:
            return JSONResponse({'status': 'failed', 'retcode': -1, 'message': 'WebSocket 未连接'}, status_code = 503)
        try:
            res = await call_api(api_name, **data)
            return res
        except TimeoutError as e:
            return JSONResponse({'status': 'failed', 'retcode': -1, 'message': str(e)}, status_code = 504)
        except Exception as e:
            return JSONResponse({'status': 'failed', 'retcode': -1, 'message': str(e)}, status_code = 500)
    server = uvicorn.Server(uvicorn.Config(app, host = host, port = port))
    asyncio.run(server.serve())
threading.Thread(target = start_server, daemon = True).start()

def cmd_input():
    """监听控制台输入"""
    while True:
        try:
            line = input()
            if not line:
                continue
        except EOFError:
            break
        if line.startswith('!!'):
            line = line[2:]
        args = line.split()
        put_msg(Msg('cmd', '控制台命令', Cmd('cmd', Cmd.CONSOLE_USER_ID, args)))
threading.Thread(target = cmd_input, daemon = True).start()

# 命令处理
def _stop(msg: Msg):
    """结束 bot"""
    try:
        run_sync(print_log_to_test_group, s = '[status] bot 正在结束运行')
    except Exception as e:
        print_log(f'[_stop] 通知测试群失败: {e}', True)
    put_msg()

def _help(msg: Msg):
    """显示提示信息"""

cmd_funcs = {
    'op': {
        '': _help,
        'stop': _stop
    },
    'user': {},
    'cmd': {
        '': _help,
        'stop': _stop
    }
}

# 主线程
last_log_time = 0
while True:
    try:
        with get_msg() as msg:
            if msg is None or msg.Type == 'error':
                break
            if msg.Type == 'cmd':
                if not isinstance(msg.Data, Cmd):
                    continue
                if not msg.Data.Args:
                    msg.Data.Args.append('')
                funcs = cmd_funcs.get(msg.Data.Type)
                if not funcs:
                    continue
                handler = funcs.get(msg.Data.Args[0])
                if handler: # 管理端命令
                    try:
                        handler(msg)
                    except Exception as e:
                        put_msg(Msg('warn', f'命令 "{msg.Data.Args[0]}" 执行异常: {e}'))
                # 插件命令
                continue

            if msg.Type == 'event': # 事件分发
                if not isinstance(msg.Data, dict):
                    continue
                run_time = msg.Data.get('time')
                if not isinstance(run_time, int):
                    continue
                run_self_id = msg.Data.get('self_id')
                if not isinstance(run_self_id, int):
                    continue
                post_type = msg.Data.get('post_type')
                if not isinstance(post_type, str):
                    continue
                if self_id == 0:
                    self_id = run_self_id
                if post_type == 'meta_event':
                    if msg.Data.get('meta_event_type') == 'lifecycle' and msg.Data.get('sub_type') == 'enable':
                        last_log_time = run_time
                        run_sync(print_log_to_test_group, s = '[status] bot 准备就绪')
                    if msg.Data.get('meta_event_type') == 'heartbeat' and run_time - last_log_time > 1800:
                        last_log_time = run_time
                        run_sync(print_log_to_test_group, s = '[status] bot 正常运行')
                    continue

                continue

            log = f'[{msg.Type}] {msg.Des}:'
            try:
                log += json.dumps(msg.Data, ensure_ascii = False, indent = 4, default = dataclasses.asdict)
            except:
                log += '{}'
            run_sync(print_log_to_test_group, s = log)
    except Exception as e:
        print_log(f'[warn] 未知错误: {e}', True)