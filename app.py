#!/usr/bin/env python3
"""
文件备份系统 (前后端分离，Vue+Element UI)
- 登录保护
- 单次同步（增量/全量）
- Excel 批量同步
- 定时任务管理
- 主机纳管
- 日志查看
本地依赖：flask, paramiko, openpyxl
远程依赖：仅需 SSH 和基础命令（find, tar, mkdir, rm, sh）
"""

import os, sys, time, subprocess, tempfile, shutil, threading, json, uuid, stat, socket, functools
from datetime import datetime
from flask import Flask, request, jsonify, send_file, g, make_response
import paramiko

# ---------- 配置 ----------
HOSTS_FILE = "hosts.json"
UPLOAD_FOLDER = "uploads"
LOG_FILE = "web_backup.log"
MAX_LOG_LINES = 500
MTIME_TOLERANCE = 5   # 文件时间戳容忍度（秒）

# 预设登录账号
USERS = {
    "admin": "admin123"
}

# ---------- 全局日志 ----------
log_messages = []
def log_message(msg):
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] {msg}"
    print(line)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(line + "\n")
    log_messages.append(line)
    if len(log_messages) > MAX_LOG_LINES:
        log_messages.pop(0)

# ---------- 主机凭据管理 ----------
def load_hosts():
    if not os.path.exists(HOSTS_FILE): return {}
    with open(HOSTS_FILE) as f: data = json.load(f)
    os.chmod(HOSTS_FILE, stat.S_IRUSR | stat.S_IWUSR)
    return data

def save_hosts(h):
    with open(HOSTS_FILE, "w") as f: json.dump(h, f, indent=2)
    os.chmod(HOSTS_FILE, stat.S_IRUSR | stat.S_IWUSR)

hosts_db = load_hosts()

def get_host_info(host_str):
    if host_str in hosts_db: return hosts_db[host_str]
    for k, v in hosts_db.items():
        if v.get("host") == host_str: return v
    return None

# ---------- SSH 连接池 ----------
ssh_conn = {}
lock = threading.Lock()

def get_ssh_client(host, pwd=None):
    with lock:
        if host in ssh_conn:
            c = ssh_conn[host]
            try:
                if c.get_transport() and c.get_transport().is_active(): return c
            except: pass
            del ssh_conn[host]
    if not pwd:
        info = get_host_info(host)
        if not info: raise Exception(f"主机 {host} 未纳管")
        pwd = info["password"]
    c = paramiko.SSHClient()
    c.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    user, hostname = host.split("@") if "@" in host else ("root", host)
    c.connect(hostname, username=user, password=pwd, timeout=10, allow_agent=False, look_for_keys=False)
    log_message(f"已连接 {host}")
    with lock: ssh_conn[host] = c
    return c

def ssh_exec(host, cmd, pwd=None):
    c = get_ssh_client(host, pwd)
    _, sout, serr = c.exec_command(cmd, timeout=30)
    out = sout.read().decode('utf-8', errors='replace')
    err = serr.read().decode('utf-8', errors='replace')
    rc = sout.channel.recv_exit_status()
    return out, err, rc

def ssh_exec_pipe(host, cmd, input_data=None, pwd=None):
    c = get_ssh_client(host, pwd)
    t = c.get_transport()
    if not t or not t.is_active(): raise Exception("Transport dead")
    sess = t.open_session()
    sess.exec_command(cmd)
    if input_data:
        sess.sendall(input_data)
        sess.shutdown_write()
    out, err = b'', b''
    while not sess.exit_status_ready():
        if sess.recv_ready(): out += sess.recv(4096)
        if sess.recv_stderr_ready(): err += sess.recv_stderr(4096)
    while sess.recv_ready(): out += sess.recv(4096)
    while sess.recv_stderr_ready(): err += sess.recv_stderr(4096)
    rc = sess.recv_exit_status()
    sess.close()
    return out.decode('utf-8', errors='replace'), err.decode('utf-8', errors='replace'), rc

# ---------- 文件列表获取 ----------
def get_file_list(info):
    if info['type'] == 'local':
        m = {}
        p = info['path']
        if not os.path.isdir(p): return m
        for r, ds, fs in os.walk(p):
            for f in fs:
                fp = os.path.join(r, f)
                rel = os.path.relpath(fp, p)
                try:
                    st = os.stat(fp)
                    m[rel] = (st.st_size, int(st.st_mtime))
                except: pass
        return m
    else:
        host = info['host']
        rp = info['path']
        cmd = f'cd {rp} 2>/dev/null && find . -type f -printf "%p\\t%s\\t%T@\\n" 2>/dev/null || true'
        out, err, rc = ssh_exec(host, cmd)
        if rc not in (0,1): return None
        m = {}
        for line in out.strip().split('\n'):
            if not line: continue
            parts = line.split('\t')
            if len(parts) != 3: continue
            rel, sz, mt = parts
            rel = rel.lstrip('./')
            try: m[rel] = (int(sz), int(float(mt)))
            except: pass
        return m

def parse_path(s):
    if ':' in s and not os.path.isabs(s.split(':')[0]):
        host, path = s.split(':', 1)
        if host in ('localhost','127.0.0.1'): return {'type':'local','path':path}
        try:
            if host in socket.gethostbyname_ex(socket.gethostname())[2]:
                return {'type':'local','path':path}
        except: pass
        return {'type':'remote','host':host,'path':path}
    return {'type':'local','path':s}

# ---------- 备份核心 ----------
def incremental_transfer(src, dst):
    log_message(f"增量同步: {src} -> {dst}")
    sf = get_file_list(src)
    if sf is None: return False
    df = get_file_list(dst)
    if df is None:
        log_message("目标文件列表获取失败，回退全量")
        return full_transfer(src, dst)

    changed, deleted = [], []
    for r, (sz, mt) in sf.items():
        if r not in df: changed.append(r)
        else:
            rsz, rmt = df[r]
            if sz != rsz: changed.append(r)
            elif abs(mt - rmt) > MTIME_TOLERANCE: changed.append(r)
    for r in df:
        if r not in sf: deleted.append(r)

    log_message(f"变化:{len(changed)} 删除:{len(deleted)}")

    if dst['type'] == 'local': os.makedirs(dst['path'], exist_ok=True)
    else: ssh_exec(dst['host'], f'mkdir -p {dst["path"]}')

    if changed:
        ok = False
        try:
            if src['type'] == 'local' and dst['type'] == 'local':
                fd, fname = tempfile.mkstemp(suffix='.txt')
                with os.fdopen(fd,'w') as f: f.write("\n".join(changed)+"\n")
                if shutil.which('rsync'):
                    ret = subprocess.run(['rsync','-avz','--delete','--files-from='+fname, src['path'], dst['path']]).returncode
                    ok = (ret == 0)
                else:
                    ret = os.system(f"tar -C {src['path']} -czf - -T {fname} | tar -C {dst['path']} -xzf -")
                    ok = (ret == 0)
                os.unlink(fname)
            elif src['type'] == 'local' and dst['type'] == 'remote':
                fd, fname = tempfile.mkstemp(suffix='.txt')
                with os.fdopen(fd,'w') as f: f.write("\n".join(changed)+"\n")
                tar = subprocess.Popen(["tar","-C",src['path'],"-czf","-","-T",fname], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
                data, err = tar.communicate()
                os.unlink(fname)
                if tar.returncode != 0:
                    log_message(f"本地打包失败: {err.decode()}")
                    return False
                _, e, rc = ssh_exec_pipe(dst['host'], f"tar -C {dst['path']} -xzf -", input_data=data)
                ok = (rc == 0)
                if not ok: log_message(f"远程解压失败: {e}")
            elif src['type'] == 'remote' and dst['type'] == 'local':
                sftp = None
                try:
                    client = get_ssh_client(src['host'])
                    sftp = client.open_sftp()
                    for rel in changed:
                        remote_file = (src['path'] + '/' + rel).replace('\\', '/')
                        local_file = os.path.join(dst['path'], rel)
                        os.makedirs(os.path.dirname(local_file), exist_ok=True)
                        sftp.get(remote_file, local_file)
                        if rel in sf:
                            remote_mtime = sf[rel][1]
                            os.utime(local_file, (remote_mtime, remote_mtime))
                    ok = True
                except Exception as e:
                    log_message(f"SFTP 失败: {e}")
                    ok = False
                finally:
                    if sftp: sftp.close()
            elif src['type'] == 'remote' and dst['type'] == 'remote':
                out, err, rc = ssh_exec_pipe(src['host'], f"tar -C {src['path']} -czf - -T - 2>/dev/null",
                                             input_data="\n".join(changed).encode())
                if rc != 0: log_message(f"源打包失败: {err}"); return False
                _, e, rc = ssh_exec_pipe(dst['host'], f"tar -C {dst['path']} -xzf -", input_data=out.encode())
                ok = (rc == 0)
                if not ok: log_message(f"目标解压失败: {e}")
        except Exception as e:
            log_message(f"传输异常: {e}")
            return False
        if ok: log_message("变化文件已传输")
        else: log_message("传输失败"); return False

    if deleted:
        if dst['type'] == 'local':
            for r in deleted:
                fp = os.path.join(dst['path'], r)
                if os.path.exists(fp): os.remove(fp)
        else:
            for i in range(0, len(deleted), 50):
                chunk = deleted[i:i+50]
                sc = "\n".join(chunk)
                ssh_exec(dst['host'], f"cd {dst['path']} && echo '{sc}' | xargs rm -f")
    log_message("增量同步完成")
    return True

def full_transfer(src, dst):
    log_message(f"全量同步: {src} -> {dst}")
    if src['type'] == 'local' and dst['type'] == 'local':
        if shutil.which('rsync'):
            subprocess.run(['rsync','-avz','--delete',src['path'],dst['path']])
            return True
        os.system(f"cp -a {src['path']}/. {dst['path']}")
        return True
    elif src['type'] == 'local' and dst['type'] == 'remote':
        p = subprocess.Popen(["tar","-C",src['path'],"-czf","-","."], stdout=subprocess.PIPE)
        data, _ = p.communicate()
        if p.returncode != 0: return False
        _, _, rc = ssh_exec_pipe(dst['host'], f"mkdir -p {dst['path']} && tar -C {dst['path']} -xzf -", input_data=data)
        return rc == 0
    elif src['type'] == 'remote' and dst['type'] == 'local':
        sftp = None
        try:
            client = get_ssh_client(src['host'])
            sftp = client.open_sftp()
            remote_files = get_file_list(src)
            def download_dir(remote_dir, local_dir, prefix=''):
                os.makedirs(local_dir, exist_ok=True)
                for entry in sftp.listdir_attr(remote_dir):
                    rpath = remote_dir + "/" + entry.filename
                    lpath = os.path.join(local_dir, entry.filename)
                    rel = (prefix + entry.filename) if prefix else entry.filename
                    if stat.S_ISDIR(entry.st_mode):
                        download_dir(rpath, lpath, rel + '/')
                    else:
                        sftp.get(rpath, lpath)
                        if remote_files and rel in remote_files:
                            os.utime(lpath, (remote_files[rel][1], remote_files[rel][1]))
            download_dir(src['path'], dst['path'])
            return True
        except Exception as e:
            log_message(f"SFTP 全量下载失败: {e}")
            return False
        finally:
            if sftp: sftp.close()
    elif src['type'] == 'remote' and dst['type'] == 'remote':
        out, _, rc = ssh_exec_pipe(src['host'], f"tar -C {src['path']} -czf - . 2>/dev/null")
        if rc != 0: return False
        _, _, rc = ssh_exec_pipe(dst['host'], f"mkdir -p {dst['path']} && tar -C {dst['path']} -xzf -", input_data=out.encode())
        return rc == 0
    return False

# ---------- 定时任务 ----------
class Scheduler:
    def __init__(self):
        self.tasks = {}
        self.lock = threading.Lock()
    def add(self, tid, fn, sec, cfg={}):
        ev = threading.Event()
        def r():
            while not ev.is_set():
                try: fn()
                except Exception as e: log_message(f"任务错误: {e}")
                ev.wait(sec)
        t = threading.Thread(target=r, daemon=True)
        with self.lock: self.tasks[tid] = {'thread':t, 'stop':ev, 'config':cfg}
        t.start()
    def stop(self, tid):
        with self.lock:
            if tid in self.tasks:
                self.tasks[tid]['stop'].set()
                del self.tasks[tid]
                return True
        return False
    def list(self):
        with self.lock:
            return {k:{'config':v['config']} for k,v in self.tasks.items()}
scheduler = Scheduler()

# ---------- Flask 应用 ----------
app = Flask(__name__, static_folder=None)
app.secret_key = 'change-me'
os.makedirs(UPLOAD_FOLDER, exist_ok=True)

# ---------- 简易 Token 认证 ----------
tokens = {}  # {token: username}

def get_token():
    """从 Header 或 query string 获取 token"""
    # Header
    auth = request.headers.get('Authorization', '').replace('Bearer ', '')
    if auth and auth in tokens:
        return auth
    # Query string
    token = request.args.get('token')
    if token and token in tokens:
        return token
    return None

def login_required(f):
    @functools.wraps(f)
    def decorated(*args, **kwargs):
        token = get_token()
        if not token:
            return jsonify({'error': '未登录或 token 无效'}), 401
        g.user = tokens[token]
        return f(*args, **kwargs)
    return decorated

# ---------- 前端页面 (单页 Vue) ----------
@app.route('/')
def index():
    return render_frontend()

# 捕获所有非 API 路径，返回首页（支持前端路由）
@app.errorhandler(404)
def page_not_found(e):
    if request.path.startswith('/api'):
        return jsonify({'error': '接口不存在'}), 404
    return render_frontend()

def render_frontend():
    return '''
<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>文件备份系统</title>
    <link rel="stylesheet" href="https://unpkg.com/element-ui/lib/theme-chalk/index.css">
    <style>
        body { margin: 0; }
        .login-container { display: flex; justify-content: center; align-items: center; height: 100vh; background: #f5f5f5; }
        .main-container { padding: 20px; }
    </style>
</head>
<body>
<div id="app">
    <!-- 登录界面 -->
    <div v-if="!loggedIn" class="login-container">
        <el-card style="width: 400px;">
            <h2 style="text-align: center;">文件备份系统</h2>
            <el-form :model="loginForm" status-icon ref="loginForm" label-width="60px">
                <el-form-item label="用户名" prop="username">
                    <el-input v-model="loginForm.username" placeholder="请输入用户名"></el-input>
                </el-form-item>
                <el-form-item label="密码" prop="password">
                    <el-input type="password" v-model="loginForm.password" placeholder="请输入密码" @keyup.enter="login"></el-input>
                </el-form-item>
                <el-form-item>
                    <el-button type="primary" @click="login" style="width:100%;">登录</el-button>
                </el-form-item>
            </el-form>
        </el-card>
    </div>

    <!-- 主界面 -->
    <div v-else class="main-container">
        <el-container>
            <el-header style="background:#409EFF; color:white; display:flex; align-items:center; justify-content:space-between;">
                <h3 style="margin:0;">文件备份系统</h3>
                <el-button type="danger" size="small" @click="logout">退出登录</el-button>
            </el-header>
            <el-main>
                <el-tabs v-model="activeTab" type="border-card">
                    <!-- 单次同步 -->
                    <el-tab-pane label="单次同步" name="single">
                        <el-form :model="syncForm" label-width="100px">
                            <el-form-item label="源路径">
                                <el-input v-model="syncForm.src" placeholder="本地路径 或 user@host:path"></el-input>
                            </el-form-item>
                            <el-form-item label="目标路径">
                                <el-input v-model="syncForm.dst" placeholder="本地路径 或 user@host:path"></el-input>
                            </el-form-item>
                            <el-form-item label="同步模式">
                                <el-radio-group v-model="syncForm.mode">
                                    <el-radio label="incremental">增量</el-radio>
                                    <el-radio label="full">全量</el-radio>
                                </el-radio-group>
                            </el-form-item>
                            <el-form-item>
                                <el-button type="primary" @click="runSync">执行同步</el-button>
                            </el-form-item>
                        </el-form>
                    </el-tab-pane>

                    <!-- 批量同步 -->
                    <el-tab-pane label="批量同步" name="batch">
                        <el-upload
                            :action="uploadUrl"
                            :headers="uploadHeaders"
                            :on-success="onUploadSuccess"
                            :on-error="onUploadError"
                            accept=".xlsx"
                            :limit="1"
                            :file-list="fileList">
                            <el-button type="success">上传 Excel 并执行</el-button>
                        </el-upload>
                        <el-button @click="downloadTemplate" style="margin-top:10px;">下载模板</el-button>
                    </el-tab-pane>

                    <!-- 定时任务 -->
                    <el-tab-pane label="定时任务" name="schedule">
                        <el-form :model="schedForm" label-width="100px">
                            <el-form-item label="源路径">
                                <el-input v-model="schedForm.src" placeholder="本地或远程路径"></el-input>
                            </el-form-item>
                            <el-form-item label="目标路径">
                                <el-input v-model="schedForm.dst" placeholder="本地或远程路径"></el-input>
                            </el-form-item>
                            <el-form-item label="间隔(分钟)">
                                <el-input-number v-model="schedForm.interval" :min="1"></el-input-number>
                            </el-form-item>
                            <el-form-item label="模式">
                                <el-radio-group v-model="schedForm.mode">
                                    <el-radio label="incremental">增量</el-radio>
                                    <el-radio label="full">全量</el-radio>
                                </el-radio-group>
                            </el-form-item>
                            <el-form-item>
                                <el-button type="primary" @click="createSchedule">创建定时任务</el-button>
                            </el-form-item>
                        </el-form>
                        <el-table :data="scheduleList" style="width:100%; margin-top:20px;">
                            <el-table-column prop="id" label="ID" width="100"></el-table-column>
                            <el-table-column prop="src" label="源"></el-table-column>
                            <el-table-column prop="dst" label="目标"></el-table-column>
                            <el-table-column prop="interval" label="间隔(分)"></el-table-column>
                            <el-table-column prop="mode" label="模式"></el-table-column>
                            <el-table-column label="操作">
                                <template slot-scope="scope">
                                    <el-button type="danger" size="small" @click="stopSchedule(scope.row.id)">停止</el-button>
                                </template>
                            </el-table-column>
                        </el-table>
                    </el-tab-pane>

                    <!-- 日志 -->
                    <el-tab-pane label="日志" name="logs">
                        <el-input type="textarea" :rows="20" v-model="logs" readonly></el-input>
                        <el-button @click="fetchLogs" style="margin-top:10px;">刷新</el-button>
                    </el-tab-pane>

                    <!-- 主机管理 -->
                    <el-tab-pane label="主机管理" name="hosts">
                        <el-form :model="hostForm" label-width="100px">
                            <el-form-item label="主机地址">
                                <el-input v-model="hostForm.host" placeholder="如 root@192.168.1.100"></el-input>
                            </el-form-item>
                            <el-form-item label="SSH密码">
                                <el-input type="password" v-model="hostForm.password" placeholder="密码"></el-input>
                            </el-form-item>
                            <el-form-item>
                                <el-button type="primary" @click="addHost">添加主机</el-button>
                            </el-form-item>
                        </el-form>
                        <el-table :data="hostList" style="width:100%; margin-top:20px;">
                            <el-table-column prop="host" label="主机"></el-table-column>
                            <el-table-column label="操作">
                                <template slot-scope="scope">
                                    <el-button type="danger" size="small" @click="deleteHost(scope.row.host)">删除</el-button>
                                </template>
                            </el-table-column>
                        </el-table>
                    </el-tab-pane>
                </el-tabs>
            </el-main>
        </el-container>
    </div>
</div>

<script src="https://unpkg.com/vue@2/dist/vue.js"></script>
<script src="https://unpkg.com/element-ui/lib/index.js"></script>
<script src="https://unpkg.com/axios/dist/axios.min.js"></script>
<script>
    new Vue({
        el: '#app',
        data: {
            loggedIn: false,
            token: '',
            activeTab: 'single',
            loginForm: { username: 'admin', password: '' },
            syncForm: { src: '', dst: '', mode: 'incremental' },
            schedForm: { src: '', dst: '', interval: 60, mode: 'incremental' },
            hostForm: { host: '', password: '' },
            scheduleList: [],
            hostList: [],
            logs: '',
            fileList: [],
            uploadUrl: '/api/batch/upload',
        },
        computed: {
            uploadHeaders() {
                return { Authorization: 'Bearer ' + this.token };
            }
        },
        methods: {
            async login() {
                try {
                    const res = await axios.post('/api/login', this.loginForm);
                    this.token = res.data.token;
                    this.loggedIn = true;
                    this.loadHosts();
                    this.loadSchedules();
                    this.fetchLogs();
                } catch (e) {
                    this.$message.error('登录失败');
                }
            },
            logout() {
                this.loggedIn = false;
                this.token = '';
            },
            async runSync() {
                try {
                    await axios.post('/api/sync', this.syncForm, { headers: { Authorization: 'Bearer ' + this.token } });
                    this.$message.success('同步任务已执行');
                } catch (e) {
                    this.$message.error('执行失败');
                }
            },
            async downloadTemplate() {
                window.open('/api/template?token=' + this.token);
            },
            onUploadSuccess(res) {
                this.$message.success(res.message || '批量任务完成');
                this.fileList = [];
            },
            onUploadError(err) {
                this.$message.error('上传失败');
            },
            async createSchedule() {
                try {
                    await axios.post('/api/schedule', this.schedForm, { headers: { Authorization: 'Bearer ' + this.token } });
                    this.$message.success('定时任务已创建');
                    this.loadSchedules();
                } catch (e) {
                    this.$message.error('创建失败');
                }
            },
            async loadSchedules() {
                try {
                    const res = await axios.get('/api/schedule', { headers: { Authorization: 'Bearer ' + this.token } });
                    this.scheduleList = Object.entries(res.data).map(([id, cfg]) => ({ id, ...cfg }));
                } catch (e) {}
            },
            async stopSchedule(id) {
                try {
                    await axios.delete('/api/schedule/' + id, { headers: { Authorization: 'Bearer ' + this.token } });
                    this.$message.success('已停止');
                    this.loadSchedules();
                } catch (e) {
                    this.$message.error('操作失败');
                }
            },
            async addHost() {
                try {
                    await axios.post('/api/hosts', this.hostForm, { headers: { Authorization: 'Bearer ' + this.token } });
                    this.$message.success('主机已添加');
                    this.hostForm = { host: '', password: '' };
                    this.loadHosts();
                } catch (e) {
                    this.$message.error('添加失败');
                }
            },
            async loadHosts() {
                try {
                    const res = await axios.get('/api/hosts', { headers: { Authorization: 'Bearer ' + this.token } });
                    this.hostList = Object.entries(res.data).map(([id, info]) => ({ host: id, ...info }));
                } catch (e) {}
            },
            async deleteHost(host) {
                try {
                    await axios.delete('/api/hosts/' + host, { headers: { Authorization: 'Bearer ' + this.token } });
                    this.$message.success('已删除');
                    this.loadHosts();
                } catch (e) {
                    this.$message.error('删除失败');
                }
            },
            async fetchLogs() {
                try {
                    const res = await axios.get('/api/logs', { headers: { Authorization: 'Bearer ' + this.token } });
                    this.logs = res.data;
                } catch (e) {}
            }
        }
    });
</script>
</body>
</html>
'''

# ---------- API 路由 ----------
@app.route('/api/login', methods=['POST'])
def api_login():
    data = request.get_json()
    username = data.get('username')
    password = data.get('password')
    if username in USERS and USERS[username] == password:
        token = str(uuid.uuid4())
        tokens[token] = username
        return jsonify({'token': token})
    return jsonify({'error': '用户名或密码错误'}), 401

@app.route('/api/sync', methods=['POST'])
@login_required
def api_sync():
    data = request.get_json()
    src = data['src'].strip()
    dst = data['dst'].strip()
    mode = data.get('mode', 'incremental')
    si = parse_path(src)
    di = parse_path(dst)
    try:
        if mode == 'incremental':
            ok = incremental_transfer(si, di)
        else:
            ok = full_transfer(si, di)
    except Exception as e:
        log_message(f"同步错误: {e}")
        return jsonify({'error': str(e)}), 500
    return jsonify({'success': ok})

@app.route('/api/batch/upload', methods=['POST'])
@login_required
def api_batch_upload():
    file = request.files.get('file')
    if not file:
        return jsonify({'error': '未选择文件'}), 400
    path = os.path.join(UPLOAD_FOLDER, file.filename)
    file.save(path)
    try:
        from openpyxl import load_workbook
        wb = load_workbook(path, data_only=True)
        ws = wb.active
        rows = list(ws.iter_rows(min_row=2, values_only=True))
        succ, fail = 0, 0
        for row in rows:
            vals = [str(v).strip() if v else '' for v in row]
            if len(vals) < 4 or not vals[1] or not vals[3]: continue
            src = vals[1]; dst_ip = vals[2]; dst_p = vals[3]
            dst = f"{dst_ip}:{dst_p}" if dst_ip else dst_p
            try:
                if incremental_transfer(parse_path(src), parse_path(dst)): succ += 1
                else: fail += 1
            except: fail += 1
        return jsonify({'message': f'完成: 成功{succ} 失败{fail}'})
    except Exception as e:
        log_message(f"Excel错误: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/template')
@login_required
def api_template():
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Font
    except:
        return "需要openpyxl", 500
    wb = Workbook(); ws = wb.active; ws.title="任务"
    for i, h in enumerate(["源IP","源路径","目标IP","目标路径","rsync","备注"],1):
        ws.cell(1,i,h).font = Font(bold=True)
    for r, row in enumerate([["", "/data", "", "/backup", "", "本地"],["", "/data", "root@192.168.1.100", "/backup/remote", "", "远程"]],2):
        for c, v in enumerate(row,1): ws.cell(r,c,v)
    for col in ['A','B','C','D','E','F']: ws.column_dimensions[col].width = 20
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix='.xlsx'); wb.save(tmp.name)
    return send_file(tmp.name, as_attachment=True, download_name='sync_template.xlsx')

@app.route('/api/schedule', methods=['GET', 'POST'])
@login_required
def api_schedule_list():
    if request.method == 'GET':
        tasks = scheduler.list()
        return jsonify(tasks)
    elif request.method == 'POST':
        data = request.get_json()
        src = data['src'].strip()
        dst = data['dst'].strip()
        interval = int(data['interval'])
        mode = data.get('mode', 'incremental')
        def job():
            si = parse_path(src); di = parse_path(dst)
            if mode == 'incremental': incremental_transfer(si, di)
            else: full_transfer(si, di)
        tid = str(uuid.uuid4())
        scheduler.add(tid, job, interval*60, {'src':src,'dst':dst,'interval':interval,'mode':mode})
        return jsonify({'id': tid})

@app.route('/api/schedule/<task_id>', methods=['DELETE'])
@login_required
def api_schedule_delete(task_id):
    if scheduler.stop(task_id):
        return jsonify({'success': True})
    return jsonify({'error': '任务不存在'}), 404

@app.route('/api/hosts', methods=['GET', 'POST'])
@login_required
def api_hosts_list():
    if request.method == 'GET':
        return jsonify(hosts_db)
    elif request.method == 'POST':
        data = request.get_json()
        host = data['host'].strip()
        password = data['password'].strip()
        if not host or not password:
            return jsonify({'error': '参数不全'}), 400
        hosts_db[host] = {"host": host, "password": password}
        save_hosts(hosts_db)
        return jsonify({'success': True})

@app.route('/api/hosts/<host_id>', methods=['DELETE'])
@login_required
def api_hosts_delete(host_id):
    if host_id in hosts_db:
        del hosts_db[host_id]
        save_hosts(hosts_db)
        return jsonify({'success': True})
    return jsonify({'error': '主机不存在'}), 404

@app.route('/api/logs')
@login_required
def api_logs():
    return jsonify('\n'.join(log_messages[-200:]))

if __name__ == '__main__':
    hosts_db = load_hosts()
    app.run(host='0.0.0.0', port=5000, debug=False)
