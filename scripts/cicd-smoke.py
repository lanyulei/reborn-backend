#!/usr/bin/env python3
"""持续交付端到端冒烟：真实 GitLab + core + engine + docker 执行节点 + 本地镜像仓库 + k8s 集群。

只用标准库。所有凭据从环境变量读取，脚本不含任何明文密钥。各阶段幂等：已存在的对象按名称复用。

  CORE_URL        core 地址，缺省 http://127.0.0.1:8010
  ADMIN_USER / ADMIN_PASSWORD   平台管理员
  GITLAB_URL      GitLab 地址（core 与执行节点都能访问），如 http://localhost:9999
  GITLAB_TOKEN    具有 api / write_repository 权限的个人访问令牌
  GITLAB_PROJECT  仓库路径，缺省 root/reborn-smoke（不存在则创建并提交示例 Go 服务）
  CLUSTER_ID      k8s 域已登记的集群 ID（部署目标）
  NAMESPACE       部署命名空间，缺省 reborn-smoke（须已存在，且有名为 reborn-smoke 的 Deployment，容器名 app）
  REGISTRY        镜像仓库地址（docker 守护进程可推送、集群可拉取），如 127.0.0.1:5000；留空则不推送、不发布
  RUNNER_TOKEN_FILE  登记执行节点后把接入令牌写到这个文件（缺省 /tmp/reborn-runner.token），由你启动节点进程

用法：python3 scripts/cicd-smoke.py setup|run|release|all
  setup    建项目 / 环境 / 代码源 / 镜像仓库 / 执行节点 / 应用（Go 模板），等待首个运行结束
  run      手动运行主流水线并等待（第二次运行应命中依赖缓存）
  release  把最新版本发布到 dev，再回滚到上一次发布
  all      依次执行以上三步
"""
import json, os, sys, time, uuid, urllib.request, urllib.error

CORE = os.environ.get('CORE_URL', 'http://127.0.0.1:8010').rstrip('/')
GITLAB = os.environ.get('GITLAB_URL', '').rstrip('/')
GITLAB_TOKEN = os.environ.get('GITLAB_TOKEN', '')
PROJECT_PATH = os.environ.get('GITLAB_PROJECT', 'root/reborn-smoke')
CLUSTER = os.environ.get('CLUSTER_ID', '')
NAMESPACE = os.environ.get('NAMESPACE', 'reborn-smoke')
REGISTRY = os.environ.get('REGISTRY', '')
TOKEN_FILE = os.environ.get('RUNNER_TOKEN_FILE', '/tmp/reborn-runner.token')
STATE = os.environ.get('SMOKE_STATE', '/tmp/reborn-smoke-state.json')


def http(method, url, data=None, headers=None, timeout=120):
    h = {'Content-Type': 'application/json'}
    h.update(headers or {})
    req = urllib.request.Request(url, data=json.dumps(data).encode() if data is not None else None, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read() or b'null')
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:500]


class Core:
    def __init__(self):
        st, d = http('POST', CORE + '/api/v1/login', {'username': os.environ.get('ADMIN_USER', 'admin'), 'password': os.environ['ADMIN_PASSWORD']})
        if st != 200:
            sys.exit(f'login failed: {st} {d}')
        self.h = {'Authorization': 'Bearer ' + d['accessToken']}

    def call(self, method, path, data=None):
        return http(method, CORE + path, data, self.h)

    def must(self, method, path, data=None):
        st, d = self.call(method, path, data)
        if st != 200:
            sys.exit(f'{method} {path} -> {st} {d}')
        return d


def gl(method, path, data=None):
    return http(method, GITLAB + '/api/v4' + path, data, {'PRIVATE-TOKEN': GITLAB_TOKEN})


def load_state():
    try:
        return json.load(open(STATE))
    except FileNotFoundError:
        return {}


def save_state(s):
    json.dump(s, open(STATE, 'w'), indent=1)


SAMPLE = {
    'go.mod': 'module example.com/smoke\n\ngo 1.23\n',
    'main.go': 'package main\n\nimport (\n\t"fmt"\n\t"net/http"\n)\n\nfunc greet() string { return "hello from reborn smoke" }\n\nfunc main() {\n\thttp.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, greet()) })\n\t_ = http.ListenAndServe(":8080", nil)\n}\n',
    'main_test.go': 'package main\n\nimport "testing"\n\nfunc TestGreet(t *testing.T) {\n\tif greet() == "" {\n\t\tt.Fatal("empty")\n\t}\n}\n',
    'Dockerfile': 'FROM golang:1.25 AS build\nWORKDIR /src\nCOPY . .\nRUN CGO_ENABLED=0 go build -o /out/app .\n\nFROM alpine:3.20\nCOPY --from=build /out/app /app\nEXPOSE 8080\nENTRYPOINT ["/app"]\n',
}


def ensure_repo():
    st, projects = gl('GET', f'/projects?search={PROJECT_PATH.split("/")[-1]}&membership=true')
    for p in projects if st == 200 else []:
        if p['path_with_namespace'] == PROJECT_PATH:
            return p['id']
    st, p = gl('POST', '/projects', {'name': PROJECT_PATH.split('/')[-1], 'path': PROJECT_PATH.split('/')[-1], 'initialize_with_readme': True, 'default_branch': 'main', 'visibility': 'private'})
    if st != 201:
        sys.exit(f'create gitlab project: {st} {p}')
    actions = [{'action': 'create', 'file_path': k, 'content': v} for k, v in SAMPLE.items()]
    st, c = gl('POST', f'/projects/{p["id"]}/repository/commits', {'branch': 'main', 'commit_message': 'feat: smoke app', 'actions': actions})
    if st != 201:
        sys.exit(f'commit sample: {st} {c}')
    return p['id']


def wait_run(core, run_id, budget=600):
    start = time.time()
    last = None
    while True:
        d = core.must('GET', f'/api/v1/cicd/run/{run_id}')
        run, jobs = d['run'], d.get('jobs', [])
        snap = (run['status'], [(j['name'], j['status']) for j in jobs])
        if snap != last:
            print(f'  run #{run.get("number")} status={snap[0]} jobs={snap[1]}')
            last = snap
        if run['status'] >= 4:
            return run, jobs
        if time.time() - start > budget:
            sys.exit('run did not finish in time')
        time.sleep(3)


def job_log(core, run_id, job):
    st, l = core.call('GET', f'/api/v1/cicd/run/{run_id}/job/{job["id"]}/log?download=true')
    return ''.join(c.get('content', '') for c in (l.get('chunks') or [])) if st == 200 else ''


def setup(core, s):
    if not (GITLAB and GITLAB_TOKEN and CLUSTER):
        sys.exit('GITLAB_URL / GITLAB_TOKEN / CLUSTER_ID are required for setup')
    ensure_repo()
    st, d = core.call('POST', '/api/v1/cicd/project', {'spec': {'name': 'Smoke', 'code': 'smoke', 'description': 'e2e smoke', 'cacheQuotaMib': 1024}})
    if st == 200:
        s['project'] = d['project']['id']
    else:
        l = core.must('GET', '/api/v1/cicd/project?keyword=smoke&page=1&pageSize=5')
        s['project'] = [p for p in l['items'] if p['spec']['code'] == 'smoke'][0]['id']
    st, d = core.call('POST', f"/api/v1/cicd/project/{s['project']}/environment", {'spec': {'name': 'dev', 'class': 'dev', 'position': 1, 'targets': [{'kind': 'k8s', 'clusterId': CLUSTER, 'namespace': NAMESPACE}]}})
    s['env'] = d['environment']['id'] if st == 200 else core.must('GET', f"/api/v1/cicd/project/{s['project']}/environment")['items'][0]['id']
    st, d = core.call('POST', '/api/v1/cicd/scm', {'spec': {'name': 'smoke-gitlab', 'kind': 1, 'baseUrl': GITLAB, 'token': GITLAB_TOKEN, 'webhookSecret': uuid.uuid4().hex, 'enabled': True}})
    if st == 200:
        s['scm'] = d['source']['id']
    else:
        s['scm'] = [x for x in core.must('GET', '/api/v1/cicd/scm')['items'] if x['spec']['name'] == 'smoke-gitlab'][0]['id']
    print('scm test:', core.must('POST', f"/api/v1/cicd/scm/{s['scm']}:test", {}))
    if REGISTRY:
        st, d = core.call('POST', '/api/v1/cicd/registry', {'spec': {'name': 'smoke-registry', 'kind': 1, 'server': REGISTRY, 'prefix': '', 'insecure': True, 'enabled': True}})
        s['registry'] = d['registry']['id'] if st == 200 else [x for x in core.must('GET', '/api/v1/cicd/registry')['items'] if x['spec']['name'] == 'smoke-registry'][0]['id']
    st, d = core.call('POST', '/api/v1/cicd/runner', {'spec': {'name': 'smoke-docker', 'labels': ['docker'], 'enabled': True}})
    if st == 200:
        s['runner'] = d['runner']['id']
        open(TOKEN_FILE, 'w').write(d['token'])
        print(f'runner token written to {TOKEN_FILE}; start the node now: SERVER_ROLES=runner REBORN_CICD_RUNNER_TOKEN=$(cat {TOKEN_FILE}) ...')
    spec = {'projectId': s['project'], 'name': 'reborn-smoke', 'kind': 1, 'scmSourceId': s['scm'], 'repo': PROJECT_PATH, 'defaultBranch': 'main', 'enabled': True}
    if s.get('registry'):
        spec['registryId'] = s['registry']
    params = {'main_branch': 'main', 'go_image': 'golang:1.25', 'run_tests': 'true', 'dockerfile': 'Dockerfile', 'image_tag': '${VERSION}', 'auto_deploy_env': ''}
    st, d = core.call('POST', '/api/v1/cicd/app', {'spec': spec, 'template': 'go', 'templateParams': params, 'envs': [], 'runNow': True})
    if st == 200:
        s['app'], s['run'] = d['app']['id'], d.get('runId')
        print('app created; webhook:', d['app'].get('webhookState'), d.get('webhookHint') or '')
    else:
        s['app'] = [a for a in core.must('GET', f"/api/v1/cicd/app?projectId={s['project']}&page=1&pageSize=10")['items'] if a['spec']['name'] == 'reborn-smoke'][0]['id']
    s['pipeline'] = [p for p in core.must('GET', f"/api/v1/cicd/pipeline?projectId={s['project']}&page=1&pageSize=10")['items'] if not p.get('isRelease')][0]['id']
    if not REGISTRY:
        p = core.must('GET', f"/api/v1/cicd/pipeline/{s['pipeline']}")['pipeline']
        y = p['spec']['yaml']
        if "push: 'false'" not in y:
            y = y.replace("          tags: '${IMAGE}:${VERSION}'", "          tags: '${IMAGE}:${VERSION}'\n          push: 'false'")
            sp = dict(p['spec']); sp['yaml'] = y
            core.must('PUT', f"/api/v1/cicd/pipeline/{s['pipeline']}", {'spec': sp, 'version': p['version']})
    save_state(s)
    if s.get('run'):
        run, jobs = wait_run(core, s['run'])
        for j in jobs:
            print(f'--- {j["name"]} ---'); print(job_log(core, s['run'], j)[-600:])
        print('first run status:', run['status'], run.get('error') or '')


def run(core, s):
    d = core.must('POST', f"/api/v1/cicd/pipeline/{s['pipeline']}:run", {'ref': 'main', 'inputs': {}})
    s['run'] = d['runId']; save_state(s)
    run, jobs = wait_run(core, s['run'])
    for j in jobs:
        log = job_log(core, s['run'], j)
        hits = [ln for ln in log.splitlines() if '缓存' in ln or 'cache' in ln.lower()]
        print(f'--- {j["name"]} status {j["status"]}; cache lines: {hits[:3]}')
    if run['status'] != 4:
        sys.exit(f'run failed: {run.get("error")}')


def release(core, s):
    core.must('PUT', f"/api/v1/cicd/app/{s['app']}/env/{s['env']}", {'spec': {'method': 1, 'config': {'workload': {'kind': 'Deployment', 'name': 'reborn-smoke', 'container': 'app'}}, 'variables': {}}})
    versions = core.must('GET', f"/api/v1/cicd/app/{s['app']}/version?page=1&pageSize=5")['items']
    if not versions:
        sys.exit('no version registered yet (does the pipeline push to a registry?)')
    print('versions:', [(v['name'], v.get('envs')) for v in versions])

    def do(body, label):
        body['requestId'] = str(uuid.uuid4())
        rid = core.must('POST', '/api/v1/cicd/release', body)['release']['id']
        for _ in range(100):
            rel = core.must('GET', f'/api/v1/cicd/release/{rid}')['release']
            if rel['status'] >= 4:
                break
            time.sleep(3)
        print(f'{label}: status={rel["status"]} error={rel.get("error") or ""} image={(rel.get("image") or "")[-40:]}')
        return rid, rel
    rid, rel = do({'appId': s['app'], 'envId': s['env'], 'versionId': versions[0]['id'], 'kind': 1}, 'release')
    if rel['status'] != 4:
        sys.exit('release failed')
    history = [r for r in core.must('GET', f"/api/v1/cicd/release?appId={s['app']}&page=1&pageSize=10")['items'] if r['status'] == 4 and r['id'] != rid]
    if history:
        do({'appId': s['app'], 'envId': s['env'], 'kind': 2, 'releaseId': history[0]['id']}, 'rollback')
    else:
        print('no earlier successful release to roll back to (run `release` again after a new version)')


if __name__ == '__main__':
    mode = sys.argv[1] if len(sys.argv) > 1 else 'all'
    core = Core()
    s = load_state()
    if mode in ('setup', 'all'):
        setup(core, s)
    if mode in ('run', 'all'):
        run(core, s)
    if mode in ('release', 'all'):
        release(core, s)
    save_state(s)
