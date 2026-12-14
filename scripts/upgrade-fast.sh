#!/usr/bin/env bash
# Linux 单实例快速升级。只处理 docker-compose.yml 中固定版本的 akhub 服务。
# DRAIN_SECS 是旧容器等待长请求完成的上限，超时请求可能中断。
# 例如 setsid nohup env DRAIN_SECS=10 ./upgrade-fast.sh 1.2.3 >upgrade.log 2>&1 </dev/null &
set -euo pipefail
umask 077

version=${1:?请提供目标版本号，例如 1.2.3}
drain=${DRAIN_SECS:-5}
ready=${HEALTH:-http://127.0.0.1:8088/health/ready}
repo=ghcr.io/hsmirage/akhub
compose=docker-compose.yml

fail() { echo "$*" >&2; exit 1; }
[[ $# == 1 && $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail '请指定一个数字版本号'
[[ $drain =~ ^[0-9]+$ && $ready == */health/ready ]] || fail '排空时间或就绪检查地址无效'
cd "${COMPOSE_DIR:-/opt/akhub}"
exec 9>.upgrade.lock
flock -n 9 || fail '另一项升级正在执行'
[[ -f $compose && ! -L $compose ]] || fail '找不到独立的 docker-compose.yml'

# 用 Compose 自己解析服务和项目，避免误停同机的同名容器。
akhub_compose() { docker compose -f "$compose" "$@"; }
container_id() { akhub_compose ps -q akhub; }
image_id() { docker image inspect -f '{{.Id}}' "$1"; }
check_version() {
    curl -fsS --max-time 2 "${ready%/ready}/version" | python3 -c '
import json, sys
v = json.load(sys.stdin)
sys.exit(0 if v.get("version") == sys.argv[1] and v.get("status") == "ok" else 1)' "$1"
}

old_image=$(akhub_compose config --images akhub)
old_version=${old_image#"$repo:"}
[[ $old_image == "$repo:$old_version" && $old_version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail '请先在 Compose 中固定当前 Akhub 镜像版本'
[[ $(akhub_compose config --services) == akhub ]] || fail '快速升级仅用于独立的 akhub 服务'
old_container=$(container_id)
old_id=$(image_id "$old_image")
[[ $(docker inspect -f '{{.Image}} {{.State.Running}}' "$old_container") == "$old_id true" ]] || fail '当前容器与回滚镜像不一致'
curl -fsS --max-time 2 "$ready" >/dev/null
check_version "$old_version" || fail '运行版本与 Compose 不一致，请先核对回滚版本'
if [[ $version == "$old_version" ]]; then
    echo "已运行目标版本 $version"
    exit 0
fi

image="$repo:$version"
echo "升级前检查 $old_version → $version"
docker pull "$image" >/dev/null
new_id=$(image_id "$image")
[[ $(docker run --rm --pull never --network none --entrypoint /usr/local/bin/akhub "$new_id" --version) == "akhub $version" ]] || fail '镜像内程序版本不符'

mkdir -p db-backups
backup=$(mktemp -d "db-backups/pre-${version}-$(date -u +%Y%m%d-%H%M%S)-XXXXXX")
echo "备份目录 $PWD/$backup"
install -m 600 "$compose" "$backup/$compose"
printf '%s %s\n' "$old_image" "$old_id" > "$backup/previous-image.txt"
# 只替换独立 image 行。切换前让 Compose 复核替换结果，保留原文件权限和属主。
next=$(mktemp ./.akhub-compose-XXXXXX)
trap 'rm -f -- "$next"' EXIT
cp -p "$compose" "$next"
sed -i -E "s|^([[:space:]]*image:[[:space:]]*)ghcr[.]io/hsmirage/akhub:[0-9.]+([[:space:]]*)$|\\1${image}\\2|" "$next"
[[ $(docker compose -f "$next" config --images akhub) == "$image" ]] || fail '未找到可替换的固定镜像行'

# 直接从正在运行的容器定位数据卷，确保备份对应本次切换。主密钥始终留在本机。
python3 - "$old_container" "$backup" <<'PY'
import json, shutil, sqlite3, subprocess, sys
from contextlib import closing
from pathlib import Path

container, directory = sys.argv[1:]
backup = Path(directory)
config = json.loads(subprocess.check_output(['docker', 'inspect', container]))[0]
env = dict(item.split('=', 1) for item in config['Config']['Env'] if '=' in item)
if env.get('AKHUB_MASTER_KEY') or env.get('AKHUB_DATA_DIR', '/data') != '/data':
    sys.exit('快速升级要求使用 /data 下的数据库和主密钥文件')
mount, = [m for m in config['Mounts'] if m['Destination'] == '/data']
data = Path(mount['Source']).resolve(strict=True)
key = data / 'master.key'
db = data / 'akhub.sqlite'
if not db.is_file() or db.is_symlink():
    sys.exit('数据卷缺少 Akhub 数据库文件')
if not key.is_file() or key.is_symlink() or key.stat().st_size != 32:
    sys.exit('主密钥文件缺失或长度不对')
shutil.copyfile(key, backup / 'master.key')
source = db.as_uri() + '?mode=ro'
with closing(sqlite3.connect(source, uri=True, timeout=8)) as src, \
     closing(sqlite3.connect(backup / 'akhub.sqlite')) as dest:
    # 固定读快照，避免繁忙时每次写入都重启分批复制。
    src.execute('BEGIN')
    if not src.execute("SELECT 1 FROM app_settings WHERE key='schema_version'").fetchone():
        sys.exit('数据卷缺少 Akhub 数据库版本记录')
    size = src.execute('PRAGMA page_count').fetchone()[0] * src.execute('PRAGMA page_size').fetchone()[0]
    if shutil.disk_usage(backup).free < size:
        sys.exit('备份分区可用空间不足')
    src.backup(dest, pages=1024)
    src.rollback()
    if dest.execute('PRAGMA quick_check').fetchall() != [('ok',)] or dest.execute('PRAGMA foreign_key_check').fetchone():
        sys.exit('备份未通过 SQLite 完整性检查')
if key.read_bytes() != (backup / 'master.key').read_bytes():
    sys.exit('备份期间主密钥已变化')
PY
(
    cd "$backup"
    sha256sum akhub.sqlite master.key "$compose" previous-image.txt >SHA256SUMS
    sha256sum -c SHA256SUMS
    sync -f .
)
cmp -s "$compose" "$backup/$compose" || fail '备份期间 Compose 已改变'
[[ $(container_id) == "$old_container" && $(image_id "$image") == "$new_id" && $(image_id "$old_image") == "$old_id" ]] || fail '备份期间容器或镜像已变化'

# Compose 负责在本机替换服务。镜像已提前拉取，停机期间不需要访问镜像仓库。
start_and_check() {
    local expected=$1 expected_id=$2 id state deadline reported=false
    akhub_compose up -d --timeout "$drain" --no-build --no-deps --pull never akhub || return 1
    deadline=$((SECONDS + 60))
    id=$(container_id) || return 1
    [[ -n $id && $(docker inspect -f '{{.Image}}' "$id") == "$expected_id" ]] || return 1
    while ((SECONDS < deadline)); do
        state=$(docker inspect -f '{{.State.Status}} {{.RestartCount}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$id") || return 1
        case "$state" in
            'running 0 starting'|'running 0 healthy'|'running 0 none') ;;
            *) echo "容器状态异常 $state" >&2; return 1 ;;
        esac
        if curl -fsS --max-time 2 "$ready" >/dev/null 2>&1; then
            if [[ $reported == false ]]; then
                check_version "$expected" || return 1
                echo "服务就绪 $expected，切换耗时 $(( $(date +%s%3N) - started )) 毫秒"
                reported=true
            fi
            if [[ $state != *' starting' ]]; then
                check_version "$expected" || return 1
                return 0
            fi
        elif [[ $reported == true ]]; then
            return 1
        fi
        sleep 0.5
    done
    return 1
}

rollback() {
    trap - INT TERM
    echo "升级未通过验收，回滚到 $old_version" >&2
    started=$(date +%s%3N)
    if ! cp -p "$backup/$compose" "$next" || ! mv -f "$next" "$compose"; then
        fail "无法恢复 Compose 配置，请检查 $backup"
    fi
    if start_and_check "$old_version" "$old_id"; then
        fail "旧版本 $old_version 已恢复并通过健康检查"
    fi
    fail "回滚未通过验收，请检查容器状态和 $backup，保留当前数据卷"
}

started=$(date +%s%3N)
trap rollback INT TERM
mv -f "$next" "$compose"
if ! start_and_check "$version" "$new_id"; then rollback; fi
trap - INT TERM
echo "版本 $version 与容器健康检查通过"
