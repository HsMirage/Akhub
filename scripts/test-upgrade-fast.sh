#!/usr/bin/env bash
# 隔离回归：验证快速升级前置检查、在线备份、健康验收与失败回滚。
# 测试镜像是曾经发布过的公开版本，生产 Compose 与数据目录不会被触碰。
set -euo pipefail
umask 077

repo=ghcr.io/hsmirage/akhub
old_version=${AKHUB_TEST_OLD_VERSION:-1.1.71}
new_version=${AKHUB_TEST_NEW_VERSION:-1.1.72}
[[ $old_version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ && $new_version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ && $old_version != "$new_version" ]]
script_dir=$(cd "$(dirname "$0")" && pwd)
script="$script_dir/upgrade-fast.sh"
[[ -f $script ]]
docker pull "$repo:$old_version" >/dev/null
docker pull "$repo:$new_version" >/dev/null

parent=$(mktemp -d "${TMPDIR:-/tmp}/akhub-upgrade-test.XXXXXXXX")
export COMPOSE_DIR="$parent/project"
COMPOSE_PROJECT_NAME="akhub-test-$(date +%s%N)"
export COMPOSE_PROJECT_NAME
export DRAIN_SECS=3
mkdir -m 700 "$COMPOSE_DIR"
cd "$COMPOSE_DIR"
cleanup() {
    docker compose -f docker-compose.yml down --timeout 3 --volumes >/dev/null 2>&1 || true
    case "$parent" in
        "${TMPDIR:-/tmp}"/akhub-upgrade-test.????????) rm -rf -- "$parent" ;;
        *) echo "测试目录未按预期命名，保留在 $parent" >&2 ;;
    esac
}
trap cleanup EXIT

# 仅校验发行包布局和配置，使用占位文件，不能覆盖本地已有的 dist。
(
    mkdir -p "$parent/package/scripts"
    cd "$parent/package"
    cp "$script_dir"/{package,upgrade-fast}.sh scripts/
    cp -R "$script_dir"/../{Cargo.toml,docker-compose.yml,README.md,NOTICES.md,LICENSE,deploy,install.sh,install.ps1} .
    version=$(sed -n -E 's/^version = "([^"]+)"$/\1/p' Cargo.toml | head -1)
    if AKHUB_TAG=v0.0.0-invalid scripts/package.sh x86_64-unknown-linux-gnu linux-x86_64 /bin/true >/dev/null 2>&1; then
        echo '发行标签不一致时仍生成了归档' >&2
        exit 1
    fi
    AKHUB_TAG="v$version" scripts/package.sh x86_64-unknown-linux-gnu linux-x86_64 /bin/true
    dir="akhub-v$version-linux-x86_64"
    tar -xzf "dist/$dir.tar.gz"
    [[ -x "$dir/upgrade-fast.sh" && -f "$dir/deploy/MCP.md" && -f "$dir/install.ps1" ]]
    cmp -s "$script" "$dir/upgrade-fast.sh"
    [[ $(docker compose -f "$dir/docker-compose.yml" config --images) == "$repo:$version" ]]
    ! grep -q '^    build:' "$dir/docker-compose.yml" || exit 1
)
echo '发行包版本和容器配置已验证'
if command -v pwsh >/dev/null 2>&1; then
    pwsh -NoLogo -NoProfile -NonInteractive -File "$script_dir/../tests/windows_installer.ps1"
else
    echo '当前测试机未安装 PowerShell，跳过 Windows 安装器模拟'
fi

port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
export HEALTH="http://127.0.0.1:$port/health/ready"
mkdir -m 700 data
# 在普通 Linux 执行器上保持测试数据归当前用户，root 执行时沿用镜像用户。
uid=$(id -u)
gid=$(id -g)
if [[ $uid == 0 ]]; then
    uid=10001
    gid=10001
    chown "$uid:$gid" data
fi
cat >docker-compose.yml <<YAML
services:
  akhub:
    image: $repo:$old_version
    restart: unless-stopped
    user: "$uid:$gid"
    ports:
      - "127.0.0.1:$port:8080"
    volumes:
      - ./data:/data
    environment:
      AKHUB_LISTEN: 0.0.0.0:8080
      AKHUB_DATA_DIR: /data
      AKHUB_UPDATE_API: http://127.0.0.1:1
      RUST_LOG: error
    healthcheck:
      test: ["CMD", "/usr/local/bin/akhub", "--healthcheck"]
      interval: 1s
      timeout: 2s
      retries: 2
      start_period: 2s
YAML

version_ok() {
    curl -fsS "${HEALTH%/ready}/version" | grep -Fq "\"version\":\"$1\""
}
docker compose -f docker-compose.yml up --wait --pull never -d
version_ok "$old_version"
old_container=$(docker compose -f docker-compose.yml ps -q akhub)
old_id=$(docker inspect -f '{{.Image}}' "$old_container")

if "$script" invalid-version >/dev/null 2>&1; then
    echo '无效版本号未被阻止' >&2; exit 1
fi
"$script" "$old_version"
[[ $(docker compose -f docker-compose.yml ps -q akhub) == "$old_container" ]]
if flock .upgrade.lock "$script" "$new_version" >lock.log 2>&1; then
    echo '升级互斥锁未生效' >&2; exit 1
fi
grep -q '另一项升级正在执行' lock.log
[[ $(docker compose -f docker-compose.yml ps -q akhub) == "$old_container" ]]
echo '无效版本、重复版本与并发锁已验证'

mv data/master.key ./saved-master.key
if "$script" "$new_version" >missing-key.log 2>&1; then
    echo '缺失主密钥时仍允许升级' >&2; exit 1
fi
grep -q '主密钥文件缺失' missing-key.log
mv ./saved-master.key data/master.key
[[ $(docker compose -f docker-compose.yml ps -q akhub) == "$old_container" ]]
version_ok "$old_version"
echo '主密钥缺失时能安全终止'

# 人为把新镜像的健康检查改为失败，验证脚本把配置、镜像与服务一并回滚。
sed -i "/^      test:/c\\      test: [\"CMD-SHELL\", \"/usr/local/bin/akhub --version | grep -Fxq 'akhub $old_version'\"]" docker-compose.yml
cp -p docker-compose.yml unhealthy.yml
if "$script" "$new_version" >rollback.log 2>&1; then
    cat rollback.log; echo '错误健康检查未触发回滚' >&2; exit 1
fi
cat rollback.log
grep -q "旧版本 $old_version 已恢复" rollback.log
cmp -s unhealthy.yml docker-compose.yml
version_ok "$old_version"
[[ $(docker inspect -f '{{.State.Health.Status}}' "$(docker compose -f docker-compose.yml ps -q akhub)") == healthy ]]
echo '新版本健康检查失败时已回滚'

sed -i '/^      test:/c\      test: ["CMD", "/usr/local/bin/akhub", "--healthcheck"]' docker-compose.yml
"$script" "$new_version"
version_ok "$new_version"
[[ $(docker inspect -f '{{.State.Health.Status}}' "$(docker compose -f docker-compose.yml ps -q akhub)") == healthy ]]
count=0
for sum in db-backups/*/SHA256SUMS; do
    dir=$(dirname "$sum"); ((count+=1))
    (cd "$dir" && sha256sum -c SHA256SUMS)
    cmp -s "$dir/master.key" data/master.key
    [[ $(cat "$dir/previous-image.txt") == "$repo:$old_version $old_id" ]]
    [[ $(stat -c %a "$dir") == 700 && $(stat -c %a "$dir/master.key") == 600 && $(stat -c %a "$dir/akhub.sqlite") == 600 ]]
done
[[ $count == 2 ]]
echo '成功升级、上一镜像准确记录、在线备份完整性和备份权限已验证'
