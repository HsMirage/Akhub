#!/usr/bin/env bash
# 把一个已编译好的二进制打包成发行工件（§25、§27 阶段 6）。
#
# 本地发版（scripts/release.sh）与 CI（.github/workflows/release.yml）都调用
# 这里，**布局和命名只在这一个文件里定义**。两边各写一份 tar 命令的结果就是
# 安装脚本在某一边找不到文件，而那种错误只有用户才会遇到。
#
# 用法：
#   scripts/package.sh <target-triple> <platform-name> <二进制路径>
#
# 例：
#   scripts/package.sh x86_64-unknown-linux-gnu linux-x86_64 \
#       target/x86_64-unknown-linux-gnu/release/akhub
#
# 产出：
#   dist/akhub-<版本>-<platform-name>.tar.gz   （Windows 目标是裸 .exe，不打包）
#
# 归档内层目录名 == 资产名去掉扩展名，安装脚本依赖这一点定位可执行文件。

set -euo pipefail
cd "$(dirname "$0")/.."

TARGET="${1:?缺少目标三元组，例如 x86_64-unknown-linux-gnu}"
PLATFORM="${2:?缺少平台名，例如 linux-x86_64}"
BINARY="${3:?缺少二进制路径}"

[[ -f "$BINARY" ]] || { echo "找不到二进制：$BINARY" >&2; exit 1; }

VERSION="$(grep -m1 '^version' Cargo.toml | sed -E 's/.*"(.*)".*/\1/')"
[[ -n "$VERSION" ]] || { echo "无法从 Cargo.toml 读出版本号" >&2; exit 1; }

# 在创建归档路径前拦截错误标签，避免二进制、资产名称和镜像版本不一致。
TAG="${AKHUB_TAG:-v$VERSION}"
[[ "$TAG" == "v$VERSION" && "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+([-.][0-9A-Za-z.]+)?$ ]] ||
    { echo "发行标签与程序版本不一致" >&2; exit 1; }
[[ "$PLATFORM" =~ ^[A-Za-z0-9_-]+$ ]] || { echo "平台名无效" >&2; exit 1; }
ASSET="akhub-$TAG-$PLATFORM"
STAGE="dist/$ASSET"

rm -rf "$STAGE"
mkdir -p "$STAGE"

install -m755 "$BINARY" "$STAGE/akhub"

# 发行包自带文档与部署示例：离线机器上 tar -xzf 之后就能看到怎么装，
# 不用回头找仓库。缺失的条目只警告不失败，避免文档改名把发版卡住。
for entry in README.md NOTICES.md LICENSE; do
    if [[ -f "$entry" ]]; then
        cp "$entry" "$STAGE/"
    else
        echo "警告：缺少 $entry，发行包将不包含它" >&2
    fi
done
for entry in deploy install.sh install.ps1; do
    if [[ -e "$entry" ]]; then
        cp -R "$entry" "$STAGE/"
    else
        echo "警告：缺少 $entry，发行包将不包含它" >&2
    fi
done

case "$TARGET" in
    *windows*)
        # Windows 只发**裸 exe**，不打 zip。
        #
        # Unix 那边必须打包：可执行权限靠文件模式的 +x 位，浏览器下载会丢掉它，
        # 裸传 ELF 用户拿到的是「权限不足」。Windows 没有这个问题——能不能跑只看
        # 扩展名——所以「必须打包」的理由在这里不成立，剩下的只是压缩（17 MB ->
        # 6 MB）和顺带捎上文档，却要用户多走「解压 → 进一层目录 → 运行」三步。
        # 只给一个文件，安装脚本、自更新与手工下载三条路都少一层解包。
        mv "$STAGE/akhub" "$STAGE/akhub.exe"
        cp "$STAGE/akhub.exe" "dist/$ASSET.exe"
        rm -rf "$STAGE"
        ARTIFACT="$ASSET.exe"
        ;;
    *)
        # 发布包没有源码构建上下文。沿用仓库的端口、卷、健康检查与停止宽限，
        # 只保留运行配置，并将镜像固定到发行版，避免解压后误拉最新版本。
        image="ghcr.io/hsmirage/akhub:$VERSION"
        sed -e '/^services:$/,$!d' \
            -e "s|^    image: .*|    image: $image|" \
            -e '/^    build:$/,/^      target: runtime$/d' docker-compose.yml > "$STAGE/docker-compose.yml"
        grep -Fxq "    image: $image" "$STAGE/docker-compose.yml"
        grep -Fxq '    container_name: akhub' "$STAGE/docker-compose.yml"
        grep -Fxq 'volumes:' "$STAGE/docker-compose.yml"
        install -m755 scripts/upgrade-fast.sh "$STAGE/upgrade-fast.sh"
        tar -czf "dist/$ASSET.tar.gz" -C dist "$ASSET"
        ARTIFACT="$ASSET.tar.gz"
        ;;
esac

# 逐个打印产出文件，便于调用方解析（Windows 现在只有一个）。
for artifact in $ARTIFACT; do
    echo "dist/$artifact"
done
