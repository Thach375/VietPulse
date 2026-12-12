#!/usr/bin/env bash
# Chuẩn bị một máy Ubuntu để vào cụm. Cách dùng: infra/docs/session-1.md
#   sudo bash prepare-node.sh <số node> <mã mạng ZeroTier> [khóa SSH công khai của node 4]
#   sudo bash prepare-node.sh undo          gỡ quyền truy cập sau khi xong đồ án
set -euo pipefail

fail() { printf 'LỖI: %s\n' "$*" >&2; exit 1; }

undo() {
    rm -f /etc/sudoers.d/zz-vietpulse
    [[ ! -f $home/.ssh/authorized_keys ]] || sed -i '/ vietpulse$/d' "$home/.ssh/authorized_keys"
    systemctl unmask sleep.target suspend.target hibernate.target hybrid-sleep.target
    sed -i 's/^# vietpulse: //' /etc/fstab
    swapon -a || true
    if command -v zerotier-cli >/dev/null && [[ -s /etc/vietpulse-network ]]; then
        zerotier-cli leave "$(cat /etc/vietpulse-network)"
    fi
    rm -f /etc/vietpulse-network
    printf 'Đã gỡ quyền truy cập và rời mạng. Tường lửa UFW vẫn tắt, bật lại bằng: sudo ufw enable\n'
    printf 'Gỡ k3s và XÓA dữ liệu của cụm: sudo k3s-agent-uninstall.sh (node 1: sudo k3s-uninstall.sh)\n'
}

main() {
    [[ $EUID == 0 && -n ${SUDO_USER:-} && $SUDO_USER != root ]] || fail 'Chạy bằng sudo từ tài khoản thường'
    user=$SUDO_USER
    home=$(getent passwd "$user" | cut -d: -f6)
    if [[ ${1:-} == undo ]]; then undo; return; fi

    local node=${1:-} network=${2:-} key=${3:-} other
    [[ $node =~ ^[1-4]$ ]] || fail 'Số node phải từ 1 đến 4'
    [[ $network =~ ^[0-9a-f]{16}$ ]] || fail 'Mã mạng ZeroTier phải có 16 ký tự'
    [[ $node == 4 || -n $key ]] || fail 'Thiếu khóa SSH của node 4'
    [[ -z $key || $key =~ ^ssh-ed25519\ [A-Za-z0-9+/=]+\ vietpulse$ ]] || fail 'Khóa SSH không đúng dạng'
    [[ $user =~ ^[a-z_][a-z0-9_-]*$ ]] || fail 'Tên tài khoản chỉ được gồm chữ thường, số, _ và -'
    # shellcheck source=/dev/null
    source /etc/os-release
    [[ $ID == ubuntu && ( $VERSION_ID == 22.04 || $VERSION_ID == 24.04 ) ]] || fail 'Cần Ubuntu 22.04 hoặc 24.04'

    apt-get update -q
    DEBIAN_FRONTEND=noninteractive apt-get install -yq openssh-server curl git tmux ufw python3 iputils-ping
    systemctl enable --now ssh

    hostnamectl set-hostname "vp-node-$node"
    sed -i '/^127\.0\.1\.1[[:space:]]/d' /etc/hosts
    printf '127.0.1.1 vp-node-%s\n' "$node" >> /etc/hosts

    # k3s cần tắt swap; máy ngủ giữa chừng thì cụm mất node.
    swapoff -a
    sed -i -E '/^[^#].*[[:space:]]swap[[:space:]]/s/^/# vietpulse: /' /etc/fstab
    systemctl mask sleep.target suspend.target hibernate.target hybrid-sleep.target
    ufw disable

    install -d -m 700 -o "$user" -g "$(id -gn "$user")" "$home/.ssh"
    if [[ $node == 4 ]]; then
        [[ -f $home/.ssh/vietpulse ]] || sudo -u "$user" ssh-keygen -q -t ed25519 -N '' -C vietpulse -f "$home/.ssh/vietpulse"
        key=$(cat "$home/.ssh/vietpulse.pub")
    fi
    sudo -u "$user" touch "$home/.ssh/authorized_keys"
    chmod 600 "$home/.ssh/authorized_keys"
    # shellcheck disable=SC1003 # '$a\' là lệnh sed "thêm xuống dòng cuối", không phải thoát dấu nháy
    sed -i '$a\' "$home/.ssh/authorized_keys"  # bảo đảm dòng cũ kết thúc bằng xuống dòng
    grep -qxF "$key" "$home/.ssh/authorized_keys" || printf '%s\n' "$key" >> "$home/.ssh/authorized_keys"

    # Script cài k3s điều khiển máy qua SSH bằng sudo không hỏi mật khẩu.
    printf '%s ALL=(ALL) NOPASSWD:ALL\n' "$user" > /etc/sudoers.d/zz-vietpulse
    chmod 440 /etc/sudoers.d/zz-vietpulse
    visudo -cqf /etc/sudoers.d/zz-vietpulse || { rm -f /etc/sudoers.d/zz-vietpulse; fail 'Không cấu hình được sudo'; }

    command -v zerotier-cli >/dev/null || curl -fsSL https://install.zerotier.com | bash
    # Không cho ZeroTier dùng giao diện mạng của k3s (10.42.x): nếu không, ZeroTier quảng bá
    # đường đi qua cni0/flannel.1, các node mất kết nối tới server và rơi về NotReady.
    install -d -m 700 /var/lib/zerotier-one
    python3 - /var/lib/zerotier-one/local.conf <<'PY'
import json, os, sys
path = sys.argv[1]
conf = json.load(open(path)) if os.path.exists(path) and os.path.getsize(path) else {}
blacklist = conf.setdefault("settings", {}).setdefault("interfacePrefixBlacklist", [])
blacklist += [p for p in ("cni", "flannel", "veth", "cali", "docker") if p not in blacklist]
with open(path, "w") as f:
    json.dump(conf, f)
PY
    systemctl enable zerotier-one
    systemctl restart zerotier-one
    for _ in {1..20}; do zerotier-cli info >/dev/null 2>&1 && break; sleep 1; done
    zerotier-cli join "$network"
    printf '%s\n' "$network" > /etc/vietpulse-network

    printf '\n===== XONG, gửi phần này cho Thái =====\n'
    printf 'node %s | user %s | ZeroTier ID %s\n' "$node" "$user" "$(zerotier-cli info | awk '{print $3}')"
    df -h --output=target,size,avail -x tmpfs -x devtmpfs -x squashfs -x efivarfs -x overlay -x vfat
    if [[ $node == 4 ]]; then
        printf '\n===== Lệnh cho từng máy =====\n'
        for other in 1 2 3; do
            printf "node %s:\ncurl -fsSL https://raw.githubusercontent.com/Thach375/VietPulse/main/infra/scripts/prepare-node.sh | sudo bash -s -- %s %s '%s'\n\n" \
                "$other" "$other" "$network" "$key"
        done
    fi
}

# Đọc hết script trước khi chạy, để apt không nuốt phần còn lại khi dùng curl | bash.
main "$@" </dev/null
