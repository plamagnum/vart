#!/bin/bash
# Встановлення «Вартового» на AlmaLinux 9/10. Запускати від root з каталогу проєкту.
set -euo pipefail
cd "$(dirname "$0")/.."

dnf install -y python3 python3-pip

id vartovyi &>/dev/null || useradd --system --home-dir /opt/vartovyi --shell /sbin/nologin vartovyi

install -d -o root -g root -m 755 /opt/vartovyi
cp -r vartovyi requirements.txt /opt/vartovyi/
python3 -m venv /opt/vartovyi/venv
/opt/vartovyi/venv/bin/pip install --upgrade pip -q
/opt/vartovyi/venv/bin/pip install -r /opt/vartovyi/requirements.txt -q
# Реєструємо /opt/vartovyi у venv, щоб "python -m vartovyi" працював з будь-якого каталогу
SITE=$(/opt/vartovyi/venv/bin/python -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')
echo /opt/vartovyi > "$SITE/vartovyi.pth"

install -d -o root -g vartovyi -m 750 /etc/vartovyi
if [ ! -f /etc/vartovyi/config.toml ]; then
    install -o root -g vartovyi -m 640 config.example.toml /etc/vartovyi/config.toml
    echo ">>> Відредагуйте /etc/vartovyi/config.toml перед запуском!"
fi

install -m 644 deploy/vartovyi.service /etc/systemd/system/vartovyi.service
systemctl daemon-reload
echo ">>> Готово. Перевірка:  sudo -u vartovyi /opt/vartovyi/venv/bin/python -m vartovyi -c /etc/vartovyi/config.toml --check"
echo ">>> Запуск:             systemctl enable --now vartovyi && journalctl -u vartovyi -f"
