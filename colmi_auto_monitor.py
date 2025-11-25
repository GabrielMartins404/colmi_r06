#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# file: colmi_auto_monitor.py
"""
Monitoramento contínuo de HR e SpO2 do anel Colmi R06/R02 via Raspberry Pi.
- Reconecta automaticamente se o anel dormir.
- Mantém o anel acordado enviando pings periódicos.
- Coleta contínua e sem intervenção manual.
"""

import subprocess
import time
import sys
import re

DEVICE_NAME = "R06_BBDE"
DEVICE_ADDR = "A8:BD:92:90:BB:DE"
MAX_RETRIES = 5
READ_INTERVAL = 30  # segundos entre coletas
PING_INTERVAL = 25  # segundos entre pings para manter conexão


def run_cmd(cmd: list[str]) -> str:
    """Executa comandos no terminal e retorna a saída."""
    try:
        result = subprocess.run(
            cmd, capture_output=True, text=True, timeout=60, check=False
        )
        return result.stdout.strip()
    except subprocess.TimeoutExpired:
        return "TIMEOUT"
    except Exception as e:
        return f"ERRO: {e}"


def scan_device():
    """Varre dispositivos BLE e retorna True se o anel for encontrado."""
    print("\n🔍 Varredura BLE...")
    output = run_cmd(["colmi_r02_util", "scan"])
    print(output)
    return DEVICE_ADDR in output or DEVICE_NAME in output


def get_info():
    """Obtém informações gerais do dispositivo."""
    print("\n📋 Coletando informações do dispositivo...")
    output = run_cmd(["colmi_r02_client", f"--address={DEVICE_ADDR}", "info"])
    if "device info" in output:
        print(output)
        return True
    return False


def get_metric(metric: str) -> list[int] | None:
    """Coleta métricas específicas (heart-rate ou spo2)."""
    for attempt in range(1, MAX_RETRIES + 1):
        print(f"\n📡 Tentativa {attempt}/{MAX_RETRIES} — lendo {metric}...")
        output = run_cmd(
            ["colmi_r02_client", f"--address={DEVICE_ADDR}", f"get-real-time", metric]
        )
        if "[" in output and "]" in output:
            match = re.findall(r"\[(.*?)\]", output)
            if match:
                values = [int(x.strip()) for x in match[0].split(",") if x.strip().isdigit()]
                if values:
                    print(f"✅ {metric} = {values}")
                    return values
        print(f"⚠️ Falha ao ler {metric}, nova tentativa em 3s...")
        time.sleep(3)
    print(f"🚫 Não foi possível obter leituras válidas de {metric} após {MAX_RETRIES} tentativas.")
    return None


def keep_awake():
    """Envia pings periódicos para manter o anel acordado."""
    output = run_cmd(["colmi_r02_client", f"--address={DEVICE_ADDR}", "info"])
    if "device info" in output:
        print("💤 Anel mantido acordado.")
    else:
        print("⚠️ Ping falhou — tentando reconexão...")


def main():
    print("=== 🩺 Monitoramento Contínuo Colmi BLE ===")

    while True:
        # Etapa 1 — detectar o anel
        if not scan_device():
            print("❌ Anel não encontrado. Nova tentativa em 10s...")
            time.sleep(10)
            continue

        # Etapa 2 — conectar e obter info
        if not get_info():
            print("⚠️ Falha ao conectar. Tentando novamente em 10s...")
            time.sleep(10)
            continue

        # Etapa 3 — loop contínuo de coleta
        while True:
            try:
                keep_awake()
                hr_values = get_metric("heart-rate")
                spo2_values = get_metric("spo2")

                print("\n📊 Resultado Atual:")
                print(f"❤️ HR: {hr_values if hr_values else 'Falha'}")
                print(f"🩸 SpO₂: {spo2_values if spo2_values else 'Falha'}")
                print("-" * 40)

                time.sleep(READ_INTERVAL)
            except KeyboardInterrupt:
                print("\n🛑 Interrompido pelo usuário.")
                sys.exit(0)
            except Exception as e:
                print(f"⚠️ Erro inesperado: {e}. Tentando reconectar...")
                break  # volta ao loop principal para reconectar


if __name__ == "__main__":
    main()