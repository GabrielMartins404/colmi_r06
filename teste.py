#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# file: colmi_realtime_monitor_v3_polling.py
"""
Monitoramento Colmi R06 (Versão v3 - Modelo Polling Estável)

- NÃO usa 'enableAllRawData' ou 'enableAutoHR'.
- Mantém o anel em 'idle' (desligado).
- Pede (Polling) ativamente por leituras de BPM, SpO2 e Bateria
  em um intervalo controlado.
- Usa 'disconnected_callback' para reconexão estável.
- Usa 'finally' com 'disableAllRawData' como um "botão de segurança"
  ao sair (Ctrl+C).
"""

import asyncio
import sys
from bleak import BleakClient, BleakError

# --- Constantes do Protocolo ---
DEVICE_ADDR = "A8:BD:92:90:BB:DE" # ❗️ Mantenha seu MAC Address
POLLING_INTERVAL_SEC = 120 # Intervalo para pedir novos dados (em segundos)

# UUIDs
CMD_NOTIFY_CHAR_UUID = "6e400003-b5a3-f393-e0a9-e50e24dcca9e" # Onde "ouvimos"
CMD_WRITE_CHAR_UUID  = "6e400002-b5a3-f393-e0a9-e50e24dcca9e" # Onde "escrevemos"

# --- Comandos (Pacotes de 16 bytes com Checksum) ---
# Comandos de "Polling" (Pedir dados)
CMD_GET_BATTERY = b'\x03\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x03'
CMD_REQUEST_HEART_RATE = b'\x69\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x6a'
CMD_REQUEST_SPO2 = b'\x69\x03\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x6c'

# Comando de "Limpeza" (Botão de segurança)
CMD_DISABLE_RAW_DATA = b'\xa1\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xa3'


# --- Funções de "Parse" (Tradução de Bytes) ---

def parse_battery(data: bytearray):
    level = data[1]; is_charging = bool(data[2])
    print(f"🔋 Bateria: {level}%, Carregando: {is_charging}")

def parse_steps_calories_distance(data: bytearray):
    # O anel ainda deve enviar isso automaticamente (Push)
    steps = (data[2] << 16) | (data[3] << 8) | data[4]
    calories = ((data[5] << 16) | (data[6] << 8) | data[7]) // 1000
    distance = (data[8] << 16) | (data[9] << 8) | data[10]
    print(f"👟 Passos Hoje: {steps} | 🔥 KCal: {calories} | 📍 Dist: {distance}m")

def parse_heart_spo2(data: bytearray):
    """Novo parser para as respostas '0x69'."""
    subtype = data[1]
    status_code = data[2] # 0x00 = falha, 0x01 = sucesso/rodando?
    value = data[3]       # O valor da medição
    
    if status_code != 0x01 and value == 0:
        print(f"⚠️ Falha na medição (código {status_code:02x}). O anel está no dedo?")
        return

    if subtype == 0x01: # HeartRate
        print(f"❤️ Batimento Cardíaco (BPM): {value}")
    elif subtype == 0x03: # SpO2
        print(f"🩸 SpO2 (%): {value}")


# --- Roteador de Notificações (O "Carteiro") ---

def on_notification_received(sender: int, data: bytearray):
    """Callback principal: chamado para CADA pacote de dados recebido."""
    notification_code = data[0]

    try:
        if notification_code == 0x03: # Resposta da Bateria
            parse_battery(data)
            
        elif notification_code == 0x73: # Notificação automática de Passos
            subtype_code = data[1]
            if subtype_code == 0x12:
                parse_steps_calories_distance(data)
            
        elif notification_code == 0x69: # Resposta do Polling de HR/SpO2
            parse_heart_spo2(data)
            
        # Não esperamos mais pacotes '0xa1' (dados brutos)
            
        else:
            # print(f"📦 Pacote Desconhecido: {data.hex()}")
            pass
            
    except Exception as e:
        print(f"Erro ao processar pacote {data.hex()}: {e}")


# --- Loop de Polling (O "Solicitador") ---

async def polling_loop(client: BleakClient):
    """
    Loop 'ativo' que roda em paralelo e pede dados 
    periodicamente (Polling).
    """
    await asyncio.sleep(2) # Espera 2s para a conexão estabilizar
    
    while client.is_connected:
        try:
            print(f"\n📡 Enviando 'Polling' (pedidos) para o anel...")
            
            # 1. Pedir Bateria
            await client.write_gatt_char(CMD_WRITE_CHAR_UUID, CMD_GET_BATTERY)
            await asyncio.sleep(2) # Pausa entre comandos

            # 2. Pedir Batimento Cardíaco
            # (Os LEDs do anel devem piscar brevemente agora)
            await client.write_gatt_char(CMD_WRITE_CHAR_UUID, CMD_REQUEST_HEART_RATE)
            await asyncio.sleep(2) # Pausa

            # 3. Pedir SpO2
            # (Os LEDs do anel devem piscar brevemente agora)
            await client.write_gatt_char(CMD_WRITE_CHAR_UUID, CMD_REQUEST_SPO2)

            # 4. Dormir até o próximo ciclo
            print(f"... Polling enviado. Aguardando {POLLING_INTERVAL_SEC}s para o próximo ciclo.")
            await asyncio.sleep(POLLING_INTERVAL_SEC)

        except Exception as e:
            # Se a conexão cair, o 'handle_disconnect' vai tratar
            if client.is_connected:
                print(f"Erro no loop de polling: {e}")
            break # Sai do loop de polling se desconectar


# --- Lógica Principal de Conexão (O "Gerente") ---

disconnected_event = asyncio.Event()

def handle_disconnect(client: BleakClient):
    """Callback de Desconexão: aciona o 'alarme'."""
    print(f"\n--- ⚠️ CLIENTE DESCONECTADO: {client.address} ---")
    disconnected_event.set()

async def main():
    print("=== 🩺 Monitoramento Colmi BLE (v3 Modelo Polling) ===")
    print("Pressione Ctrl+C para PARAR e DESLIGAR os sensores (segurança).")
    
    client = None
    try:
        # Loop 'while True' externo é o loop de RECONEXÃO
        while True:
            disconnected_event.clear()
            client = None
            polling_task = None

            try:
                print(f"\n🔍 Tentando conectar a {DEVICE_ADDR}...")
                
                async with BleakClient(DEVICE_ADDR, disconnected_callback=handle_disconnect) as client:
                    
                    print(f"✅ Conectado! {DEVICE_ADDR}")
                    
                    # Etapa 1: Assinatura ("Ouvir")
                    # (Essencial para receber as *respostas* do polling)
                    print("📡 Ativando 'Subscribe' no canal de notificação...")
                    await client.start_notify(
                        CMD_NOTIFY_CHAR_UUID, 
                        on_notification_received
                    )

                    # Etapa 2: Iniciar o loop de Polling em paralelo
                    print("⚡ Inciando loop de polling (pedidos a cada 30s)...")
                    polling_task = asyncio.create_task(polling_loop(client))

                    print("=== 🎧 Ouvindo respostas... A conexão será mantida. ===")

                    # Etapa 3: Esperar pela desconexão
                    await disconnected_event.wait()
                    
                    # Desconexão detectada.
                    if polling_task:
                        polling_task.cancel() # Para a tarefa de polling
                    
                    print("... Reconectando em 5 segundos...")
                    await asyncio.sleep(5)

            except KeyboardInterrupt:
                raise
            except Exception as e:
                print(f"Erro no loop de conexão: {e}")
                if polling_task:
                    polling_task.cancel()
                await asyncio.sleep(5)

    except KeyboardInterrupt:
        print("\n🛑 Interrompido pelo usuário. Limpando...")
        
    finally:
        # --- LIMPEZA FINAL (SÓ NO CTRL+C) ---
        # Enviamos o 'a102' como um "botão de segurança" para garantir
        # que o anel não ficou preso em NENHUM modo de sensor.
        if client and client.is_connected:
            try:
                print("🔌 (Segurança) Enviando 'disableAllRawData' (A102) para desligar...")
                await client.write_gatt_char(
                    CMD_WRITE_CHAR_UUID, 
                    CMD_DISABLE_RAW_DATA,
                    response=False
                )
                print("... Sensores desligados.")
                await client.disconnect()
            except Exception as e:
                print(f"Erro ao tentar desligar/desconectar: {e}")
        
        print("Programa finalizado.")

if __name__ == "__main__":
    asyncio.run(main())