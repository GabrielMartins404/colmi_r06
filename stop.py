#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# file: stop_sensors.py
"""
Script de emergência para DESLIGAR os sensores do Colmi R06
enviando o comando 'disableAllRawData' (a102).
"""

import asyncio
from bleak import BleakClient

# --- Configurações ---
DEVICE_ADDR = "A8:BD:92:90:BB:DE" # O MAC Address do seu anel
CMD_WRITE_CHAR_UUID = "6e400002-b5a3-f393-e0a9-e50e24dcca9e"

# --- O Comando "Antídoto" ---
# Comando 'disableAllRawData' (hex: 'a102')
# Checksum = 0xa1 + 0x02 = 0xa3
CMD_DISABLE_RAW_DATA = b'\xa1\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xa3'


async def main():
    print(f"--- 🛑 Desligando Sensores do Anel {DEVICE_ADDR} ---")
    try:
        print(f"🔍 Tentando conectar a {DEVICE_ADDR}...")
        async with BleakClient(DEVICE_ADDR) as client:
            if client.is_connected:
                print("✅ Conectado!")
                print("⚡ Enviando comando 'disableAllRawData' (A102)...")
                
                await client.write_gatt_char(
                    CMD_WRITE_CHAR_UUID, 
                    CMD_DISABLE_RAW_DATA
                )
                
                print("✅ Comando enviado. Os sensores devem parar de piscar agora.")
            else:
                print("❌ Não foi possível conectar.")
                
    except Exception as e:
        print(f"⚠️ Erro ao tentar conectar ou enviar comando: {e}")
        print("Tente rodar o script novamente. Aproxime o anel do computador.")

if __name__ == "__main__":
    asyncio.run(main())