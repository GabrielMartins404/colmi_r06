import asyncio
from bleak import BleakClient, BleakError
from datetime import datetime, timezone

# --- IMPORTANDO MÓDULOS DA API ---
from colmi_r02_client import set_time
from colmi_r02_client import hr_settings
from colmi_r02_client import real_time

# UUIDs
CMD_NOTIFY_CHAR_UUID = "6e400003-b5a3-f393-e0a9-e50e24dcca9e"
CMD_WRITE_CHAR_UUID  = "6e400002-b5a3-f393-e0a9-e50e24dcca9e"

class ColmiPersistentClient:
    def __init__(self, address):
        self.address = address
        self.client = None
        self.disconnected_event = asyncio.Event()
        
        # Filas e Estado
        self.hr_queue = asyncio.Queue()
        self.spo2_queue = asyncio.Queue()
        self.last_steps = 0

    # =================================================================
    # NOVA LÓGICA DE CONEXÃO ROBUSTA
    # =================================================================
    async def connect_with_retry(self):
        """
        Tenta conectar infinitamente até conseguir.
        Não retorna erro, só retorna quando estiver conectado.
        """
        while True:
            try:
                print(f"🔍 Procurando anel em {self.address}...")
                self.client = BleakClient(self.address, disconnected_callback=self._handle_disconnect)
                
                # Tenta conectar (timeout padrão do bleak é uns 10s)
                await self.client.connect()
                
                # Se passou daqui, conectou!
                await self.client.start_notify(CMD_NOTIFY_CHAR_UUID, self._on_notification)
                print("✅ CONECTADO! O anel está ao alcance.")
                return True # Sai do loop
                
            except Exception as e:
                # Se o anel estiver longe, vai cair aqui.
                print(f"⚠️ Anel fora de alcance ou erro de conexão: {e}")
                print("⏳ Tentando novamente em 5 segundos...")
                await asyncio.sleep(5) # Espera um pouco antes de tentar de novo

    def _handle_disconnect(self, client):
        print("\n--- ⚠️ CLIENTE DESCONECTADO (O anel se afastou?) ---")
        self.disconnected_event.set()
        
    async def disconnect(self):
        if self.client:
            await self._stop_sensors()
            try: await self.client.disconnect()
            except: pass

    # =================================================================
    # CONFIGURAÇÕES DA API
    # =================================================================
    async def set_system_time(self):
        if not self.client.is_connected: return
        now = datetime.now(timezone.utc)
        print(f"🕒 Sincronizando relógio: {now.strftime('%H:%M:%S')}")
        packet = set_time.set_time_packet(now) 
        await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, packet)

    async def set_heart_rate_monitoring(self, enabled=True, interval=5):
        if not self.client.is_connected: return
        print(f"⚙️ Config. Monitoramento Offline: {interval}min")
        settings = hr_settings.HeartRateLogSettings(enabled=enabled, interval=interval)
        packet = hr_settings.hr_log_settings_packet(settings)
        await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, packet)

    # =================================================================
    # RECEPÇÃO DE DADOS
    # =================================================================
    def _on_notification(self, sender, data):
        cmd = data[0]
        # Push de Passos
        if cmd == 0x73 and data[1] == 0x12:
            self.last_steps = (data[2] << 16) | (data[3] << 8) | data[4]
        # Resposta de Sensores
        elif cmd == 0x69:
            subtype = data[1]
            val = data[3]
            if val > 0:
                if subtype == real_time.RealTimeReading.HEART_RATE:
                    self.hr_queue.put_nowait(val)
                elif subtype == real_time.RealTimeReading.SPO2:
                    self.spo2_queue.put_nowait(val)

    # =================================================================
    # COLETA (Igual ao anterior)
    # =================================================================
    async def get_heart_rate_series(self, samples_needed=5, max_retries=20):
        return await self._collect_sensor_data(real_time.RealTimeReading.HEART_RATE, self.hr_queue, samples_needed, max_retries, "HR")

    async def get_spo2_series(self, samples_needed=5, max_retries=20):
        return await self._collect_sensor_data(real_time.RealTimeReading.SPO2, self.spo2_queue, samples_needed, max_retries, "SpO2")

    async def _collect_sensor_data(self, sensor_type, queue, samples_needed, max_retries, sensor_name):
        if not self.client or not self.client.is_connected: 
            print("❌ Erro: Tentando medir desconectado.")
            return []

        print(f"🔵 Iniciando coleta de {sensor_name}...")
        while not queue.empty(): queue.get_nowait()

        try:
            cmd_start = real_time.get_start_packet(sensor_type)
            await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, cmd_start)

            valid_readings = []
            tries = 0
            while len(valid_readings) < samples_needed and tries < max_retries:
                try:
                    val = await asyncio.wait_for(queue.get(), timeout=2.0)
                    print(f"   -> {sensor_name}: {val}")
                    valid_readings.append(val)
                except asyncio.TimeoutError:
                    tries += 1
            return valid_readings
        except Exception as e:
            print(f"Erro na coleta: {e}")
            return []
        finally:
            print(f"🛑 Parando sensor {sensor_name}...")
            cmd_stop = real_time.get_stop_packet(sensor_type)
            try: await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, cmd_stop)
            except: pass

    async def _stop_sensors(self):
        try:
            await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, real_time.get_stop_packet(real_time.RealTimeReading.HEART_RATE))
            await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, real_time.get_stop_packet(real_time.RealTimeReading.SPO2))
        except: pass

# =================================================================
# MAIN BLINDADO
# =================================================================
async def main():
    my_ring = ColmiPersistentClient("A8:BD:92:90:BB:DE") # ❗️ SEU MAC
    
    try:
        # Loop "Eterno" da Aplicação
        while True:
            # 1. TENTA CONECTAR (Fica preso aqui até conseguir)
            await my_ring.connect_with_retry()
            
            # 2. SE CONECTOU, CONFIGURA
            try:
                my_ring.disconnected_event.clear() # Limpa alarme anterior
                await my_ring.set_system_time()
                await my_ring.set_heart_rate_monitoring(enabled=True, interval=5)
                
                # 3. LOOP DE OPERAÇÃO (Enquanto estiver conectado)
                while True:
                    # Verifica se caiu a conexão antes de tentar operar
                    if my_ring.disconnected_event.is_set():
                        print("⚡ Detectada desconexão no loop principal. Reiniciando ciclo...")
                        break # Sai do loop interno, volta para o connect_with_retry

                    print("\n--- ⏰ INICIANDO ROTINA ---")
                    
                    # HR
                    hr_values = await my_ring.get_heart_rate_series()
                    if hr_values: print(f"✅ Média HR: {sum(hr_values)/len(hr_values):.1f} BPM")
                    
                    # Verifica conexão novamente
                    if my_ring.disconnected_event.is_set(): break
                    await asyncio.sleep(2)

                    # SpO2
                    spo2_values = await my_ring.get_spo2_series()
                    if spo2_values: print(f"✅ Média SpO2: {sum(spo2_values)/len(spo2_values):.1f} %")

                    print(f"👟 Passos acumulados: {my_ring.last_steps}")
                    
                    # Espera pelo próximo ciclo, mas fica atento à desconexão
                    print("💤 Aguardando próximo ciclo (60s)...")
                    
                    # Truque: Espera 60s, mas se desconectar, acorda na hora
                    try:
                        await asyncio.wait_for(my_ring.disconnected_event.wait(), timeout=60)
                        # Se chegou aqui, é porque desconectou
                        print("⚡ Desconectou durante a espera!")
                        break
                    except asyncio.TimeoutError:
                        # Se deu timeout, é porque passaram 60s e continua conectado. Segue o jogo.
                        pass

            except Exception as e:
                print(f"❌ Erro operacional: {e}")
                # Se der erro grave, força desconexão e reinicia o loop maior
                await my_ring.disconnect()
                await asyncio.sleep(2)

    except KeyboardInterrupt:
        print("\n🛑 Parando pelo usuário.")
    finally:
        await my_ring.disconnect()

if __name__ == "__main__":
    asyncio.run(main())