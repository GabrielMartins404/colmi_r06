import asyncio
from bleak import BleakClient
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

    async def connect_with_retry(self):
        """
        Tenta conectar infinitamente até conseguir.
        Não retorna erro, só retorna quando estiver conectado.
        """
        while True:
            try:
                print(f"Procurando anel em {self.address}...")
                self.client = BleakClient(self.address, disconnected_callback=self._handle_disconnect)
                
                # Tenta conectar 
                await self.client.connect()
                
                # Se passou daqui, CONECTAAAADO
                await self.client.start_notify(CMD_NOTIFY_CHAR_UUID, self._on_notification)
                print("CONECTADO! O anel está ao alcance.")
                return True # Sai do loop
                
            except Exception as e:
                # Se o anel estiver longe, vai cair aqui.
                print(f"Anel fora de alcance ou erro de conexão: {e}")
                print("Tentando novamente em 5 segundos...")
                await asyncio.sleep(5) # Espera um pouco antes de tentar de novo

    def _handle_disconnect(self, client):
        print("Desconectado! Sinalizando reconexão...")
        self.disconnected_event.set()
        
    async def disconnect(self):
        if self.client:
            await self._stop_sensors() # Segurança ao sair
            await self.client.disconnect()

    # =================================================================
    # CONFIGURAÇÕES
    # =================================================================
    
    async def set_system_time(self):
        if not self.client.is_connected: return
        now = datetime.now(timezone.utc)
        print(f"Sincronizando relógio: {now}")
        packet = set_time.set_time_packet(now) 
        await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, packet)

    async def set_heart_rate_monitoring(self, enabled=True, interval=5):
        if not self.client.is_connected: return
        print(f"Config. Monitoramento Offline: {enabled}, {interval}min")
        settings = hr_settings.HeartRateLogSettings(enabled=enabled, interval=interval)
        packet = hr_settings.hr_log_settings_packet(settings)
        await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, packet)

    # =================================================================
    # Recepção de Dados
    # =================================================================
    
    def _on_notification(self, sender, data):
        cmd = data[0]
        
        # Push de Passos
        if cmd == 0x73 and data[1] == 0x12:
            self.last_steps = (data[2] << 16) | (data[3] << 8) | data[4]
            
        # Resposta de Sensores (HR / SpO2)
        elif cmd == 0x69: # CMD_START_REAL_TIME (105)
            subtype = data[1]
            val = data[3]
            
            if val > 0:
                # Usando as constantes da API
                if subtype == real_time.RealTimeReading.HEART_RATE: # 1
                    self.hr_queue.put_nowait(val)
                elif subtype == real_time.RealTimeReading.SPO2: # 3
                    self.spo2_queue.put_nowait(val)

    # =================================================================
    # MEDIÇÃO EM TEMPO REAL
    # =================================================================

    async def get_heart_rate_series(self, samples_needed=5, max_retries=20):
        return await self._collect_sensor_data(
            sensor_type=real_time.RealTimeReading.HEART_RATE,
            queue=self.hr_queue,
            samples_needed=samples_needed,
            max_retries=max_retries,
            sensor_name="HR"
        )

    async def get_spo2_series(self, samples_needed=5, max_retries=20):
        return await self._collect_sensor_data(
            sensor_type=real_time.RealTimeReading.SPO2,
            queue=self.spo2_queue,
            samples_needed=samples_needed,
            max_retries=max_retries,
            sensor_name="SpO2"
        )

    # Método unico para evitar repetição de código
    async def _collect_sensor_data(self, sensor_type, queue, samples_needed, max_retries, sensor_name):
        if not self.client.is_connected: return []

        print(f"Iniciando coleta de {sensor_name} ({samples_needed} amostras)...")
        
        # 1. Limpa fila antiga
        while not queue.empty(): queue.get_nowait()

        # 2. Gera pacote START 
        cmd_start = real_time.get_start_packet(sensor_type)
        await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, cmd_start)

        valid_readings = []
        tries = 0

        try:
            while len(valid_readings) < samples_needed and tries < max_retries:
                try:
                    val = await asyncio.wait_for(queue.get(), timeout=2.0)
                    print(f"   -> {sensor_name} Leitura: {val}")
                    valid_readings.append(val)
                except asyncio.TimeoutError:
                    tries += 1
        finally:
            # Gera pacote STOP  (Segurança)
            print(f"Parando sensor {sensor_name}...")
            cmd_stop = real_time.get_stop_packet(sensor_type)
            await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, cmd_stop)

        return valid_readings

    async def _stop_sensors(self):
        """Desliga HR e SpO2 usando os pacotes da API"""
        try:
            stop_hr = real_time.get_stop_packet(real_time.RealTimeReading.HEART_RATE)
            stop_spo2 = real_time.get_stop_packet(real_time.RealTimeReading.SPO2)
            await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, stop_hr)
            await self.client.write_gatt_char(CMD_WRITE_CHAR_UUID, stop_spo2)
        except:
            pass

# =================================================================
# MAIN
# =================================================================
async def main():
    my_ring = ColmiPersistentClient("A8:BD:92:90:BB:DE") 
    
    try:
        while True:
            # TENTA CONECTAR (Fica preso aqui até conseguir)
            await my_ring.connect_with_retry()
            
            # SE CONECTOU, TENTA CONFIGURAR ALGUNS PONTOS, COMO O MONITORAMENTO DE ANEL E AJUSTE DO TEMPO
            try:
                my_ring.disconnected_event.clear() # Limpa alarme anterior
                await my_ring.set_system_time()
                await my_ring.set_heart_rate_monitoring(enabled=True, interval=5)
                
                # LOOP DE OPERAÇÃO (Enquanto estiver conectado)
                while True:
                    # Verifica se caiu a conexão antes de tentar operar
                    if my_ring.disconnected_event.is_set():
                        print("Detectada desconexão no loop principal. Reiniciando ciclo...")
                        break # Sai do loop interno, volta para o connect_with_retry

                    print("\n--- INICIANDO ROTINA ---")
                    
                    # HR
                    hr_values = await my_ring.get_heart_rate_series()
                    if hr_values: print(f"Média HR: {sum(hr_values)/len(hr_values):.1f} BPM")
                    
                    # Verifica conexão novamente
                    if my_ring.disconnected_event.is_set(): break
                    await asyncio.sleep(2)

                    # SpO2
                    spo2_values = await my_ring.get_spo2_series()
                    if spo2_values: print(f"Média SpO2: {sum(spo2_values)/len(spo2_values):.1f} %")

                    print(f"Passos acumulados: {my_ring.last_steps}")
                    
                    # Espera pelo próximo ciclo, mas fica atento à desconexão
                    print("Aguardando próximo ciclo (60s)")
                    
                    try:
                        await asyncio.wait_for(my_ring.disconnected_event.wait(), timeout=120)
                        print("Desconectou durante a espera!")
                        break
                    except asyncio.TimeoutError:
                        # Se deu timeout, é porque passaram 60s e continua conectado.
                        pass

            except Exception as e:
                print(f"Erro operacional: {e}")
                # Se der erro grave, força desconexão e reinicia o loop maior
                await my_ring.disconnect()
                await asyncio.sleep(2)

    except KeyboardInterrupt:
        print("\nParando pelo usuário.")
    finally:
        await my_ring.disconnect()

if __name__ == "__main__":
    asyncio.run(main())