
import random
import time
import json
from datetime import datetime
import paho.mqtt.client as mqtt

class HealthSensorsSimulator:
    def __init__(self, patient_id, broker_address="broker.hivemq.com", broker_port=1883):
        """
        Initialise le simulateur de capteurs
        
        Args:
            patient_id: Identifiant unique du patient (ex: P001)
            broker_address: Adresse du broker MQTT
            broker_port: Port du broker MQTT
        """
        self.patient_id = patient_id
        self.broker_address = broker_address
        self.broker_port = broker_port
        
        # Initialisation du client MQTT avec un ID unique
        client_id = f"patient_{patient_id}_{int(time.time())}"
        self.client = mqtt.Client(client_id)
        self.client.on_connect = self.on_connect
        self.client.on_disconnect = self.on_disconnect
        
        # Paramètres vitaux de base
        self.base_heart_rate = 75
        self.base_temperature = 37.0
        self.base_spo2 = 98
        
        # État actuel du patient
        self.patient_state = "normal"
        
        print(f"Simulateur créé pour Patient {patient_id}")
        print(f"Broker MQTT: {broker_address}:{broker_port}")
        
    def on_connect(self, client, userdata, flags, rc):
        """Callback lors de la connexion au broker"""
        if rc == 0:
            print(f"Patient {self.patient_id} connecté au broker MQTT")
        else:
            print(f"Echec de connexion, code erreur: {rc}")
            if rc == 1:
                print("Erreur: Version de protocole incorrecte")
            elif rc == 2:
                print("Erreur: Identifiant client rejeté")
            elif rc == 3:
                print("Erreur: Serveur indisponible")
            elif rc == 4:
                print("Erreur: Nom d'utilisateur/mot de passe incorrect")
            elif rc == 5:
                print("Erreur: Non autorisé")
    
    def on_disconnect(self, client, userdata, rc):
        """Callback lors de la déconnexion"""
        if rc != 0:
            print(f"Patient {self.patient_id} déconnecté de manière inattendue")
        else:
            print(f"Patient {self.patient_id} déconnecté du broker")
    
    def simulate_heart_rate(self):
        """Simule la fréquence cardiaque (40-200 bpm)"""
        if self.patient_state == "stress":
            base = 110
        elif self.patient_state == "repos":
            base = 60
        elif self.patient_state == "exercice":
            base = 130
        else:
            base = self.base_heart_rate
        
        variation = random.uniform(-5, 5)
        anomaly = random.choices([0, random.uniform(20, 40)], weights=[0.95, 0.05])[0]
        
        heart_rate = base + variation + anomaly
        return max(40, min(200, round(heart_rate)))
    
    def simulate_temperature(self):
        """Simule la température corporelle (35-42°C)"""
        if self.patient_state == "fièvre":
            base = 38.5
        elif self.patient_state == "hypothermie":
            base = 35.5
        else:
            base = self.base_temperature
        
        variation = random.uniform(-0.3, 0.3)
        anomaly = random.choices([0, random.uniform(1.0, 2.5)], weights=[0.97, 0.03])[0]
        
        temperature = base + variation + anomaly
        return round(max(35, min(42, temperature)), 1)
    
    def simulate_spo2(self):
        """Simule la saturation en oxygène (85-100%)"""
        if self.patient_state == "hypoxie":
            base = 88
        elif self.patient_state == "exercice":
            base = 96
        else:
            base = self.base_spo2
        
        variation = random.uniform(-1, 1)
        anomaly = random.choices([0, random.uniform(-10, -5)], weights=[0.96, 0.04])[0]
        
        spo2 = base + variation + anomaly
        return max(85, min(100, round(spo2)))
    
    def generate_sensor_data(self):
        """Génère un ensemble complet de données de capteurs"""
        return {
            "patient_id": self.patient_id,
            "timestamp": datetime.now().isoformat(),
            "heart_rate": self.simulate_heart_rate(),
            "temperature": self.simulate_temperature(),
            "spo2": self.simulate_spo2(),
            "patient_state": self.patient_state
        }
    
    def publish_data(self, data):
        """Publie les données sur les topics MQTT"""
        topics = {
            "heart_rate": f"health/{self.patient_id}/heart_rate",
            "temperature": f"health/{self.patient_id}/temperature",
            "spo2": f"health/{self.patient_id}/spo2",
            "all": f"health/{self.patient_id}/all"
        }
        
        try:
            self.client.publish(
                topics["heart_rate"],
                json.dumps({"value": data["heart_rate"], "timestamp": data["timestamp"]}),
                qos=0
            )
            self.client.publish(
                topics["temperature"],
                json.dumps({"value": data["temperature"], "timestamp": data["timestamp"]}),
                qos=0
            )
            self.client.publish(
                topics["spo2"],
                json.dumps({"value": data["spo2"], "timestamp": data["timestamp"]}),
                qos=0
            )
            self.client.publish(topics["all"], json.dumps(data), qos=0)
        except Exception as e:
            print(f"Erreur lors de la publication: {e}")
    
    def change_patient_state(self, new_state):
        """Change l'état du patient"""
        valid_states = ["normal", "stress", "repos", "fièvre", "hypoxie", "hypothermie", "exercice"]
        if new_state in valid_states:
            old_state = self.patient_state
            self.patient_state = new_state
            print(f"Etat du patient {self.patient_id}: {old_state} -> {new_state}")
    
    def connect(self):
        """Connecte au broker MQTT"""
        try:
            print(f"Connexion au broker {self.broker_address}...")
            self.client.connect(self.broker_address, self.broker_port, 60)
            self.client.loop_start()
            time.sleep(2)
            return True
        except Exception as e:
            print(f"Erreur de connexion au broker: {e}")
            return False
    
    def disconnect(self):
        """Déconnecte du broker MQTT"""
        self.client.loop_stop()
        self.client.disconnect()
    
    def run(self, duration_seconds=None, interval_seconds=5):
        """Démarre la simulation"""
        if not self.connect():
            print("Impossible de démarrer la simulation")
            return
        
        start_time = time.time()
        measurement_count = 0
        
        try:
            while True:
                data = self.generate_sensor_data()
                self.publish_data(data)
                measurement_count += 1
                
                print(f"Mesure #{measurement_count} - Patient {self.patient_id}")
                print(f"Frequence cardiaque: {data['heart_rate']} bpm")
                print(f"Temperature: {data['temperature']} C")
                print(f"SpO2: {data['spo2']} %")
                print(f"Etat: {data['patient_state']}")
                print("-" * 60)
                
                if duration_seconds and time.time() - start_time >= duration_seconds:
                    break
                
                if random.random() < 0.05:
                    self.change_patient_state(
                        random.choice(["normal", "stress", "fièvre", "hypoxie", "repos"])
                    )
                
                time.sleep(interval_seconds)
        finally:
            self.disconnect()


def simulate_multiple_patients(num_patients=3, interval=5, broker="broker.hivemq.com"):
    """Simule plusieurs patients simultanément"""
    import threading
    
    simulators = []
    threads = []
    
    for i in range(1, num_patients + 1):
        simulator = HealthSensorsSimulator(f"P{i:03d}", broker)
        simulators.append(simulator)
        
        t = threading.Thread(
            target=simulator.run,
            args=(None, interval),
            daemon=True
        )
        threads.append(t)
        t.start()
        time.sleep(1)
    
    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        for s in simulators:
            s.disconnect()


if __name__ == "__main__":
    broker_address = "broker.hivemq.com"
    
    print("SYSTEME DE SURVEILLANCE DE SANTE IoT")
    print("Simulateur de Capteurs Medicaux")
    
    print("1. Simuler un patient")
    print("2. Simuler plusieurs patients")
    print("3. Quitter")
    
    choice = input("Choisissez une option: ").strip()
    
    if choice == "1":
        pid = input("ID du patient [P001]: ").strip() or "P001"
        interval = input("Intervalle en secondes [5]: ").strip()
        interval = int(interval) if interval.isdigit() else 5
        
        sim = HealthSensorsSimulator(pid, broker_address)
        sim.run(interval_seconds=interval)
    
    elif choice == "2":
        num = input("Nombre de patients [3]: ").strip()
        num = int(num) if num.isdigit() else 3
        interval = input("Intervalle en secondes [5]: ").strip()
        interval = int(interval) if interval.isdigit() else 5
        
        simulate_multiple_patients(num, interval, broker_address)
