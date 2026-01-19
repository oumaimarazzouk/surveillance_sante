import json
import time
from datetime import datetime, timedelta
from collections import deque
import paho.mqtt.client as mqtt
import statistics

class HealthDataAnalyzer:
    def __init__(self, broker_address="broker.hivemq.com", broker_port=1883):
        """
        Initialise l'analyseur de données de santé
        """
        self.broker_address = broker_address
        self.broker_port = broker_port
        
        client_id = f"analyzer_{int(time.time())}"
        self.client = mqtt.Client(client_id)
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        
        self.patient_history = {}
        self.history_size = 20
        
        self.thresholds = {
            "heart_rate": {
                "min": 60,
                "max": 100,
                "critical_min": 50,
                "critical_max": 120
            },
            "temperature": {
                "min": 36.1,
                "max": 37.5,
                "critical_min": 35.5,
                "critical_max": 38.5
            },
            "spo2": {
                "min": 95,
                "max": 100,
                "critical_min": 90,
                "critical_max": 100
            }
        }
        
        self.stats = {
            "total_alerts": 0,
            "critical_alerts": 0,
            "warning_alerts": 0,
            "patients_monitored": set(),
            "total_measurements": 0
        }
        
        print("Analyseur de santé initialisé")
        print(f"Broker: {broker_address}:{broker_port}")
    
    def on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            print("Analyseur connecté au broker MQTT")
            self.client.subscribe("health/+/all")
            print("Abonné aux données de tous les patients")
            print("Topic: health/+/all")
        else:
            print(f"Echec de connexion, code: {rc}")
    
    def on_message(self, client, userdata, msg):
        try:
            data = json.loads(msg.payload.decode())
            patient_id = data.get("patient_id")
            
            if patient_id:
                self.stats["patients_monitored"].add(patient_id)
                self.stats["total_measurements"] += 1
                self.process_patient_data(patient_id, data)
        except json.JSONDecodeError as e:
            print(f"Erreur de décodage JSON: {e}")
        except Exception as e:
            print(f"Erreur de traitement du message: {e}")
    
    def initialize_patient_history(self, patient_id):
        if patient_id not in self.patient_history:
            self.patient_history[patient_id] = {
                "heart_rate": deque(maxlen=self.history_size),
                "temperature": deque(maxlen=self.history_size),
                "spo2": deque(maxlen=self.history_size),
                "timestamps": deque(maxlen=self.history_size),
                "last_alert": None,
                "alert_count": 0
            }
            print(f"Nouveau patient détecté: {patient_id}")
    
    def process_patient_data(self, patient_id, data):
        self.initialize_patient_history(patient_id)
        
        history = self.patient_history[patient_id]
        history["heart_rate"].append(data["heart_rate"])
        history["temperature"].append(data["temperature"])
        history["spo2"].append(data["spo2"])
        history["timestamps"].append(data["timestamp"])
        
        anomalies = self.detect_anomalies(patient_id, data)
        
        if anomalies:
            self.generate_alert(patient_id, data, anomalies)
        
        self.display_patient_stats(patient_id, data, anomalies)
    
    def detect_anomalies(self, patient_id, current_data):
        anomalies = []
        
        hr = current_data["heart_rate"]
        if hr < self.thresholds["heart_rate"]["critical_min"]:
            anomalies.append({
                "type": "heart_rate",
                "severity": "CRITIQUE",
                "value": hr,
                "message": f"Bradycardie sévère ({hr} bpm)"
            })
        elif hr > self.thresholds["heart_rate"]["critical_max"]:
            anomalies.append({
                "type": "heart_rate",
                "severity": "CRITIQUE",
                "value": hr,
                "message": f"Tachycardie sévère ({hr} bpm)"
            })
        elif hr < self.thresholds["heart_rate"]["min"]:
            anomalies.append({
                "type": "heart_rate",
                "severity": "ATTENTION",
                "value": hr,
                "message": f"Fréquence cardiaque basse ({hr} bpm)"
            })
        elif hr > self.thresholds["heart_rate"]["max"]:
            anomalies.append({
                "type": "heart_rate",
                "severity": "ATTENTION",
                "value": hr,
                "message": f"Fréquence cardiaque élevée ({hr} bpm)"
            })
        
        temp = current_data["temperature"]
        if temp < self.thresholds["temperature"]["critical_min"]:
            anomalies.append({
                "type": "temperature",
                "severity": "CRITIQUE",
                "value": temp,
                "message": f"Hypothermie sévère ({temp} C)"
            })
        elif temp > self.thresholds["temperature"]["critical_max"]:
            anomalies.append({
                "type": "temperature",
                "severity": "CRITIQUE",
                "value": temp,
                "message": f"Hyperthermie sévère ({temp} C)"
            })
        elif temp < self.thresholds["temperature"]["min"]:
            anomalies.append({
                "type": "temperature",
                "severity": "ATTENTION",
                "value": temp,
                "message": f"Température basse ({temp} C)"
            })
        elif temp > self.thresholds["temperature"]["max"]:
            anomalies.append({
                "type": "temperature",
                "severity": "ATTENTION",
                "value": temp,
                "message": f"Température élevée ({temp} C)"
            })
        
        spo2 = current_data["spo2"]
        if spo2 < self.thresholds["spo2"]["critical_min"]:
            anomalies.append({
                "type": "spo2",
                "severity": "CRITIQUE",
                "value": spo2,
                "message": f"Hypoxémie sévère ({spo2} %)"
            })
        elif spo2 < self.thresholds["spo2"]["min"]:
            anomalies.append({
                "type": "spo2",
                "severity": "ATTENTION",
                "value": spo2,
                "message": f"Saturation en oxygène basse ({spo2} %)"
            })
        
        history = self.patient_history[patient_id]
        if len(history["heart_rate"]) >= 5:
            anomalies.extend(self.detect_trends(patient_id))
        
        return anomalies
    
    def detect_trends(self, patient_id):
        history = self.patient_history[patient_id]
        trend_anomalies = []
        
        recent_temps = list(history["temperature"])[-5:]
        if len(recent_temps) == 5:
            if all(recent_temps[i] < recent_temps[i + 1] for i in range(4)):
                increase = recent_temps[-1] - recent_temps[0]
                if increase > 1.0:
                    trend_anomalies.append({
                        "type": "temperature_trend",
                        "severity": "ATTENTION",
                        "value": recent_temps[-1],
                        "message": f"Température en hausse (+{increase:.1f} C)"
                    })
        
        recent_spo2 = list(history["spo2"])[-5:]
        if len(recent_spo2) == 5:
            if all(recent_spo2[i] > recent_spo2[i + 1] for i in range(4)):
                decrease = recent_spo2[0] - recent_spo2[-1]
                if decrease > 3:
                    trend_anomalies.append({
                        "type": "spo2_trend",
                        "severity": "ATTENTION",
                        "value": recent_spo2[-1],
                        "message": f"SpO2 en baisse (-{decrease} %)"
                    })
        
        recent_hr = list(history["heart_rate"])[-5:]
        if len(recent_hr) == 5:
            std_dev = statistics.stdev(recent_hr)
            if std_dev > 15:
                trend_anomalies.append({
                    "type": "heart_rate_variability",
                    "severity": "ATTENTION",
                    "value": recent_hr[-1],
                    "message": f"Variabilité cardiaque excessive (écart-type {std_dev:.1f})"
                })
        
        return trend_anomalies
    
    def generate_alert(self, patient_id, data, anomalies):
        history = self.patient_history[patient_id]
        
        if history["last_alert"]:
            try:
                last_alert_time = datetime.fromisoformat(history["last_alert"])
                if datetime.now() - last_alert_time < timedelta(seconds=30):
                    return
            except:
                pass
        
        max_severity = "ATTENTION"
        if any(a["severity"] == "CRITIQUE" for a in anomalies):
            max_severity = "CRITIQUE"
        
        alert = {
            "patient_id": patient_id,
            "timestamp": data["timestamp"],
            "severity": max_severity,
            "anomalies": anomalies,
            "vital_signs": {
                "heart_rate": data["heart_rate"],
                "temperature": data["temperature"],
                "spo2": data["spo2"]
            }
        }
        
        self.client.publish(f"health/alerts/{patient_id}", json.dumps(alert), qos=1)
        self.display_alert(alert)
        
        history["last_alert"] = data["timestamp"]
        history["alert_count"] += 1
        self.stats["total_alerts"] += 1
        if max_severity == "CRITIQUE":
            self.stats["critical_alerts"] += 1
        else:
            self.stats["warning_alerts"] += 1
    
    def display_alert(self, alert):
        print("\n" + "=" * 70)
        print(f"ALERTE {alert['severity']} - Patient {alert['patient_id']}")
        print("=" * 70)
        
        timestamp = datetime.fromisoformat(alert["timestamp"]).strftime("%H:%M:%S")
        print(f"Horodatage: {timestamp}")
        
        print("Signes vitaux:")
        vs = alert["vital_signs"]
        print(f"  Frequence cardiaque: {vs['heart_rate']} bpm")
        print(f"  Temperature: {vs['temperature']} C")
        print(f"  SpO2: {vs['spo2']} %")
        
        print("Anomalies:")
        for i, a in enumerate(alert["anomalies"], 1):
            print(f"  {i}. [{a['severity']}] {a['message']}")
        
        print("=" * 70)
    
    def display_patient_stats(self, patient_id, current_data, anomalies):
        history = self.patient_history[patient_id]
        
        if len(history["heart_rate"]) >= 3:
            n = min(10, len(history["heart_rate"]))
            avg_hr = statistics.mean(list(history["heart_rate"])[-n:])
            avg_temp = statistics.mean(list(history["temperature"])[-n:])
            avg_spo2 = statistics.mean(list(history["spo2"])[-n:])
            
            status = "CRITIQUE" if any(a["severity"] == "CRITIQUE" for a in anomalies) else \
                     "ATTENTION" if anomalies else "NORMAL"
            
            timestamp = datetime.fromisoformat(current_data["timestamp"]).strftime("%H:%M:%S")
            print(f"[{timestamp}] Patient {patient_id} - {status}")
            print(f"  Actuel: HR={current_data['heart_rate']} | T={current_data['temperature']} | SpO2={current_data['spo2']}")
            print(f"  Moyenne {n}: HR={avg_hr:.1f} | T={avg_temp:.1f} | SpO2={avg_spo2:.1f}")
            print("-" * 70)
    
    def connect(self):
        try:
            print(f"Connexion au broker {self.broker_address}...")
            self.client.connect(self.broker_address, self.broker_port, 60)
            self.client.loop_start()
            time.sleep(2)
            return True
        except Exception as e:
            print(f"Erreur de connexion: {e}")
            return False
    
    def disconnect(self):
        self.client.loop_stop()
        self.client.disconnect()
    
    def run(self):
        if not self.connect():
            return
        
        print("SYSTEME D'ANALYSE ET D'ALERTES DEMARRE")
        print("En attente des donnees...")
        
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("Arret de l'analyseur")
        finally:
            self.disconnect()


if __name__ == "__main__":
    print("SYSTEME DE SURVEILLANCE DE SANTE IoT")
    print("Analyseur de Donnees et Generateur d'Alertes")
    
    analyzer = HealthDataAnalyzer()
    analyzer.run()

