"""
Gestionnaire de Base de Données pour le Système IoT de Santé
Stocke toutes les données dans SQLite pour analyse historique
"""

import sqlite3
import json
import time
from datetime import datetime, timedelta
import paho.mqtt.client as mqtt
import os

class HealthDatabaseManager:
    def __init__(self, db_path="health_data.db", broker_address="broker.hivemq.com"):
        """
        Initialise le gestionnaire de base de données
        
        Args:
            db_path: Chemin vers le fichier de base de données
            broker_address: Adresse du broker MQTT
        """
        self.db_path = db_path
        self.broker_address = broker_address
        self.broker_port = 1883
        
        # Initialiser la base de données
        self.init_database()
        
        # Client MQTT
        client_id = f"db_manager_{int(time.time())}"
        self.client = mqtt.Client(client_id)
        self.client.on_connect = self.on_connect
        self.client.on_message = self.on_message
        
        # Statistiques
        self.stats = {
            "records_saved": 0,
            "alerts_saved": 0,
            "last_save": None
        }
        
        print("Gestionnaire de base de données initialisé")
        print(f"Base de données: {self.db_path}")
        print(f"Broker MQTT: {self.broker_address}")
    
    def init_database(self):
        """Crée les tables de la base de données"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Table des mesures de santé
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS measurements (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                patient_id TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                heart_rate INTEGER,
                temperature REAL,
                spo2 INTEGER,
                patient_state TEXT,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Table des alertes
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS alerts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                patient_id TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                severity TEXT NOT NULL,
                anomalies TEXT,
                heart_rate INTEGER,
                temperature REAL,
                spo2 INTEGER,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Index pour recherches rapides
        cursor.execute('''
            CREATE INDEX IF NOT EXISTS idx_patient_timestamp 
            ON measurements(patient_id, timestamp)
        ''')
        
        cursor.execute('''
            CREATE INDEX IF NOT EXISTS idx_alert_patient 
            ON alerts(patient_id, severity)
        ''')
        
        conn.commit()
        conn.close()
        
        print("Base de données initialisée avec succès")
        self.display_db_stats()
    
    def on_connect(self, client, userdata, flags, rc):
        """Callback lors de la connexion au broker"""
        if rc == 0:
            print("Gestionnaire BD connecté au broker MQTT")
            # S'abonner aux données et alertes
            self.client.subscribe("health/+/all")
            self.client.subscribe("health/alerts/#")
            print("Abonné aux topics MQTT")
        else:
            print(f"Échec de connexion, code: {rc}")
    
    def on_message(self, client, userdata, msg):
        """Callback lors de la réception d'un message"""
        try:
            data = json.loads(msg.payload.decode())
            
            if "alerts" in msg.topic:
                self.save_alert(data)
            else:
                self.save_measurement(data)
                
        except json.JSONDecodeError as e:
            print(f"Erreur de décodage JSON: {e}")
        except Exception as e:
            print(f"Erreur de traitement: {e}")
    
    def save_measurement(self, data):
        """Sauvegarde une mesure dans la base de données"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        try:
            cursor.execute('''
                INSERT INTO measurements 
                (patient_id, timestamp, heart_rate, temperature, spo2, patient_state)
                VALUES (?, ?, ?, ?, ?, ?)
            ''', (
                data.get('patient_id'),
                data.get('timestamp'),
                data.get('heart_rate'),
                data.get('temperature'),
                data.get('spo2'),
                data.get('patient_state', 'normal')
            ))
            
            conn.commit()
            self.stats["records_saved"] += 1
            self.stats["last_save"] = datetime.now().isoformat()
            
            if self.stats["records_saved"] % 10 == 0:
                print(f"{self.stats['records_saved']} mesures enregistrées")
            
        except Exception as e:
            print(f"Erreur de sauvegarde: {e}")
        finally:
            conn.close()
    
    def save_alert(self, alert):
        """Sauvegarde une alerte dans la base de données"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        try:
            # Convertir les anomalies en JSON
            anomalies_json = json.dumps(alert.get('anomalies', []))
            vital_signs = alert.get('vital_signs', {})
            
            cursor.execute('''
                INSERT INTO alerts 
                (patient_id, timestamp, severity, anomalies, 
                 heart_rate, temperature, spo2)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            ''', (
                alert.get('patient_id'),
                alert.get('timestamp'),
                alert.get('severity'),
                anomalies_json,
                vital_signs.get('heart_rate'),
                vital_signs.get('temperature'),
                vital_signs.get('spo2')
            ))
            
            conn.commit()
            self.stats["alerts_saved"] += 1
            
            print(f"Alerte sauvegardée: {alert['patient_id']} - {alert['severity']}")
            
        except Exception as e:
            print(f"Erreur de sauvegarde d'alerte: {e}")
        finally:
            conn.close()
    
    def display_db_stats(self):
        """Affiche les statistiques de la base de données"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Compter les mesures
        cursor.execute('SELECT COUNT(*) FROM measurements')
        total_measurements = cursor.fetchone()[0]
        
        # Compter les alertes
        cursor.execute('SELECT COUNT(*) FROM alerts')
        total_alerts = cursor.fetchone()[0]
        
        # Patients uniques
        cursor.execute('SELECT COUNT(DISTINCT patient_id) FROM measurements')
        unique_patients = cursor.fetchone()[0]
        
        # Taille de la base de données
        db_size = os.path.getsize(self.db_path) / 1024  # En KB
        
        conn.close()
        
        print("\n" + "="*60)
        print("STATISTIQUES DE LA BASE DE DONNÉES")
        print("="*60)
        print(f"Fichier: {self.db_path}")
        print(f"Taille: {db_size:.2f} KB")
        print(f"Mesures totales: {total_measurements}")
        print(f"Alertes totales: {total_alerts}")
        print(f"Patients uniques: {unique_patients}")
        print("="*60 + "\n")
    
    def get_patient_summary(self, patient_id, hours=24):
        """Obtient un résumé des données d'un patient"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Calculer la date de début
        start_time = (datetime.now() - timedelta(hours=hours)).isoformat()
        
        # Moyennes
        cursor.execute('''
            SELECT 
                AVG(heart_rate) as avg_hr,
                MIN(heart_rate) as min_hr,
                MAX(heart_rate) as max_hr,
                AVG(temperature) as avg_temp,
                MIN(temperature) as min_temp,
                MAX(temperature) as max_temp,
                AVG(spo2) as avg_spo2,
                MIN(spo2) as min_spo2,
                MAX(spo2) as max_spo2,
                COUNT(*) as total_measurements
            FROM measurements
            WHERE patient_id = ? AND timestamp > ?
        ''', (patient_id, start_time))
        
        stats = cursor.fetchone()
        
        # Alertes
        cursor.execute('''
            SELECT severity, COUNT(*) as count
            FROM alerts
            WHERE patient_id = ? AND timestamp > ?
            GROUP BY severity
        ''', (patient_id, start_time))
        
        alerts = dict(cursor.fetchall())
        
        conn.close()
        
        if stats and stats[9] > 0:
            return {
                "patient_id": patient_id,
                "period_hours": hours,
                "measurements": stats[9],
                "heart_rate": {
                    "avg": round(stats[0], 1) if stats[0] else 0,
                    "min": stats[1],
                    "max": stats[2]
                },
                "temperature": {
                    "avg": round(stats[3], 2) if stats[3] else 0,
                    "min": stats[4],
                    "max": stats[5]
                },
                "spo2": {
                    "avg": round(stats[6], 1) if stats[6] else 0,
                    "min": stats[7],
                    "max": stats[8]
                },
                "alerts": alerts
            }
        return None
    
    def export_to_csv(self, output_file="health_export.csv"):
        """Exporte les données en CSV"""
        import csv
        
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT patient_id, timestamp, heart_rate, temperature, spo2, patient_state
            FROM measurements
            ORDER BY timestamp DESC
        ''')
        
        rows = cursor.fetchall()
        conn.close()
        
        with open(output_file, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(['Patient ID', 'Timestamp', 'Heart Rate', 'Temperature', 'SpO2', 'State'])
            writer.writerows(rows)
        
        print(f"Données exportées vers {output_file}")
        return output_file
    
    def connect(self):
        """Connecte au broker MQTT"""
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
        """Déconnecte du broker MQTT"""
        self.client.loop_stop()
        self.client.disconnect()
    
    def run(self):
        """Démarre le gestionnaire de base de données"""
        if not self.connect():
            return
        
        print("\n" + "="*60)
        print("GESTIONNAIRE DE BASE DE DONNÉES DÉMARRÉ")
        print("="*60)
        print("En attente des données...")
        print("Appuyez sur Ctrl+C pour arrêter")
        print("="*60 + "\n")
        
        try:
            last_stats_time = time.time()
            
            while True:
                time.sleep(1)
                
                # Afficher les stats toutes les 60 secondes
                if time.time() - last_stats_time >= 60:
                    self.display_db_stats()
                    last_stats_time = time.time()
                    
        except KeyboardInterrupt:
            print("\n\nArrêt du gestionnaire de base de données...")
            self.display_db_stats()
            
            # Proposer l'export
            choice = input("\nExporter les données en CSV ? (o/n): ").strip().lower()
            if choice == 'o':
                self.export_to_csv()
            
        finally:
            self.disconnect()
            print("Gestionnaire arrêté")


def analyze_database(db_path="health_data.db"):
    """Fonction d'analyse de la base de données"""
    if not os.path.exists(db_path):
        print(f"Base de données introuvable: {db_path}")
        return
    
    manager = HealthDatabaseManager(db_path)
    
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    
    # Liste des patients
    cursor.execute('SELECT DISTINCT patient_id FROM measurements')
    patients = [row[0] for row in cursor.fetchall()]
    conn.close()
    
    print("\n" + "="*60)
    print("ANALYSE DES DONNÉES DE SANTÉ")
    print("="*60)
    
    for patient_id in patients:
        summary = manager.get_patient_summary(patient_id, hours=24)
        if summary:
            print(f"\nPatient: {patient_id}")
            print(f"   Mesures (24h): {summary['measurements']}")
            print(f"   FC: {summary['heart_rate']['avg']} bpm "
                  f"({summary['heart_rate']['min']}-{summary['heart_rate']['max']})")
            print(f"   Temp: {summary['temperature']['avg']}°C "
                  f"({summary['temperature']['min']}-{summary['temperature']['max']})")
            print(f"   SpO2: {summary['spo2']['avg']}% "
                  f"({summary['spo2']['min']}-{summary['spo2']['max']})")
            
            if summary['alerts']:
                print(f"   Alertes:")
                for severity, count in summary['alerts'].items():
                    print(f"      {severity}: {count}")
    
    print("\n" + "="*60)


if __name__ == "__main__":
    import sys
    
    print("\n" + "="*60)
    print("SYSTÈME DE GESTION DE BASE DE DONNÉES IoT SANTÉ")
    print("="*60 + "\n")
    
    print("OPTIONS:")
    print("1. Démarrer l'enregistrement des données")
    print("2. Analyser la base de données existante")
    print("3. Exporter les données en CSV")
    print("4. Quitter")
    print("="*60)
    
    choice = input("\nChoisissez une option (1-4): ").strip()
    
    if choice == "1":
        db_manager = HealthDatabaseManager()
        db_manager.run()
    
    elif choice == "2":
        analyze_database()
    
    elif choice == "3":
        db_manager = HealthDatabaseManager()
        output_file = input("Nom du fichier CSV [health_export.csv]: ").strip()
        if not output_file:
            output_file = "health_export.csv"
        db_manager.export_to_csv(output_file)
    
    elif choice == "4":
        print("\nAu revoir!")
    
    else:
        print("\nOption invalide")

