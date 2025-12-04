import sqlite3

DATABASE_NAME = 'dca_hub.db'

def setup_database():
    """Connects to or creates the SQLite database and initializes all three tables."""
    try:
        conn = sqlite3.connect(DATABASE_NAME)
        cursor = conn.cursor()

        # 1. CameraHealth Table (Current Status Snapshot - Primary Key: CameraID)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS CameraHealth (
                CameraID TEXT PRIMARY KEY,
                HardwareModel TEXT NOT NULL,
                LastCheckIn DATETIME,
                HW_Status TEXT,
                SW_Version TEXT,
                Processing_Lag INTEGER,
                StatusMessage TEXT
            )
        ''')

        # 2. EventLog Table (Historical Motion/Capture Events - Primary Key: EventID)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS EventLog (
                EventID INTEGER PRIMARY KEY AUTOINCREMENT,
                Timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                CameraID TEXT NOT NULL,
                CameraType TEXT NOT NULL,
                TriggerSource TEXT NOT NULL,
                CaptureType TEXT NOT NULL,
                FilePath TEXT NOT NULL,
                Classification TEXT,
                KeyFramePath TEXT,
                ActionTriggered BOOLEAN,
                FOREIGN KEY (CameraID) REFERENCES CameraHealth(CameraID)
            )
        ''')

        # 3. ActionLog Table (Detailed Tracking of Actions Taken - Foreign Key: EventID)
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS ActionLog (
                ActionID INTEGER PRIMARY KEY AUTOINCREMENT,
                EventID INTEGER NOT NULL,
                ActionTime DATETIME DEFAULT CURRENT_TIMESTAMP,
                ActionType TEXT NOT NULL,
                Destination TEXT,
                NewFilePath TEXT,
                Status TEXT,
                FOREIGN KEY (EventID) REFERENCES EventLog(EventID)
            )
        ''')
        
        conn.commit()
        print(f"✅ Database '{DATABASE_NAME}' setup complete. Tables initialized: CameraHealth, EventLog, ActionLog.")
        
        # Optionally, insert initial camera IDs for dashboard readiness
        # You would run this only once, or adjust it based on your actual initial camera list
        initial_cameras = [
            ('RCameraT1', 'Pi Zero W/v2 Cam'),
            ('RCameraT2', 'Pi Zero W/v2 Cam'),
            # You can add more initial cameras here
        ]
        
        for cam_id, model in initial_cameras:
            try:
                cursor.execute("INSERT INTO CameraHealth (CameraID, HardwareModel, StatusMessage) VALUES (?, ?, ?)", 
                               (cam_id, model, 'Offline/Initial Setup'))
            except sqlite3.IntegrityError:
                # This handles attempting to insert a CameraID that already exists
                pass 
        
        conn.commit()
        print("✅ Initial camera IDs inserted into CameraHealth table.")

    except sqlite3.Error as e:
        print(f"❌ Database error: {e}")
    finally:
        if conn:
            conn.close()

if __name__ == '__main__':
    setup_database()
