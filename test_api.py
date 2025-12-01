import requests
import time
import os

# --- Configuration ---
# NOTE: The API Gateway is exposed on port 8000 on the Pi 5's host IP.
# Since this script runs on the host OS of the Pi 5, we use 'localhost'.
API_URL = "http://localhost:8000/upload/frame/pi_test_client"
IMAGE_PATH = "test_frame.jpg"

def run_test_upload():
    """Uploads a single dummy image to the API Gateway."""
    
    if not os.path.exists(IMAGE_PATH):
        print(f"ERROR: Dummy image not found at {IMAGE_PATH}. Please create it.")
        return

    print(f"--- Starting API Test Upload ({time.strftime('%H:%M:%S')}) ---")
    
    try:
        # Open the image file
        with open(IMAGE_PATH, 'rb') as f:
            files = {'file': (IMAGE_PATH, f, 'image/jpeg')}
            
            # Send the POST request
            response = requests.post(API_URL, files=files)
            
            # Check the response status
            if response.status_code == 200:
                print("✅ Success: Image uploaded successfully.")
                print(f"   API Response: {response.json()}")
            else:
                print(f"❌ Failure: API returned status code {response.status_code}")
                print(f"   Response Text: {response.text}")
                
    except requests.exceptions.ConnectionError:
        print("❌ Connection Error: Could not connect to the API Gateway.")
        print("   Ensure Docker services (api_gateway) are running.")
    except Exception as e:
        print(f"❌ An unexpected error occurred: {e}")

if __name__ == "__main__":
    run_test_upload()
