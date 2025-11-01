import requests

api_key = ""
agent_id = ""

url = f"https://api.elevenlabs.io/v1/convai/agents/{agent_id}"

headers = {
    "xi-api-key": api_key
}

try:
    response = requests.get(url, headers=headers)
    
    if response.status_code == 200:
        print("Success!")
        print(response.json())
    else:
        print(f"Error: {response.status_code}")
        print(response.text)
        
except requests.exceptions.RequestException as e:
    print(f"Request failed: {e}")