import requests

url = "https://api.elevenlabs.io/v1/convai/agents/create"
ELEVENLABS_API_KEY=""

headers = {
    "xi-api-key": "",
    "Content-Type": "application/json"
}

data = {
    "conversation_config": {}
}

response = requests.post(url, headers=headers, json=data)

print(f"Status Code: {response.status_code}")
print(f"Response: {response.json()}")