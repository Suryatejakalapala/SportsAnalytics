from dotenv import load_dotenv
import os

load_dotenv()

API_KEY = os.getenv('API_KEY')
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS')
SCHEMA_REGISTRY_URL = os.getenv('SCHEMA_REGISTRY_URL')
API_URL = 'https://v3.football.api-sports.io'
TOPICS = {
    'scores': 'match_scores',
    'events': 'match_events'
}