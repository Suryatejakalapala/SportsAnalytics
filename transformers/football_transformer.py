def extract_match_score(fixture):
    return {
        "fixture_id": fixture['fixture']['id'],
        "home_team":  fixture['teams']['home']['name'],
        "away_team":  fixture['teams']['away']['name'],
        "home_goals": fixture['goals']['home'],
        "away_goals": fixture['goals']['away'],
        "minute":     fixture['fixture']['status']['elapsed'],
        "status":     fixture['fixture']['status']['short']
    }

def extract_match_events(fixture):
    fixture_id = fixture['fixture']['id']
    events = []
    for event in fixture.get('events', []):
        events.append({
            "fixture_id":   fixture_id,
            "minute":       event['time']['elapsed'],
            "team":         event['team']['name'],
            "player":       event['player']['name'],
            "event_type":   event['type'],
            "event_detail": event['detail']
        })
    return events