import threading
from producers.football_producer import produce_live_data
from consumers.football_consumer import consume_scores, consume_events

if __name__ == "__main__":
    # run producer
    produce_live_data()

    # run consumers in separate threads
    scores_thread = threading.Thread(target=consume_scores)
    events_thread = threading.Thread(target=consume_events)

    scores_thread.start()
    events_thread.start()

    scores_thread.join()
    events_thread.join()