import time
import random
import logging
from pykafka import KafkaClient
from pykafka.exceptions import KafkaException

logger = logging.getLogger(__name__)

class KafkaWrapper:
    def __init__(self, hostname, topic):
        self.hostname = hostname
        self.topic = topic
        self.client = None
        self.consumer = None
        self.producer = None # Added for the Receiver service
        self.connect()

    def connect(self):
        """Infinite loop: will keep trying to connect"""
        while True:
            logger.debug("Trying to connect to Kafka...")
            if self.make_client():
                # We try to make both a consumer and producer. 
                # If one fails, it will loop and try again.
                self.make_consumer()
                self.make_producer()
                break
            
            # Sleeps for a random amount of time (0.5 to 1.5s) to prevent spamming
            time.sleep(random.randint(500, 1500) / 1000)

    def make_client(self):
        if self.client is not None:
            return True
        try:
            self.client = KafkaClient(hosts=self.hostname)
            logger.info("Kafka client created!")
            return True
        except KafkaException as e:
            logger.warning(f"Kafka error when making client: {e}")
            self.client = None
            self.consumer = None
            self.producer = None
            return False

    def make_consumer(self):
        if self.consumer is not None:
            return True
        if self.client is None:
            return False
        try:
            topic = self.client.topics[self.topic]
            self.consumer = topic.get_simple_consumer(
                reset_offset_on_start=False,
                auto_offset_reset=b'latest' # adjusted for pykafka byte formatting
            )
            return True
        except KafkaException as e:
            logger.warning(f"Error when making consumer: {e}")
            self.client = None
            self.consumer = None
            return False

    def make_producer(self):
        """Added for Part 3: Producer Retry Logic"""
        if self.producer is not None:
            return True
        if self.client is None:
            return False
        try:
            topic = self.client.topics[self.topic]
            self.producer = topic.get_sync_producer()
            return True
        except KafkaException as e:
            logger.warning(f"Error when making producer: {e}")
            self.client = None
            self.producer = None
            return False

    def messages(self):
        """Generator method for reading messages (Consumer)"""
        if self.consumer is None:
            self.connect()
        while True:
            try:
                for msg in self.consumer:
                    yield msg
            except KafkaException as e:
                logger.warning(f"Kafka issue in consumer: {e}")
                self.client = None
                self.consumer = None
                self.connect()

    def send_message(self, message_bytes):
        """Method for sending messages (Producer)"""
        if self.producer is None:
            self.connect()
        while True:
            try:
                self.producer.produce(message_bytes)
                break # Success, break the retry loop
            except KafkaException as e:
                logger.warning(f"Kafka issue in producer: {e}")
                self.client = None
                self.producer = None
                self.connect() # Try reconnecting