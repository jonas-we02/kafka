#!/usr/bin/env python3
"""
News Producer - Polls RSS feeds and sends messages to Kafka topic 'news_feed'
"""
import json
import time
import logging
from datetime import datetime
from typing import Dict, Any

import feedparser
from confluent_kafka import Producer

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# RSS Feed URLs
RSS_FEEDS = {
    'tagesschau': 'https://www.tagesschau.de/xml/rss2',
    'the_guardian': 'https://www.theguardian.com/world/rss',
    'nyt': 'https://rss.nytimes.com/services/xml/rss/nyt/HomePage.xml'
}
# Kafka configuration
import os
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
KAFKA_CONFIG = {
    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
    'client.id': 'news-producer'
}

# Polling interval in seconds
POLL_INTERVAL = 10

# Global set to track seen entries across polling cycles
seen_entries = set()


def create_news_message(entry: Dict[str, Any], source: str) -> Dict[str, Any]:
    """Create a standardized news message from RSS entry."""
    return {
        'source': source,
        'title': entry.get('title', ''),
        'link': entry.get('link', ''),
        'description': entry.get('description', ''),
        'published': entry.get('published', ''),
        'published_parsed': entry.get('published_parsed'),
        'timestamp': datetime.utcnow().isoformat()
    }


def delivery_callback(err, msg):
    """Callback for message delivery confirmation."""
    if err:
        logger.error(f'Message delivery failed: {err}')
    else:
        logger.info(f'Message delivered to {msg.topic()} [{msg.partition()}]')


def poll_and_send(producer: Producer, topic: str = 'news_feed'):
    """Poll RSS feeds and send messages to Kafka."""
    global seen_entries
    
    for source, feed_url in RSS_FEEDS.items():
        try:
            logger.info(f'Polling {source} from {feed_url}')
            feed = feedparser.parse(feed_url)
            
            if feed.bozo:
                logger.warning(f'Feed parsing warning for {source}: {feed.bozo_exception}')
            
            for entry in feed.entries:
                # Use the article link as the unique identifier (links are unique per article)
                article_link = entry.get('link', '')
                if not article_link:
                    # Fallback to ID if no link
                    article_link = entry.get('id', '')
                
                if not article_link:
                    logger.warning(f'Skipping entry with no link or id: {entry.get("title", "Unknown")}')
                    continue
                
                # Create unique key: source + link (link is globally unique per article)
                entry_key = f"{source}:{article_link}"
                
                # Skip if we've seen this entry before (across all polling cycles)
                if entry_key in seen_entries:
                    logger.debug(f'Skipping duplicate: {entry_key}')
                    continue
                
                seen_entries.add(entry_key)
                
                # Create news message
                news_message = create_news_message(entry, source)
                
                # Send to Kafka with the link as key (ensures same article goes to same partition)
                try:
                    producer.produce(
                        topic,
                        key=article_link.encode('utf-8'),  # Use link as key for Kafka partitioning
                        value=json.dumps(news_message).encode('utf-8'),
                        callback=delivery_callback
                    )
                    logger.info(f'Sent news from {source}: {news_message["title"][:50]}...')
                except Exception as e:
                    logger.error(f'Error sending message to Kafka: {e}')
            
            # Trigger delivery callbacks
            producer.poll(0)
            
        except Exception as e:
            logger.error(f'Error polling {source}: {e}')


def main():
    """Main producer loop."""
    logger.info('Starting News Producer...')
    
    # Create Kafka producer
    producer = Producer(KAFKA_CONFIG)
    
    # Wait for Kafka to be ready
    logger.info('Waiting for Kafka to be ready...')
    time.sleep(5)
    
    try:
        while True:
            poll_and_send(producer)
            logger.info(f'Sleeping for {POLL_INTERVAL} seconds...')
            time.sleep(POLL_INTERVAL)
    except KeyboardInterrupt:
        logger.info('Shutting down producer...')
    finally:
        # Flush remaining messages
        producer.flush()
        logger.info('Producer stopped.')


if __name__ == '__main__':
    main()