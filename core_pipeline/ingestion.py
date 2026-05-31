"""
Ingestion Module: High-Frequency Market Data Simulation
Simulates Bloomberg, Reuters, and Twitter data streams for XAUUSD analysis.
Implements non-blocking async loops for continuous market data ingestion.
"""

import asyncio
import logging
import random
from datetime import datetime, UTC
from typing import AsyncGenerator, Dict, List, Optional
from dataclasses import dataclass, asdict
import json

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


@dataclass
class MarketDataPacket:
    """Represents a single market data packet from various sources."""
    timestamp: str
    source: str  # 'bloomberg', 'reuters', 'twitter'
    symbol: str  # 'XAUUSD'
    price: float
    volume: int
    sentiment_keywords: List[str]
    raw_data: str
    
    def to_dict(self) -> Dict:
        """Convert packet to dictionary."""
        return asdict(self)


class DataIngestionEngine:
    """
    High-frequency data ingestion engine simulating Bloomberg, Reuters, and Twitter streams.
    Implements strict type hinting and comprehensive error handling.
    """
    
    BASE_GOLD_PRICE: float = 2050.00
    PRICE_VOLATILITY: float = 5.00
    
    # Technical and fundamental sentiment pools for realistic generation
    BLOOMBERG_POOL = [
        {"keywords": ["strong buying", "bullish", "surge"], "template": "BLOOMBERG: Institutional accumulation drives XAUUSD past resistance with strong buying."},
        {"keywords": ["liquidity inflow", "rally", "upside"], "template": "BLOOMBERG: Global uncertainty triggers massive liquidity inflow into gold assets, sparking a rally."},
        {"keywords": ["breakout", "momentum", "gains"], "template": "BLOOMBERG: Technical breakout confirmed for XAUUSD as upside momentum accelerates."}
    ]
    
    REUTERS_POOL = [
        {"keywords": ["bearish", "weakness", "strong selling"], "template": "REUTERS: Central bank policy shifts ignite bearish pressure on gold; strong selling witnessed."},
        {"keywords": ["decline", "losses", "breakdown"], "template": "REUTERS: Gold prices decline as bond yields surge, forcing key technical breakdown."},
        {"keywords": ["resistance", "dump", "sell"], "template": "REUTERS: Heavy resistance encountered at upper bands; high volume algorithmic sell orders triggered."}
    ]
    
    TWITTER_POOL = [
        {"keywords": ["consolidation", "neutral", "sideways"], "template": "TWITTER: $XAUUSD is currently squeezing in a tight consolidation pattern. Watching the breakout."},
        {"keywords": ["flat", "range-bound", "watching"], "template": "TWITTER: Gold price action remains completely flat and range-bound ahead of the NFP report."},
        {"keywords": ["equilibrium", "mixed signals"], "template": "TWITTER: Retail sentiment split on #Gold. Market equilibrium holding for now."}
    ]
    
    def __init__(self) -> None:
        """Initialize Data Ingestion Engine."""
        self.ingestion_count = 0
        self.error_count = 0
        logger.info("DataIngestionEngine successfully initialized.")
        
    def _generate_mock_packet(self) -> MarketDataPacket:
        """Generates a highly realistic market data packet deterministic of its source."""
        try:
            source = random.choice(["bloomberg", "reuters", "twitter"])
            current_time = datetime.now(UTC).isoformat()
            
            # Simulate real-time price fluctuation based on the source bias
            price_shift = random.uniform(-self.PRICE_VOLATILITY, self.PRICE_VOLATILITY)
            current_price = round(self.BASE_GOLD_PRICE + price_shift, 2)
            volume = random.randint(1000, 10000)
            
            if source == "bloomberg":
                pool_item = random.choice(self.BLOOMBERG_POOL)
            elif source == "reuters":
                pool_item = random.choice(self.REUTERS_POOL)
            else:
                pool_item = random.choice(self.TWITTER_POOL)
                
            return MarketDataPacket(
                timestamp=current_time,
                source=source,
                symbol="XAUUSD",
                price=current_price,
                volume=volume,
                sentiment_keywords=pool_item["keywords"],
                raw_data=pool_item["template"]
            )
        except Exception as e:
            logger.error(f"Error generating mock packet: {e}", exc_info=True)
            self.error_count += 1
            # Fallback safe packet to prevent stream breakdown
            return MarketDataPacket(
                timestamp=datetime.now(UTC).isoformat(),
                source="system",
                symbol="XAUUSD",
                price=self.BASE_GOLD_PRICE,
                volume=1000,
                sentiment_keywords=["neutral"],
                raw_data="SYSTEM: Fallback packet generated due to unexpected pipeline exception."
            )

    async def generate_market_data(self) -> AsyncGenerator[MarketDataPacket, None]:
        """
        Asynchronous Generator producing an infinite real-time continuous market data feed.
        Emits a new data packet exactly every 2 seconds.
        """
        logger.info("[INGESTION] Live high-frequency market stream established.")
        while True:
            try:
                packet = self._generate_mock_packet()
                self.ingestion_count += 1
                yield packet
                
                # Strict 2-second ticker pacing for live stream production simulation
                await asyncio.sleep(2.0)
                
            except asyncio.CancelledError:
                logger.info("[INGESTION] Async stream cancellation requested and processed safely.")
                break
            except Exception as e:
                logger.error(f"[INGESTION] Exception caught in generation loop: {e}", exc_info=True)
                self.error_count += 1
                await asyncio.sleep(1.0)

    def get_stats(self) -> Dict[str, int]:
        """Retrieve execution metrics for ingestion health tracking."""
        try:
            return {
                "packets_ingested": self.ingestion_count,
                "errors_encountered": self.error_count
            }
        except Exception as e:
            logger.error(f"Error retrieving stats: {e}", exc_info=True)
            return {}


async def run_ingestion_demo(duration_seconds: float = 10.0) -> None:
    """Demo function to run the ingestion engine independently if needed."""
    engine = DataIngestionEngine()
    try:
        logger.info(f"Starting standalone ingestion loop for {duration_seconds} seconds...")
        generator = engine.generate_market_data()
        start_time = asyncio.get_event_loop().time()
        
        async for packet in generator:
            logger.info(f"[STANDALONE DEMO] Packet #{engine.ingestion_count}: {packet.source.upper()} -> Price: ${packet.price}")
            
            elapsed = asyncio.get_event_loop().time() - start_time
            if elapsed >= duration_seconds:
                break
                
        logger.info(f"Demo complete. Final Stats: {engine.get_stats()}")
    except Exception as e:
        logger.error(f"Error in ingestion demo execution: {e}", exc_info=True)


if __name__ == "__main__":
    # Allows independent file execution testing
    try:
        asyncio.run(run_ingestion_demo())
    except KeyboardInterrupt:
        logger.info("Standalone ingestion process terminated manually.")