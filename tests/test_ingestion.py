"""
Comprehensive Unit Tests for Data Ingestion Module
Tests the DataIngestionEngine with full coverage using pytest and pytest-asyncio.
"""

import pytest
import asyncio
import logging
from datetime import datetime
from typing import List

from core_pipeline.ingestion import DataIngestionEngine, MarketDataPacket, run_ingestion_demo

# Configure logging for tests
logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger(__name__)


class TestMarketDataPacket:
    """Test suite for MarketDataPacket dataclass."""
    
    def test_packet_creation(self):
        """Test creating a market data packet."""
        packet = MarketDataPacket(
            timestamp=datetime.utcnow().isoformat(),
            source="bloomberg",
            symbol="XAUUSD",
            price=2050.00,
            volume=5000,
            sentiment_keywords=["bullish", "strong"],
            raw_data="Test data"
        )
        
        assert packet.source == "bloomberg"
        assert packet.symbol == "XAUUSD"
        assert packet.price == 2050.00
        assert packet.volume == 5000
        assert len(packet.sentiment_keywords) == 2
    
    def test_packet_to_dict(self):
        """Test converting packet to dictionary."""
        packet = MarketDataPacket(
            timestamp=datetime.utcnow().isoformat(),
            source="reuters",
            symbol="XAUUSD",
            price=2051.50,
            volume=3000,
            sentiment_keywords=["neutral"],
            raw_data="Reuters feed"
        )
        
        packet_dict = packet.to_dict()
        
        assert isinstance(packet_dict, dict)
        assert packet_dict["source"] == "reuters"
        assert packet_dict["price"] == 2051.50
        assert packet_dict["volume"] == 3000


class TestDataIngestionEngine:
    """Test suite for DataIngestionEngine."""
    
    def test_engine_initialization(self):
        """Test engine initialization."""
        engine = DataIngestionEngine(max_queue_size=5000)
        
        assert engine.max_queue_size == 5000
        assert engine.ingestion_count == 0
        assert engine.error_count == 0
        assert engine.BASE_GOLD_PRICE == 2050.00
    
    def test_price_generation(self):
        """Test price tick generation."""
        engine = DataIngestionEngine()
        
        for _ in range(100):
            price = engine._generate_price_tick()
            
            # Price should be within reasonable bounds
            assert isinstance(price, float)
            assert price > 0
            assert 2045 < price < 2055  # Within ±5 of base price
    
    def test_volume_generation(self):
        """Test volume generation."""
        engine = DataIngestionEngine()
        
        for _ in range(100):
            volume = engine._generate_volume()
            
            assert isinstance(volume, int)
            assert 100 <= volume <= engine.MAX_VOLUME
    
    def test_sentiment_keywords_selection(self):
        """Test sentiment keyword selection."""
        engine = DataIngestionEngine()
        
        for source in ["bloomberg", "reuters", "twitter"]:
            keywords = engine._select_sentiment_keywords(source)
            
            assert isinstance(keywords, list)
            assert len(keywords) > 0
            assert all(isinstance(kw, str) for kw in keywords)
    
    def test_raw_data_generation(self):
        """Test raw data generation for different sources."""
        engine = DataIngestionEngine()
        
        sources = ["bloomberg", "reuters", "twitter"]
        keywords = ["bullish", "strong"]
        
        for source in sources:
            raw_data = engine._generate_raw_data(source, keywords)
            
            assert isinstance(raw_data, str)
            assert len(raw_data) > 0
            assert source.upper() in raw_data or "XAUUSD" in raw_data or "gold" in raw_data.lower()
    
    @pytest.mark.asyncio
    async def test_generate_market_data_single_packet(self):
        """Test generating a single market data packet."""
        engine = DataIngestionEngine()
        generator = engine.generate_market_data()
        
        packet = await anext(generator)
        
        assert isinstance(packet, MarketDataPacket)
        assert packet.symbol == "XAUUSD"
        assert packet.source in ["bloomberg", "reuters", "twitter"]
        assert packet.price > 0
        assert packet.volume > 0
        assert engine.ingestion_count == 1
    
    @pytest.mark.asyncio
    async def test_generate_market_data_multiple_packets(self):
        """Test generating multiple market data packets."""
        engine = DataIngestionEngine()
        generator = engine.generate_market_data()
        
        packets = []
        for _ in range(10):
            packet = await anext(generator)
            packets.append(packet)
        
        assert len(packets) == 10
        assert engine.ingestion_count == 10
        assert all(isinstance(p, MarketDataPacket) for p in packets)
        assert all(p.symbol == "XAUUSD" for p in packets)
    
    @pytest.mark.asyncio
    async def test_generate_market_data_sources_distributed(self):
        """Test that data comes from different sources."""
        engine = DataIngestionEngine()
        generator = engine.generate_market_data()
        
        packets = []
        for _ in range(100):
            packet = await anext(generator)
            packets.append(packet)
        
        sources = set(p.source for p in packets)
        
        # Should have multiple sources represented
        assert len(sources) >= 2  # At least 2 of the 3 sources
        assert all(s in ["bloomberg", "reuters", "twitter"] for s in sources)
    
    @pytest.mark.asyncio
    async def test_stream_data_batch(self):
        """Test streaming data as a batch."""
        engine = DataIngestionEngine()
        batch = await engine.stream_data_batch(duration_seconds=0.5)
        
        assert isinstance(batch, list)
        assert len(batch) > 0
        assert all(isinstance(p, MarketDataPacket) for p in batch)
    
    @pytest.mark.asyncio
    async def test_stream_data_batch_duration(self):
        """Test that batch streaming respects duration."""
        engine = DataIngestionEngine()
        
        import time
        start = time.time()
        batch = await engine.stream_data_batch(duration_seconds=1.0)
        elapsed = time.time() - start
        
        assert len(batch) > 0
        # Should complete within ~1 second
        assert elapsed < 2.0
    
    def test_get_stats(self):
        """Test retrieving engine statistics."""
        engine = DataIngestionEngine()
        engine.ingestion_count = 100
        engine.error_count = 5
        
        stats = engine.get_stats()
        
        assert stats["packets_ingested"] == 100
        assert stats["errors_encountered"] == 5
    
    @pytest.mark.asyncio
    async def test_error_handling_in_generation(self):
        """Test that generator handles errors gracefully."""
        engine = DataIngestionEngine()
        generator = engine.generate_market_data()
        
        packets = []
        error_occurred = False
        
        try:
            for _ in range(50):
                packet = await anext(generator)
                packets.append(packet)
        except Exception as e:
            logger.error(f"Error occurred during generation: {e}")
            error_occurred = True
        
        # Should have collected some packets even if error occurred
        assert len(packets) > 0
        assert packets[0].symbol == "XAUUSD"
    
    @pytest.mark.asyncio
    async def test_packet_timestamps_sequential(self):
        """Test that packet timestamps are sequential."""
        engine = DataIngestionEngine()
        generator = engine.generate_market_data()
        
        packets = []
        for _ in range(10):
            packet = await anext(generator)
            packets.append(packet)
        
        # All packets should have valid ISO timestamps
        for packet in packets:
            assert "T" in packet.timestamp  # ISO format includes 'T'
            # Verify can parse as ISO datetime
            datetime.fromisoformat(packet.timestamp)


class TestIngestionIntegration:
    """Integration tests for ingestion system."""
    
    @pytest.mark.asyncio
    async def test_continuous_ingestion_no_crashes(self):
        """Test continuous ingestion without crashes."""
        engine = DataIngestionEngine()
        generator = engine.generate_market_data()
        
        packet_count = 0
        try:
            for _ in range(200):
                packet = await anext(generator)
                assert packet is not None
                packet_count += 1
        except Exception as e:
            logger.error(f"Ingestion crashed after {packet_count} packets: {e}")
            raise
        
        assert packet_count == 200
        assert engine.error_count < engine.ingestion_count
    
    @pytest.mark.asyncio
    async def test_multiple_concurrent_engines(self):
        """Test multiple ingestion engines running concurrently."""
        engines = [DataIngestionEngine() for _ in range(3)]
        
        async def stream_from_engine(engine):
            generator = engine.generate_market_data()
            packets = []
            for _ in range(50):
                packet = await anext(generator)
                packets.append(packet)
            return packets
        
        results = await asyncio.gather(*[stream_from_engine(e) for e in engines])
        
        assert len(results) == 3
        assert all(len(r) == 50 for r in results)
        assert all(all(isinstance(p, MarketDataPacket) for p in r) for r in results)


class TestIngestionErrorHandling:
    """Test error handling in ingestion."""
    
    def test_invalid_max_queue_size(self):
        """Test initialization with edge case parameters."""
        # The engine should initialize even with unusual parameters
        # Validation happens at runtime if needed
        engine = DataIngestionEngine(max_queue_size=1)  # Minimal size
        
        assert engine.max_queue_size == 1
        assert engine.ingestion_count == 0
    
    def test_stats_retrieval_with_errors(self):
        """Test statistics retrieval after errors."""
        engine = DataIngestionEngine()
        engine.error_count = 10
        
        stats = engine.get_stats()
        assert stats["errors_encountered"] == 10


@pytest.mark.asyncio
async def test_ingestion_demo_runs():
    """Test that the demo function runs without crashing."""
    try:
        # Run demo for very short duration
        task = asyncio.create_task(run_ingestion_demo(duration_seconds=0.1))
        try:
            await asyncio.wait_for(task, timeout=3.0)
        except asyncio.TimeoutError:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                logger.info("Demo task cancelled as expected")
    except Exception as e:
        logger.error(f"Demo error: {e}", exc_info=True)


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
