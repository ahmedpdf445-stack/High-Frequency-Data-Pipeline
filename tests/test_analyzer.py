"""
Comprehensive Unit Tests for Queue Manager and Analyzer Modules
Tests queue management and sentiment analysis with full pytest-asyncio coverage.
"""

import pytest
import asyncio
import logging
from datetime import datetime
from typing import List, Any

from core_pipeline.queue_manager import PipelineQueue, QueueManager, QueueMetrics
from core_pipeline.agent_analyzer import (
    SentimentAnalysisAgent, SentimentScorer, SentimentAnalysis, SentimentType
)
from core_pipeline.ingestion import MarketDataPacket, DataIngestionEngine

# Configure logging for tests
logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger(__name__)


# ==================== Queue Manager Tests ====================

class TestQueueMetrics:
    """Test suite for QueueMetrics dataclass."""
    
    def test_metrics_creation(self):
        """Test creating queue metrics."""
        metrics = QueueMetrics(
            total_enqueued=100,
            total_dequeued=50,
            current_size=50,
            max_capacity=1000
        )
        
        assert metrics.total_enqueued == 100
        assert metrics.total_dequeued == 50
        assert metrics.current_size == 50
        assert metrics.max_capacity == 1000
    
    def test_metrics_to_dict(self):
        """Test converting metrics to dictionary."""
        metrics = QueueMetrics(total_enqueued=50, total_dequeued=25)
        metrics_dict = metrics.to_dict()
        
        assert isinstance(metrics_dict, dict)
        assert metrics_dict["total_enqueued"] == 50
        assert metrics_dict["total_dequeued"] == 25


class TestPipelineQueue:
    """Test suite for PipelineQueue."""
    
    def test_queue_initialization(self):
        """Test queue initialization."""
        queue = PipelineQueue(max_size=100)
        
        assert queue.max_size == 100
        assert queue.is_empty()
        assert not queue.is_full()
        assert queue.get_size() == 0
    
    @pytest.mark.asyncio
    async def test_enqueue_single_item(self):
        """Test enqueuing a single item."""
        queue = PipelineQueue(max_size=100)
        
        # Ensure we have a running event loop
        try:
            success = await queue.enqueue("test_item")
            
            assert success is True
            assert queue.get_size() == 1
            assert queue.metrics.total_enqueued == 1
        except Exception as e:
            pytest.fail(f"Failed to enqueue: {e}")
    
    @pytest.mark.asyncio
    async def test_dequeue_single_item(self):
        """Test dequeuing a single item."""
        queue = PipelineQueue(max_size=100)
        
        await queue.enqueue("test_item")
        success, item = await queue.dequeue()
        
        assert success is True
        assert item == "test_item"
        assert queue.get_size() == 0
        assert queue.metrics.total_dequeued == 1
    
    @pytest.mark.asyncio
    async def test_enqueue_multiple_items(self):
        """Test enqueuing multiple items."""
        queue = PipelineQueue(max_size=100)
        
        items = ["item_1", "item_2", "item_3"]
        for item in items:
            success = await queue.enqueue(item)
            assert success is True
        
        assert queue.get_size() == 3
        assert queue.metrics.total_enqueued == 3
    
    @pytest.mark.asyncio
    async def test_dequeue_fifo_order(self):
        """Test that dequeue maintains FIFO order."""
        queue = PipelineQueue(max_size=100)
        
        items = ["first", "second", "third"]
        for item in items:
            await queue.enqueue(item)
        
        dequeued_items = []
        for _ in range(3):
            success, item = await queue.dequeue()
            dequeued_items.append(item)
        
        assert dequeued_items == items
    
    @pytest.mark.asyncio
    async def test_queue_overflow_protection(self):
        """Test queue overflow protection."""
        queue = PipelineQueue(max_size=10)
        
        # Fill queue beyond max size attempt
        for i in range(15):
            success = await queue.enqueue(f"item_{i}")
            if i < 10:
                assert success is True
            else:
                assert success is False
        
        assert queue.metrics.overflow_events > 0
        assert queue.get_size() <= 10
    
    @pytest.mark.asyncio
    async def test_dequeue_timeout(self):
        """Test dequeue with timeout on empty queue."""
        queue = PipelineQueue(max_size=100)
        
        success, item = await queue.dequeue(timeout_seconds=0.1)
        
        assert success is False
        assert item is None
    
    @pytest.mark.asyncio
    async def test_batch_dequeue(self):
        """Test batch dequeue operation."""
        queue = PipelineQueue(max_size=100)
        
        # Enqueue items
        for i in range(20):
            await queue.enqueue(f"item_{i}")
        
        # Batch dequeue
        batch = await queue.batch_dequeue(batch_size=5, timeout_seconds=1.0)
        
        assert len(batch) == 5
        assert batch[0] == "item_0"
        assert batch[4] == "item_4"
    
    @pytest.mark.asyncio
    async def test_queue_metrics_tracking(self):
        """Test queue metrics tracking."""
        queue = PipelineQueue(max_size=100)
        
        for i in range(10):
            await queue.enqueue(f"item_{i}")
        
        metrics = queue.get_metrics()
        
        assert metrics["total_enqueued"] == 10
        assert metrics["max_capacity"] == 100
        assert metrics["current_size"] == 10
        assert metrics["peak_size"] >= 10
    
    @pytest.mark.asyncio
    async def test_queue_clear(self):
        """Test clearing the queue."""
        queue = PipelineQueue(max_size=100)
        
        for i in range(20):
            await queue.enqueue(f"item_{i}")
        
        cleared_count = await queue.clear()
        
        assert cleared_count == 20
        assert queue.get_size() == 0
        assert queue.is_empty()
    
    @pytest.mark.asyncio
    async def test_queue_health_check(self):
        """Test queue health check."""
        queue = PipelineQueue(max_size=100)
        
        for i in range(50):
            await queue.enqueue(f"item_{i}")
        
        health = await queue.health_check()
        
        assert health["status"] in ["healthy", "warning", "critical"]
        assert health["utilization_percent"] == 50.0
        assert "queue_size" in health
    
    @pytest.mark.asyncio
    async def test_queue_with_complex_objects(self):
        """Test queue with complex objects."""
        queue = PipelineQueue(max_size=100)
        
        packet = MarketDataPacket(
            timestamp=datetime.utcnow().isoformat(),
            source="bloomberg",
            symbol="XAUUSD",
            price=2050.00,
            volume=5000,
            sentiment_keywords=["bullish"],
            raw_data="Test"
        )
        
        success = await queue.enqueue(packet)
        assert success is True
        
        _, dequeued = await queue.dequeue()
        assert dequeued.source == "bloomberg"
        assert dequeued.price == 2050.00


class TestQueueManager:
    """Test suite for QueueManager."""
    
    def test_queue_manager_initialization(self):
        """Test queue manager initialization."""
        manager = QueueManager(queue_max_size=500)
        
        assert manager.is_circuit_open is False
        assert manager.consecutive_errors == 0
    
    @pytest.mark.asyncio
    async def test_enqueue_with_circuit_breaker_normal(self):
        """Test enqueue with circuit breaker in normal state."""
        manager = QueueManager(queue_max_size=100)
        
        success = await manager.enqueue_with_circuit_breaker("test_item")
        
        assert success is True
        assert manager.consecutive_errors == 0
    
    @pytest.mark.asyncio
    async def test_circuit_breaker_opens_on_overflow(self):
        """Test circuit breaker opens after consecutive errors."""
        manager = QueueManager(queue_max_size=2)
        
        # Fill queue and cause overflows
        for i in range(10):
            success = await manager.enqueue_with_circuit_breaker(f"item_{i}")
            if i < 2:
                assert success is True
        
        # Circuit breaker should eventually open
        assert manager.consecutive_errors > 0
    
    @pytest.mark.asyncio
    async def test_circuit_breaker_reset(self):
        """Test circuit breaker reset."""
        manager = QueueManager(queue_max_size=100)
        manager.is_circuit_open = True
        manager.consecutive_errors = 10
        
        manager.reset_circuit_breaker()
        
        assert manager.is_circuit_open is False
        assert manager.consecutive_errors == 0
    
    @pytest.mark.asyncio
    async def test_get_health_status(self):
        """Test getting health status."""
        manager = QueueManager(queue_max_size=100)
        
        health = await manager.get_health_status()
        
        assert "circuit_breaker_open" in health
        assert "consecutive_errors" in health
        assert health["circuit_breaker_open"] is False


# ==================== Sentiment Analysis Tests ====================

class TestSentimentScorer:
    """Test suite for SentimentScorer."""
    
    def test_scorer_initialization(self):
        """Test sentiment scorer initialization."""
        scorer = SentimentScorer(confidence_threshold=0.6)
        
        assert scorer.confidence_threshold == 0.6
        assert scorer.total_analyzed == 0
    
    def test_normalize_text(self):
        """Test text normalization."""
        scorer = SentimentScorer()
        
        text = "  BULLISH TEST String  "
        normalized = scorer._normalize_text(text)
        
        assert normalized == "bullish test string"
        assert normalized.lower() == normalized
    
    def test_keyword_matching_bullish(self):
        """Test keyword matching for bullish signals."""
        scorer = SentimentScorer()
        
        text = "strong buying with bullish momentum"
        count, matches = scorer._count_keyword_matches(text, scorer.BULLISH_MARKERS)
        
        assert count > 0
        assert len(matches) > 0
        assert any("strong" in m or "bullish" in m or "momentum" in m for m in matches)
    
    def test_keyword_matching_bearish(self):
        """Test keyword matching for bearish signals."""
        scorer = SentimentScorer()
        
        text = "strong selling with bearish crash"
        count, matches = scorer._count_keyword_matches(text, scorer.BEARISH_MARKERS)
        
        assert count > 0
        assert len(matches) > 0
    
    def test_sentiment_scoring_bullish(self):
        """Test sentiment scoring - bullish case."""
        scorer = SentimentScorer()
        
        text = "strong buying bullish momentum surge rally"
        keywords = ["bullish", "surge"]
        
        sentiment, confidence = scorer.score_sentiment(text, keywords)
        
        assert sentiment == SentimentType.BULLISH
        assert confidence > 0.5
    
    def test_sentiment_scoring_bearish(self):
        """Test sentiment scoring - bearish case."""
        scorer = SentimentScorer()
        
        text = "strong selling bearish crash decline breakdown"
        keywords = ["bearish", "crash"]
        
        sentiment, confidence = scorer.score_sentiment(text, keywords)
        
        assert sentiment == SentimentType.BEARISH
        assert confidence > 0.5
    
    def test_sentiment_scoring_neutral(self):
        """Test sentiment scoring - neutral case."""
        scorer = SentimentScorer()
        
        text = "consolidation neutral range"
        keywords = ["consolidation"]
        
        sentiment, confidence = scorer.score_sentiment(text, keywords)
        
        assert sentiment == SentimentType.NEUTRAL
        assert 0 <= confidence <= 1.0
    
    def test_alpha_bias_calculation_bullish(self):
        """Test alpha bias calculation for bullish sentiment."""
        scorer = SentimentScorer()
        
        alpha_bias = scorer.calculate_alpha_bias(SentimentType.BULLISH, 0.8)
        
        assert alpha_bias == 0.8
        assert alpha_bias > 0
    
    def test_alpha_bias_calculation_bearish(self):
        """Test alpha bias calculation for bearish sentiment."""
        scorer = SentimentScorer()
        
        alpha_bias = scorer.calculate_alpha_bias(SentimentType.BEARISH, 0.7)
        
        assert alpha_bias == -0.7
        assert alpha_bias < 0
    
    def test_alpha_bias_calculation_neutral(self):
        """Test alpha bias calculation for neutral sentiment."""
        scorer = SentimentScorer()
        
        alpha_bias = scorer.calculate_alpha_bias(SentimentType.NEUTRAL, 0.5)
        
        assert alpha_bias == 0.0


class TestSentimentAnalysis:
    """Test suite for SentimentAnalysis dataclass."""
    
    def test_analysis_creation(self):
        """Test creating sentiment analysis result."""
        analysis = SentimentAnalysis(
            timestamp=datetime.utcnow().isoformat(),
            source="bloomberg",
            symbol="XAUUSD",
            sentiment="BULLISH",
            confidence_score=0.85,
            keyword_matches=["bullish", "strong"],
            raw_signal={"price": 2050.0, "volume": 5000},
            alpha_bias=0.85
        )
        
        assert analysis.sentiment == "BULLISH"
        assert analysis.confidence_score == 0.85
        assert analysis.alpha_bias == 0.85
    
    def test_analysis_to_dict(self):
        """Test converting analysis to dictionary."""
        analysis = SentimentAnalysis(
            timestamp=datetime.utcnow().isoformat(),
            source="reuters",
            symbol="XAUUSD",
            sentiment="BEARISH",
            confidence_score=0.75,
            keyword_matches=["bearish"],
            raw_signal={"price": 2048.0},
            alpha_bias=-0.75
        )
        
        analysis_dict = analysis.to_dict()
        
        assert isinstance(analysis_dict, dict)
        assert analysis_dict["sentiment"] == "BEARISH"
        assert analysis_dict["alpha_bias"] == -0.75


class TestSentimentAnalysisAgent:
    """Test suite for SentimentAnalysisAgent."""
    
    def test_agent_initialization(self):
        """Test agent initialization."""
        agent = SentimentAnalysisAgent(agent_id="test_agent")
        
        assert agent.agent_id == "test_agent"
        assert agent.processing_count == 0
        assert agent.error_count == 0
    
    @pytest.mark.asyncio
    async def test_analyze_single_packet(self):
        """Test analyzing a single packet."""
        agent = SentimentAnalysisAgent()
        
        packet_data = {
            "timestamp": datetime.utcnow().isoformat(),
            "source": "bloomberg",
            "symbol": "XAUUSD",
            "price": 2050.00,
            "volume": 5000,
            "sentiment_keywords": ["bullish", "strong"],
            "raw_data": "Strong buying momentum"
        }
        
        analysis = await agent.analyze_packet(packet_data)
        
        assert analysis is not None
        assert analysis.source == "bloomberg"
        assert analysis.symbol == "XAUUSD"
        assert agent.processing_count == 1
    
    @pytest.mark.asyncio
    async def test_analyze_multiple_packets(self):
        """Test analyzing multiple packets."""
        agent = SentimentAnalysisAgent()
        
        packets = [
            {
                "timestamp": datetime.utcnow().isoformat(),
                "source": "bloomberg",
                "symbol": "XAUUSD",
                "price": 2050.00,
                "volume": 5000,
                "sentiment_keywords": ["bullish"],
                "raw_data": "Bullish sentiment"
            },
            {
                "timestamp": datetime.utcnow().isoformat(),
                "source": "reuters",
                "symbol": "XAUUSD",
                "price": 2048.00,
                "volume": 3000,
                "sentiment_keywords": ["bearish"],
                "raw_data": "Bearish decline"
            }
        ]
        
        results = []
        for packet in packets:
            analysis = await agent.analyze_packet(packet)
            results.append(analysis)
        
        assert len(results) == 2
        assert agent.processing_count == 2
    
    @pytest.mark.asyncio
    async def test_get_statistics(self):
        """Test getting agent statistics."""
        agent = SentimentAnalysisAgent()
        
        # Analyze some packets
        for i in range(5):
            packet_data = {
                "timestamp": datetime.utcnow().isoformat(),
                "source": "bloomberg",
                "symbol": "XAUUSD",
                "price": 2050.00,
                "volume": 5000,
                "sentiment_keywords": ["bullish" if i % 2 == 0 else "bearish"],
                "raw_data": "Test data"
            }
            await agent.analyze_packet(packet_data)
        
        stats = agent.get_statistics()
        
        assert stats["total_processed"] == 5
        assert "sentiment_distribution" in stats
        assert stats["errors"] >= 0


# ==================== Integration Tests ====================

class TestPipelineIntegration:
    """Integration tests for full pipeline."""
    
    @pytest.mark.asyncio
    async def test_ingestion_to_queue_flow(self):
        """Test data flowing from ingestion to queue."""
        engine = DataIngestionEngine()
        queue = PipelineQueue(max_size=100)
        
        # Generate and enqueue data
        generator = engine.generate_market_data()
        for _ in range(10):
            packet = await anext(generator)
            success = await queue.enqueue(packet)
            assert success is True
        
        assert queue.get_size() == 10
    
    @pytest.mark.asyncio
    async def test_queue_to_analyzer_flow(self):
        """Test data flowing from queue to analyzer."""
        queue = PipelineQueue(max_size=100)
        agent = SentimentAnalysisAgent()
        
        # Enqueue test packets
        for i in range(5):
            packet = {
                "timestamp": datetime.utcnow().isoformat(),
                "source": "bloomberg",
                "symbol": "XAUUSD",
                "price": 2050.00,
                "volume": 5000,
                "sentiment_keywords": ["bullish"],
                "raw_data": f"Test packet {i}"
            }
            await queue.enqueue(packet)
        
        # Process from queue
        results = await agent.process_queue_items(queue, max_items=5)
        
        assert len(results) > 0
        assert all(isinstance(r, SentimentAnalysis) for r in results)
    
    @pytest.mark.asyncio
    async def test_full_pipeline_end_to_end(self):
        """Test full pipeline from ingestion to analysis."""
        engine = DataIngestionEngine()
        queue = PipelineQueue(max_size=100)
        agent = SentimentAnalysisAgent()
        manager = QueueManager(queue_max_size=100)
        
        # Simulate pipeline flow
        generator = engine.generate_market_data()
        
        for _ in range(20):
            packet = await anext(generator)
            await manager.enqueue_with_circuit_breaker(packet)
        
        # Process from queue
        batch = await agent.process_queue_items(manager.pipeline_queue, max_items=20)
        
        assert len(batch) > 0
        assert all(isinstance(a, SentimentAnalysis) for a in batch)


if __name__ == "__main__":
    pytest.main([__file__, "-v", "--tb=short"])
