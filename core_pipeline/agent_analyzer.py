"""
Agent Analyzer Module: Autonomous Sentiment Analysis Worker
Intercepts packets from queue, processes linguistic market markers using 
deterministic scoring logic, and outputs immediate Alpha Biases (BULLISH/BEARISH/NEUTRAL).
"""

import asyncio
import logging
from typing import Dict, List, Tuple, Optional, Any
from enum import Enum
from dataclasses import dataclass, asdict
from datetime import datetime, UTC
import json

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


class SentimentType(Enum):
    """Enumeration for sentiment types."""
    BULLISH = "BULLISH"
    BEARISH = "BEARISH"
    NEUTRAL = "NEUTRAL"


@dataclass
class SentimentAnalysis:
    """Result of sentiment analysis for a market data packet."""
    timestamp: str
    source: str
    symbol: str
    sentiment: str  # BULLISH, BEARISH, NEUTRAL
    confidence_score: float  # 0.0 to 1.0
    keyword_matches: List[str]
    raw_signal: Dict[str, Any]
    alpha_bias: float  # -1.0 (strong bearish) to 1.0 (strong bullish)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert analysis to dictionary."""
        return {
            **asdict(self),
            "alpha_bias": round(self.alpha_bias, 4)
        }


class SentimentScorer:
    """
    Deterministic sentiment scoring engine with linguistic market marker processing.
    """
    
    # Comprehensive sentiment keyword dictionaries
    BULLISH_MARKERS = {
        "strength": ["strong buying", "accumulation", "bullish", "surge", "rally", "momentum", 
                     "breakout", "upside", "gains", "positive", "strength", "recovery", "bid support",
                     "diamond hands", "long", "moon", "🚀", "buy", "accumulating"],
        "volume": ["volume increase", "strong volume", "heavy volume", "volume surge"],
        "trend": ["uptrend", "higher highs", "higher lows", "trend reversal"],
        "volatility": ["volatility expansion", "breakout volatility"]
    }
    
    BEARISH_MARKERS = {
        "weakness": ["strong selling", "distribution", "bearish", "crash", "decline", "resistance",
                     "breakdown", "downside", "losses", "negative", "weakness", "decline", "ask pressure",
                     "short", "dump", "📉", "sell", "exit"],
        "volume": ["volume decrease", "declining volume", "low volume", "volume weakness"],
        "trend": ["downtrend", "lower highs", "lower lows", "trend reversal"],
        "volatility": ["volatility contraction", "breakdown volatility"]
    }
    
    NEUTRAL_MARKERS = {
        "consolidation": ["consolidation", "range-bound", "equilibrium", "sideways", "neutral",
                          "flat", "mixed signals", "indecision", "balanced", "watching", "monitoring"],
        "uncertainty": ["unclear", "ambiguous", "awaiting catalyst"]
    }
    
    def __init__(self, confidence_threshold: float = 0.5) -> None:
        """Initialize Sentiment Scorer."""
        self.confidence_threshold = confidence_threshold
        self.total_analyzed = 0
        self.analysis_cache: Dict[str, SentimentAnalysis] = {}
        logger.info(f"SentimentScorer initialized with confidence_threshold={confidence_threshold}")
    
    def _normalize_text(self, text: str) -> str:
        """Normalize text for analysis."""
        try:
            return text.lower().strip()
        except Exception as e:
            logger.error(f"Error normalizing text: {e}", exc_info=True)
            return ""
    
    def _count_keyword_matches(self, text: str, keywords_dict: Dict[str, List[str]]) -> Tuple[int, List[str]]:
        """Count keyword matches and return matched keywords."""
        try:
            normalized_text = self._normalize_text(text)
            matches = []
            count = 0
            
            for category, keywords in keywords_dict.items():
                for keyword in keywords:
                    if keyword.lower() in normalized_text:
                        matches.append(keyword)
                        count += 1
            
            return count, matches
            
        except Exception as e:
            logger.error(f"Error counting keyword matches: {e}", exc_info=True)
            return 0, []
    
    def score_sentiment(self, raw_data: str, keywords: List[str]) -> Tuple[SentimentType, float]:
        """Score sentiment with deterministic logic."""
        try:
            combined_text = raw_data + " " + " ".join(keywords)
            
            bullish_count, bullish_matches = self._count_keyword_matches(combined_text, self.BULLISH_MARKERS)
            bearish_count, bearish_matches = self._count_keyword_matches(combined_text, self.BEARISH_MARKERS)
            neutral_count, neutral_matches = self._count_keyword_matches(combined_text, self.NEUTRAL_MARKERS)
            
            total_matches = bullish_count + bearish_count + neutral_count
            
            if total_matches == 0:
                return SentimentType.NEUTRAL, 0.5
            
            bullish_confidence = bullish_count / total_matches
            bearish_confidence = bearish_count / total_matches
            neutral_confidence = neutral_count / total_matches
            
            if bullish_confidence > bearish_confidence and bullish_confidence > neutral_confidence:
                return SentimentType.BULLISH, bullish_confidence
            elif bearish_confidence > bullish_confidence and bearish_confidence > neutral_confidence:
                return SentimentType.BEARISH, bearish_confidence
            else:
                return SentimentType.NEUTRAL, neutral_confidence
            
        except Exception as e:
            logger.error(f"Error scoring sentiment: {e}", exc_info=True)
            return SentimentType.NEUTRAL, 0.5
    
    def calculate_alpha_bias(self, sentiment: SentimentType, confidence: float) -> float:
        """Calculate alpha bias based on sentiment and confidence."""
        try:
            if sentiment == SentimentType.BULLISH:
                return confidence
            elif sentiment == SentimentType.BEARISH:
                return -confidence
            else:
                return 0.0
        except Exception as e:
            logger.error(f"Error calculating alpha bias: {e}", exc_info=True)
            return 0.0


class SentimentAnalysisAgent:
    """Autonomous Sentiment Analysis Agent that processes market data packets."""
    
    def __init__(self, agent_id: str = "agent_001") -> None:
        """Initialize Sentiment Analysis Agent."""
        self.agent_id = agent_id
        self.sentiment_scorer = SentimentScorer()
        self.analysis_history: List[SentimentAnalysis] = []
        self.max_history_size = 10000
        self.processing_count = 0
        self.error_count = 0
        logger.info(f"SentimentAnalysisAgent initialized: {agent_id}")
    
    async def analyze_packet(self, packet_data: Dict[str, Any]) -> Optional[SentimentAnalysis]:
        """Analyze a single market data packet."""
        try:
            timestamp = packet_data.get("timestamp", datetime.now(UTC).isoformat())
            source = packet_data.get("source", "unknown")
            symbol = packet_data.get("symbol", "XAUUSD")
            raw_data = packet_data.get("raw_data", "")
            keywords = packet_data.get("sentiment_keywords", [])
            price = packet_data.get("price", 0.0)
            volume = packet_data.get("volume", 0)
            
            sentiment, confidence = self.sentiment_scorer.score_sentiment(raw_data, keywords)
            alpha_bias = self.sentiment_scorer.calculate_alpha_bias(sentiment, confidence)
            
            analysis = SentimentAnalysis(
                timestamp=timestamp,
                source=source,
                symbol=symbol,
                sentiment=sentiment.value,
                confidence_score=round(confidence, 4),
                keyword_matches=[kw for kw in keywords if kw],
                raw_signal={
                    "price": price,
                    "volume": volume,
                    "source_keywords": keywords
                },
                alpha_bias=alpha_bias
            )
            
            self._store_analysis(analysis)
            self.processing_count += 1
            
            return analysis
            
        except Exception as e:
            logger.error(f"Error analyzing packet: {e}", exc_info=True)
            self.error_count += 1
            return None
    
    def _store_analysis(self, analysis: SentimentAnalysis) -> None:
        """Store analysis result in history with size management."""
        try:
            self.analysis_history.append(analysis)
            if len(self.analysis_history) > self.max_history_size:
                self.analysis_history = self.analysis_history[-self.max_history_size:]
        except Exception as e:
            logger.error(f"Error storing analysis: {e}", exc_info=True)

    def get_statistics(self) -> Dict[str, Any]:
        """Get agent statistics."""
        try:
            if not self.analysis_history:
                return {"agent_id": self.agent_id, "total_processed": self.processing_count, "errors": self.error_count, "history_size": 0}
            
            bullish_count = sum(1 for a in self.analysis_history if a.sentiment == "BULLISH")
            bearish_count = sum(1 for a in self.analysis_history if a.sentiment == "BEARISH")
            neutral_count = sum(1 for a in self.analysis_history if a.sentiment == "NEUTRAL")
            
            avg_confidence = sum(a.confidence_score for a in self.analysis_history) / len(self.analysis_history)
            avg_alpha_bias = sum(a.alpha_bias for a in self.analysis_history) / len(self.analysis_history)
            
            return {
                "agent_id": self.agent_id,
                "total_processed": self.processing_count,
                "errors": self.error_count,
                "history_size": len(self.analysis_history),
                "sentiment_distribution": {"bullish": bullish_count, "bearish": bearish_count, "neutral": neutral_count},
                "average_confidence": round(avg_confidence, 4),
                "average_alpha_bias": round(avg_alpha_bias, 4)
            }
        except Exception as e:
            logger.error(f"Error getting statistics: {e}", exc_info=True)
            return {}


async def save_to_database(analysis_result: Dict[str, Any]) -> None:
    """
    Simulate a database storage layer for real-time sentiment analysis results.
    """
    try:
        timestamp = analysis_result.get("timestamp", "unknown")
        logger.info(f"[DATABASE] [SAVING] Real-time write to Ledger for timestamp {timestamp}...")
        await asyncio.sleep(0.05)
    except Exception as e:
        logger.error(f"Error saving analysis result to database: {e}", exc_info=True)


async def production_live_stream():
    """
    Zero-Entropy Production Orchestrator.
    Bridges the Continuous DataIngestionEngine stream with the Autonomous SentimentAnalysisAgent.
    """
    from core_pipeline.ingestion import DataIngestionEngine
    
    agent = SentimentAnalysisAgent()
    ingestion_engine = DataIngestionEngine()
    
    logger.info("[SYSTEM] [STARTING] Launching 24/7 Continuous Production Stream Loop...")
    
    try:
        # استدعاء المولد اللانهائي من ملف الـ Ingestion
        async for packet in ingestion_engine.generate_market_data():
            packet_dict = packet.to_dict()
            
            # تحليل الحزمة فوراً عبر الـ Agent
            analysis = await agent.analyze_packet(packet_dict)
            
            if analysis:
                logger.info(f"Analysis: {analysis.to_dict()}")
                # حفظ النتيجة تلقائياً في السجل الرقمي
                await save_to_database(analysis.to_dict())
                
                # طباعة إحصائيات سريعة لمراقبة استقرار الميموري
                if agent.processing_count % 5 == 0:
                    logger.info(f"[MONITOR] Cumulative Agent Stats: {agent.get_statistics()}")
                    
    except asyncio.CancelledError:
        logger.info("[SYSTEM] Production stream execution safely terminated by user.")
    except Exception as e:
        logger.error(f"[SYSTEM] [FATAL] Error in production stream orchestrator: {e}", exc_info=True)


if __name__ == "__main__":
    try:
        asyncio.run(production_live_stream())
    except KeyboardInterrupt:
        logger.info("[SHUTDOWN] System halted cleanly via user interrupt.")