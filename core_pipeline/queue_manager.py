"""
Queue Manager Module: Thread-Safe Asynchronous Queue Management
Implements high-efficiency in-memory queue with strict overflow limits,
structural logging, and comprehensive error handling.
"""

import asyncio
import logging
from typing import List, Dict, Optional, Any, Tuple
from datetime import datetime, timedelta
from dataclasses import dataclass, asdict
import json

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)


@dataclass
class QueueMetrics:
    """Metrics for queue performance monitoring."""
    total_enqueued: int = 0
    total_dequeued: int = 0
    current_size: int = 0
    max_capacity: int = 0
    overflow_events: int = 0
    average_wait_time_ms: float = 0.0
    peak_size: int = 0
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert metrics to dictionary."""
        return asdict(self)


class PipelineQueue:
    """
    Thread-safe, async-safe central pipeline data store.
    Utilizes asyncio.Queue with strict overflow limits and comprehensive logging.
    """
    
    def __init__(self, max_size: int = 10000) -> None:
        """
        Initialize the Pipeline Queue.
        
        Args:
            max_size: Maximum capacity of the queue.
        """
        self.max_size = max_size
        self._queue: Optional[asyncio.Queue] = None
        self.metrics = QueueMetrics(max_capacity=max_size)
        self.wait_times: List[float] = []
        self.max_wait_times_history = 100  # Keep last 100 measurements
        
        logger.info(f"PipelineQueue initialized with max_size={max_size}")
    
    @property
    def queue(self) -> asyncio.Queue:
        """Lazy initialization of asyncio.Queue."""
        if self._queue is None:
            try:
                self._queue = asyncio.Queue(maxsize=self.max_size)
            except RuntimeError:
                # If we're not in an async context, create queue without event loop
                self._queue = asyncio.Queue(maxsize=self.max_size)
        return self._queue
    
    async def enqueue(self, item: Any) -> bool:
        """
        Enqueue an item with overflow protection.
        
        Args:
            item: The item to enqueue.
            
        Returns:
            bool: True if successful, False if queue is full.
        """
        try:
            if self.queue.full():
                self.metrics.overflow_events += 1
                logger.warning(
                    f"Queue overflow detected. Current size: {self.queue.qsize()}/{self.max_size}. "
                    f"Total overflows: {self.metrics.overflow_events}"
                )
                return False
            
            try:
                self.queue.put_nowait(item)
            except asyncio.QueueFull:
                self.metrics.overflow_events += 1
                logger.error(f"Queue is full. Cannot enqueue item. Overflow count: {self.metrics.overflow_events}")
                return False
            
            self.metrics.total_enqueued += 1
            self.metrics.current_size = self.queue.qsize()
            
            # Update peak size
            if self.metrics.current_size > self.metrics.peak_size:
                self.metrics.peak_size = self.metrics.current_size
            
            return True
            
        except asyncio.QueueFull:
            self.metrics.overflow_events += 1
            logger.error(f"Queue is full. Cannot enqueue item. Overflow count: {self.metrics.overflow_events}")
            return False
        except Exception as e:
            logger.error(f"Error enqueuing item: {e}", exc_info=True)
            return False
    
    async def dequeue(self, timeout_seconds: Optional[float] = None) -> Tuple[bool, Optional[Any]]:
        """
        Dequeue an item with optional timeout.
        
        Args:
            timeout_seconds: Timeout for dequeuing operation.
            
        Returns:
            Tuple[bool, Optional[Any]]: (success, item)
        """
        try:
            if timeout_seconds:
                try:
                    start_time = asyncio.get_event_loop().time()
                    item = await asyncio.wait_for(self.queue.get(), timeout=timeout_seconds)
                    elapsed = (asyncio.get_event_loop().time() - start_time) * 1000
                    
                    self.wait_times.append(elapsed)
                    if len(self.wait_times) > self.max_wait_times_history:
                        self.wait_times.pop(0)
                    
                    self.metrics.total_dequeued += 1
                    self.metrics.current_size = self.queue.qsize()
                    self._update_average_wait_time()
                    
                    return True, item
                    
                except asyncio.TimeoutError:
                    logger.debug(f"Dequeue timeout after {timeout_seconds} seconds")
                    return False, None
            else:
                item = await self.queue.get()
                self.metrics.total_dequeued += 1
                self.metrics.current_size = self.queue.qsize()
                return True, item
                
        except Exception as e:
            logger.error(f"Error dequeuing item: {e}", exc_info=True)
            return False, None
    
    def _update_average_wait_time(self) -> None:
        """Update average wait time metric."""
        try:
            if self.wait_times:
                self.metrics.average_wait_time_ms = sum(self.wait_times) / len(self.wait_times)
        except Exception as e:
            logger.error(f"Error updating average wait time: {e}", exc_info=True)
    
    async def batch_dequeue(self, batch_size: int, timeout_seconds: float = 1.0) -> List[Any]:
        """
        Dequeue multiple items at once.
        
        Args:
            batch_size: Number of items to dequeue.
            timeout_seconds: Timeout for batch operation.
            
        Returns:
            List of dequeued items.
        """
        batch: List[Any] = []
        
        try:
            start_time = asyncio.get_event_loop().time()
            
            while len(batch) < batch_size:
                elapsed = asyncio.get_event_loop().time() - start_time
                remaining_timeout = max(0.001, timeout_seconds - elapsed)
                
                success, item = await self.dequeue(timeout_seconds=remaining_timeout)
                
                if success and item is not None:
                    batch.append(item)
                else:
                    break
            
            return batch
            
        except Exception as e:
            logger.error(f"Error in batch_dequeue: {e}", exc_info=True)
            return batch
    
    def get_metrics(self) -> Dict[str, Any]:
        """
        Get current queue metrics.
        
        Returns:
            Dictionary of queue metrics.
        """
        try:
            return self.metrics.to_dict()
        except Exception as e:
            logger.error(f"Error retrieving metrics: {e}", exc_info=True)
            return {}
    
    def get_size(self) -> int:
        """Get current queue size."""
        try:
            return self.queue.qsize()
        except Exception as e:
            logger.error(f"Error getting queue size: {e}", exc_info=True)
            return -1
    
    def is_full(self) -> bool:
        """Check if queue is full."""
        try:
            return self.queue.full()
        except Exception as e:
            logger.error(f"Error checking if queue is full: {e}", exc_info=True)
            return True
    
    def is_empty(self) -> bool:
        """Check if queue is empty."""
        try:
            return self.queue.empty()
        except Exception as e:
            logger.error(f"Error checking if queue is empty: {e}", exc_info=True)
            return True
    
    async def clear(self) -> int:
        """
        Clear all items from queue.
        
        Returns:
            Number of items cleared.
        """
        try:
            count = 0
            while not self.queue.empty():
                try:
                    self.queue.get_nowait()
                    count += 1
                except asyncio.QueueEmpty:
                    break
            
            self.metrics.current_size = 0
            logger.info(f"Queue cleared. Items removed: {count}")
            return count
            
        except Exception as e:
            logger.error(f"Error clearing queue: {e}", exc_info=True)
            return 0
    
    async def health_check(self) -> Dict[str, Any]:
        """
        Perform health check on queue.
        
        Returns:
            Health check results.
        """
        try:
            health_status = {
                "status": "healthy",
                "queue_size": self.queue.qsize(),
                "max_capacity": self.max_size,
                "utilization_percent": (self.queue.qsize() / self.max_size) * 100,
                "overflow_events": self.metrics.overflow_events,
                "average_wait_time_ms": self.metrics.average_wait_time_ms
            }
            
            # Determine if health is degraded
            utilization = health_status["utilization_percent"]
            if utilization > 90:
                health_status["status"] = "warning"
                logger.warning(f"Queue utilization high: {utilization:.1f}%")
            elif utilization > 95:
                health_status["status"] = "critical"
                logger.error(f"Queue utilization critical: {utilization:.1f}%")
            
            return health_status
            
        except Exception as e:
            logger.error(f"Error in health check: {e}", exc_info=True)
            return {"status": "error", "error": str(e)}


class QueueManager:
    """
    High-level queue management system.
    Manages multiple queue operations and provides circuit-breaker patterns.
    """
    
    def __init__(self, queue_max_size: int = 10000) -> None:
        """
        Initialize Queue Manager.
        
        Args:
            queue_max_size: Maximum size of the queue.
        """
        self.pipeline_queue = PipelineQueue(max_size=queue_max_size)
        self.is_circuit_open = False
        self.circuit_error_threshold = 5
        self.consecutive_errors = 0
        logger.info("QueueManager initialized")
    
    async def enqueue_with_circuit_breaker(self, item: Any) -> bool:
        """
        Enqueue with circuit-breaker pattern for resilience.
        
        Args:
            item: Item to enqueue.
            
        Returns:
            bool: Success status.
        """
        try:
            if self.is_circuit_open:
                logger.warning("Circuit breaker is open. Rejecting enqueue operation.")
                return False
            
            success = await self.pipeline_queue.enqueue(item)
            
            if success:
                self.consecutive_errors = 0
            else:
                self.consecutive_errors += 1
                if self.consecutive_errors >= self.circuit_error_threshold:
                    self.is_circuit_open = True
                    logger.error("Circuit breaker opened due to consecutive errors")
            
            return success
            
        except Exception as e:
            logger.error(f"Error in enqueue_with_circuit_breaker: {e}", exc_info=True)
            self.consecutive_errors += 1
            return False
    
    async def dequeue_with_circuit_breaker(self, timeout_seconds: Optional[float] = None) -> Tuple[bool, Optional[Any]]:
        """
        Dequeue with circuit-breaker pattern.
        
        Args:
            timeout_seconds: Timeout for dequeue operation.
            
        Returns:
            Tuple[bool, Optional[Any]]: (success, item)
        """
        try:
            if self.is_circuit_open:
                logger.warning("Circuit breaker is open. Rejecting dequeue operation.")
                return False, None
            
            success, item = await self.pipeline_queue.dequeue(timeout_seconds=timeout_seconds)
            
            if success:
                self.consecutive_errors = 0
            else:
                self.consecutive_errors += 1
                if self.consecutive_errors >= self.circuit_error_threshold:
                    self.is_circuit_open = True
                    logger.error("Circuit breaker opened due to consecutive errors")
            
            return success, item
            
        except Exception as e:
            logger.error(f"Error in dequeue_with_circuit_breaker: {e}", exc_info=True)
            self.consecutive_errors += 1
            return False, None
    
    def reset_circuit_breaker(self) -> None:
        """Reset the circuit breaker."""
        try:
            self.is_circuit_open = False
            self.consecutive_errors = 0
            logger.info("Circuit breaker reset")
        except Exception as e:
            logger.error(f"Error resetting circuit breaker: {e}", exc_info=True)
    
    async def get_health_status(self) -> Dict[str, Any]:
        """Get complete health status including circuit breaker."""
        try:
            queue_health = await self.pipeline_queue.health_check()
            return {
                **queue_health,
                "circuit_breaker_open": self.is_circuit_open,
                "consecutive_errors": self.consecutive_errors
            }
        except Exception as e:
            logger.error(f"Error getting health status: {e}", exc_info=True)
            return {}


if __name__ == "__main__":
    async def demo():
        manager = QueueManager(queue_max_size=100)
        
        try:
            # Test enqueue
            for i in range(10):
                success = await manager.enqueue_with_circuit_breaker(f"packet_{i}")
                if not success:
                    logger.warning(f"Failed to enqueue packet_{i}")
            
            # Test dequeue
            logger.info("Dequeuing items...")
            for _ in range(10):
                success, item = await manager.dequeue_with_circuit_breaker(timeout_seconds=1.0)
                if success:
                    logger.info(f"Dequeued: {item}")
            
            # Check health
            health = await manager.get_health_status()
            logger.info(f"Queue health: {health}")
            
        except Exception as e:
            logger.error(f"Error in demo: {e}", exc_info=True)
    
    asyncio.run(demo())
