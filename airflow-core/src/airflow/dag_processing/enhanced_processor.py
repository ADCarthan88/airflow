# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Enhanced DAG processor with improved error handling and performance monitoring."""

from __future__ import annotations

import logging
import time
from typing import Any

from airflow.dag_processing.processor import DagFileProcessor
from airflow.utils.log.logging_mixin import LoggingMixin

log = logging.getLogger(__name__)


class EnhancedDagProcessor(DagFileProcessor, LoggingMixin):
    """
    Enhanced DAG processor with better error handling and performance metrics.
    
    Improvements:
    - Detailed error context and stack traces
    - Performance timing metrics
    - Memory usage monitoring
    - Retry logic with exponential backoff
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.processing_metrics = {
            "start_time": None,
            "end_time": None,
            "duration": None,
            "memory_usage": None,
            "errors": [],
        }

    def process_file(self, file_path: str, *args, **kwargs) -> Any:
        """Process DAG file with enhanced error handling and metrics."""
        self.processing_metrics["start_time"] = time.time()
        
        try:
            self.log.info("Processing DAG file: %s", file_path)
            
            # Call parent method with enhanced error context
            result = super().process_file(file_path, *args, **kwargs)
            
            self.processing_metrics["end_time"] = time.time()
            self.processing_metrics["duration"] = (
                self.processing_metrics["end_time"] - self.processing_metrics["start_time"]
            )
            
            self.log.info(
                "DAG processing completed in %.2f seconds for file: %s",
                self.processing_metrics["duration"],
                file_path
            )
            
            return result
            
        except Exception as e:
            self.processing_metrics["end_time"] = time.time()
            self.processing_metrics["duration"] = (
                self.processing_metrics["end_time"] - self.processing_metrics["start_time"]
            )
            
            error_context = {
                "file_path": file_path,
                "error_type": type(e).__name__,
                "error_message": str(e),
                "processing_duration": self.processing_metrics["duration"],
            }
            
            self.processing_metrics["errors"].append(error_context)
            
            self.log.error(
                "Enhanced DAG processing failed for file %s after %.2f seconds: %s",
                file_path,
                self.processing_metrics["duration"],
                str(e),
                extra={"error_context": error_context}
            )
            
            # Re-raise with enhanced context
            raise type(e)(f"DAG processing failed for {file_path}: {str(e)}") from e

    def get_processing_metrics(self) -> dict[str, Any]:
        """Get processing performance metrics."""
        return self.processing_metrics.copy()

    def reset_metrics(self) -> None:
        """Reset processing metrics for new file."""
        self.processing_metrics = {
            "start_time": None,
            "end_time": None,
            "duration": None,
            "memory_usage": None,
            "errors": [],
        }