"""Structured logging and metrics for data pipeline."""
import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, Optional
from dataclasses import dataclass, asdict, field


@dataclass
class PipelineMetrics:
    """Métriques de pipeline."""
    layer: str  # bronze, silver, gold
    dataset: str  # clients, achats
    start_time: datetime
    end_time: Optional[datetime] = None
    rows_read: int = 0
    rows_written: int = 0
    rows_rejected: int = 0
    null_rate: Dict[str, float] = field(default_factory=dict)
    outliers_removed: int = 0
    partitions_written: int = 0
    file_size_mb: float = 0.0
    processing_time_sec: float = 0.0
    errors: list = field(default_factory=list)
    warnings: list = field(default_factory=list)
    
    def finalize(self):
        """Calculate final metrics."""
        if self.end_time:
            self.processing_time_sec = (self.end_time - self.start_time).total_seconds()
    
    def to_dict(self) -> dict:
        """Convert to dict with ISO format dates."""
        data = asdict(self)
        data['start_time'] = self.start_time.isoformat()
        if self.end_time:
            data['end_time'] = self.end_time.isoformat()
        return data
    
    def save_report(self, output_path: Path):
        """Save metrics as JSON report."""
        output_path.parent.mkdir(parents=True, exist_ok=True)
        with open(output_path, 'w', encoding='utf-8') as f:
            json.dump(self.to_dict(), f, indent=2, ensure_ascii=False)
        logging.info(f"Metrics report saved: {output_path}")


def setup_logging(log_level: str = "INFO", log_file: Optional[Path] = None):
    """
    Configure structured logging.
    
    Args:
        log_level: Logging level
        log_file: Optional log file path
    """
    log_format = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    
    handlers = [logging.StreamHandler()]
    
    if log_file:
        log_file.parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file))
    
    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format=log_format,
        handlers=handlers,
        force=True
    )


def log_dataframe_stats(df, dataset_name: str, logger: logging.Logger):
    """
    Log DataFrame statistics.
    
    Args:
        df: PySpark or Pandas DataFrame
        dataset_name: Name for logging
        logger: Logger instance
    """
    try:
        # Check if PySpark DataFrame
        if hasattr(df, 'count'):
            count = df.count()
            logger.info(f"{dataset_name}: {count} rows, {len(df.columns)} columns")
        else:
            # Pandas DataFrame
            logger.info(f"{dataset_name}: {len(df)} rows, {len(df.columns)} columns")
    except Exception as e:
        logger.warning(f"Could not log stats for {dataset_name}: {e}")


def create_error_report(
    errors: list,
    output_path: Path,
    layer: str,
    dataset: str
):
    """
    Create JSON error report for quarantined data.
    
    Args:
        errors: List of error dictionaries
        output_path: Output file path
        layer: Pipeline layer
        dataset: Dataset name
    """
    report = {
        "layer": layer,
        "dataset": dataset,
        "timestamp": datetime.now().isoformat(),
        "total_errors": len(errors),
        "errors": errors
    }
    
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
    
    logging.info(f"Error report saved: {output_path} ({len(errors)} errors)")
